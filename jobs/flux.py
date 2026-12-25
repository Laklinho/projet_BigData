"""Chemin unique de l'architecture Kappa : Kafka -> Bronze -> Silver -> Gold.

  python jobs/flux.py                         # flux permanent sur la version active
  python jobs/flux.py --version v2 --une-fois # rejeu complet depuis le début de Kafka
"""
import argparse
import time

from delta.tables import DeltaTable
from prometheus_client import Counter, Gauge, start_http_server
from pyspark.ml import PipelineModel
from pyspark.sql import Window
from pyspark.sql import functions as F

from commun import config, decision, features, qualite, service
from commun.session import session

PREFIXE = "casa.trafic."
SCHEMAS = {
    "troncons": "troncon_id string, nom string, arrondissement string, type_route string, voies int, "
                "vitesse_libre_kmh double, capacite_vh_h int, latitude double, longitude double",
    "mesures": "mesure_id bigint, troncon_id string, horodatage string, debit_vh_h double, "
               "vitesse_kmh double, occupation_pct double",
    "meteo": "meteo_id bigint, horodatage string, pluie_mm_h double, temperature_c double, origine string",
    "incidents": "incident_id bigint, troncon_id string, type_incident string, gravite int, "
                 "debut string, fin string, declarant_telephone string",
}
CLES = {"troncons": ["troncon_id"], "meteo": ["horodatage"], "incidents": ["incident_id"],
        "mesures": ["troncon_id", "horodatage"]}
DATES = ("horodatage", "debut", "fin")

M_LIGNES = Counter("trafic_lignes_total", "Lignes traitées", ["etape"])
M_REJETS = Counter("trafic_quarantaine_total", "Lignes en quarantaine", ["motif"])
M_QUALITE = Gauge("trafic_qualite_succes", "1 si le dernier lot respecte sa suite Great Expectations", ["table"])
M_DUREE = Gauge("trafic_lot_duree_secondes", "Durée du dernier micro-lot", ["requete"])
M_FRAICHEUR = Gauge("trafic_derniere_mesure_timestamp", "Horodatage de la dernière mesure en Gold")
M_RETARD = Gauge("trafic_kafka_retard_messages", "Messages Kafka pas encore lus")
M_ACTIF = Gauge("trafic_flux_actif", "1 si la requête est active", ["requete"])


# ---------------------------------------------------------------- Bronze
def demarre_bronze(spark, version, une_fois):
    lu = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", config.KAFKA)
          .option("subscribePattern", r"casa\.trafic\..*").option("startingOffsets", "earliest")
          .option("kafka.metadata.max.age.ms", "10000")
          .option("maxOffsetsPerTrigger", "300000").load())
    brut = lu.select(F.col("topic").alias("source"), "partition", "offset",
                     F.col("timestamp").alias("kafka_le"), F.col("key").cast("string").alias("cle"),
                     F.col("value").cast("string").alias("valeur"),
                     F.current_timestamp().alias("ingere_le"))
    return ecrit(brut.writeStream.format("delta").partitionBy("source").queryName("bronze")
                 .option("checkpointLocation", config.checkpoint("bronze", version)), une_fois, 15
                 ).start(config.table("bronze", "evenements", version))


def ecrit(w, une_fois, secondes):
    return w.trigger(availableNow=True) if une_fois else w.trigger(processingTime=f"{secondes} seconds")


# ---------------------------------------------------------------- Silver
def decode(df, nom):
    """Décode l'enveloppe Debezium et type les colonnes."""
    img = SCHEMAS[nom]
    e = (df.filter(F.col("source") == PREFIXE + nom).filter("valeur IS NOT NULL")
         .withColumn("e", F.from_json("valeur", f"before struct<{en_struct(img)}>, after struct<{en_struct(img)}>, "
                                                "op string, source struct<lsn:bigint>")))
    d = e.select(F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after")).alias("l"),
                 F.col("e.op").alias("op"), F.coalesce("e.source.lsn", F.lit(0)).alias("lsn"),
                 "offset", "ingere_le").select("l.*", "op", "lsn", "offset", "ingere_le")
    for c in DATES:
        if c in d.columns:
            d = d.withColumn(c, F.to_timestamp(c))
    return d


def en_struct(ddl):
    return ", ".join(p.strip().replace(" ", ":", 1) for p in ddl.split(","))


def fusionne(spark, df, chemin, cles, partition=None, insertion_seule=False, condition=""):
    if not DeltaTable.isDeltaTable(spark, chemin):
        w = df.filter("op <> 'd'").drop("op").write.format("delta")
        (w.partitionBy(partition) if partition else w).save(chemin)
        return
    m = (DeltaTable.forPath(spark, chemin).alias("c")
         .merge(df.alias("n"), " AND ".join([f"c.{k} = n.{k}" for k in cles] + ([condition] if condition else []))))
    vals = {c: f"n.{c}" for c in df.columns if c != "op"}
    if not insertion_seule:
        m = (m.whenMatchedDelete("n.op = 'd' AND n.lsn >= c.lsn")
              .whenMatchedUpdate("n.lsn >= c.lsn", vals))
    m.whenNotMatchedInsert("n.op <> 'd'", vals).execute()


def dernier_etat(df, cles):
    w = Window.partitionBy(*cles).orderBy(F.desc("lsn"), F.desc("offset"))
    return df.withColumn("r", F.row_number().over(w)).filter("r = 1").drop("r", "offset")


def fabrique_silver(version):
    controles = qualite.Controles()

    def ajoute(df, nom_table, nom, lot_id):
        """Ajout idempotent : si Spark rejoue le lot, Delta reconnaît (txnAppId, txnVersion) et l'ignore."""
        (df.coalesce(1).write.format("delta").mode("append")
           .option("txnAppId", f"{nom_table}-{nom}-{version}").option("txnVersion", lot_id)
           .save(config.table("silver", nom_table, version)))

    def lot(df, lot_id):
        df.persist()
        try:
            sources = {r[0] for r in df.select("source").distinct().collect()}
            for nom in CLES:
                if PREFIXE + nom in sources:
                    traite(df.sparkSession, nom, decode(df, nom).persist(), lot_id)
        finally:
            df.unpersist()

    def traite(spark, nom, lignes, lot_id):
        """Même chemin pour les quatre tables : contrôler, trier, dédupliquer, fusionner."""
        supprimees, a_controler = lignes.filter("op = 'd'"), lignes.filter("op <> 'd'")
        bons, rejets = qualite.separe(a_controler, nom, version)
        if not a_controler.isEmpty():
            ok, details = controles.valide(nom, a_controler.drop("op", "lsn", "offset", "ingere_le"))
            M_QUALITE.labels(nom).set(int(ok))
            ajoute(spark.createDataFrame([(version, int(lot_id), nom, *d) for d in details],
                                         "version string, lot bigint, table_silver string, controle string, "
                                         "colonne string, succes boolean, nb_lignes bigint, nb_defauts bigint")
                   .withColumn("controle_le", F.current_timestamp()), "qualite", nom, lot_id)

            rejets = rejets.persist()
            for r in rejets.select(F.explode("motifs").alias("m")).groupBy("m").count().collect():
                M_REJETS.labels(r["m"]).inc(r["count"])
            # Ligne rejetée gardée en JSON, sans l'empreinte du téléphone (minimisation)
            champs = [c for c in rejets.columns if c not in ("op", "lsn", "offset", "ingere_le", "motifs", "declarant_telephone")]
            ajoute(rejets.select(F.lit(nom).alias("table_silver"), "motifs", F.to_json(F.struct(*champs)).alias("ligne"),
                                 "offset", "ingere_le"), "quarantaine", nom, lot_id)
            rejets.unpersist()

        chemin, cles = config.table("silver", nom, version), CLES[nom]
        if nom == "mesures":        # table volumineuse : insertion seule, et on ne lit que les jours concernés
            propres = dernier_etat(bons, cles).withColumn("jour", F.to_date("horodatage")).persist()
            n, dmin, dmax = propres.agg(F.count("*"), F.min("jour"), F.max("jour")).first()
            if n:
                fusionne(spark, propres, chemin, cles, "jour", True, f"c.jour BETWEEN DATE'{dmin}' AND DATE'{dmax}'")
            M_LIGNES.labels("silver").inc(n)
            propres.unpersist()
        else:
            fusionne(spark, dernier_etat(bons.unionByName(supprimees), cles), chemin, cles)
        lignes.unpersist()
    return lot


def demarre_silver(spark, version, une_fois):
    lu = (spark.readStream.format("delta").option("maxBytesPerTrigger", "60m")
          .option("skipChangeCommits", "true")
          .load(config.table("bronze", "evenements", version)))
    return ecrit(lu.writeStream.queryName("silver").foreachBatch(fabrique_silver(version))
                 .option("checkpointLocation", config.checkpoint("silver", version)), une_fois, 15).start()


# ---------------------------------------------------------------- Gold temps réel
COLONNES_TR = ["troncon_id", "horodatage", "nom", "arrondissement", "type_route", "latitude", "longitude",
               "vitesse_kmh", "debit_vh_h", "taux_vitesse", "niveau", "gravite_incident",
               "probabilite_congestion_30min", "congestion_prevue_30min", "modele",
               "bascule_prevue", "vehicules_exposes", "action_conseillee"]


def fabrique_gold(version):
    cache = {"id": None}

    def modele():
        """Recharge le champion quand le DAG en a promu un nouveau."""
        c = config.champion()
        if c and c["id"] != cache["id"]:
            cache.update(id=c["id"], seuil=c["seuil"], modele=PipelineModel.load(c["chemin"] + "/modele"))
            print("Modèle champion chargé :", c["id"], flush=True)
        return cache if cache["id"] else None

    def lot(df, lot_id):
        spark = df.sparkSession
        fin = df.agg(F.max("horodatage")).first()[0]
        if fin is None:
            return

        def silver(nom):
            return spark.read.format("delta").load(config.table("silver", nom, version))
        recent = silver("mesures").filter(
            (F.col("jour") >= F.date_sub(F.to_date(F.lit(fin)), 1))
            & (F.col("horodatage") > F.lit(fin) - F.expr("INTERVAL 40 MINUTES")))
        f = features.enrichit(recent, silver("troncons"), silver("meteo"), silver("incidents"))
        w = Window.partitionBy("troncon_id").orderBy(F.desc("horodatage"))
        f = f.withColumn("r", F.row_number().over(w)).filter("r = 1").drop("r")
        m = modele()
        if m:
            from pyspark.ml.functions import vector_to_array
            f = m["modele"].transform(f)       # tout le Pipeline, calendrier et profil compris
            f = (f.withColumn("probabilite_congestion_30min", vector_to_array("probability")[1])
                  .withColumn("congestion_prevue_30min", F.col("probabilite_congestion_30min") >= m["seuil"])
                  .withColumn("modele", F.lit(m["id"])))
        else:
            f = (f.withColumn("probabilite_congestion_30min", F.lit(None).cast("double"))
                  .withColumn("congestion_prevue_30min", F.lit(None).cast("boolean"))
                  .withColumn("modele", F.lit(None).cast("string")))
        # Moyenne sur 5 min pour le taux comme pour le niveau : la carte et les compteurs concordent
        f = (f.withColumn("taux_vitesse", F.col("taux_moy5"))
              .withColumn("niveau", features.niveau(F.col("taux_moy5"), version)))
        f = decision.ajoute_decision(f).select(*COLONNES_TR).persist()
        (f.coalesce(1).write.format("delta").mode("append")
         .option("txnAppId", f"temps-reel-{version}").option("txnVersion", lot_id)
         .save(config.table("gold", "trafic_temps_reel", version)))
        lignes = f.withColumn("horodatage", F.date_format("horodatage", "yyyy-MM-dd'T'HH:mm:ss'Z'")).collect()
        service.upsert_temps_reel([tuple(l) for l in lignes], COLONNES_TR)
        f.unpersist()
        M_LIGNES.labels("gold_temps_reel").inc(len(lignes))
        M_FRAICHEUR.set(fin.timestamp())
    return lot


def demarre_gold(spark, version):
    service.prepare_temps_reel()
    lu = spark.readStream.format("delta").option("maxFilesPerTrigger", "200").option(
        "skipChangeCommits", "true").load(config.table("silver", "mesures", version))
    return ecrit(lu.writeStream.queryName("gold_temps_reel").foreachBatch(fabrique_gold(version))
                 .option("checkpointLocation", config.checkpoint("gold_temps_reel", version)), False, 15).start()


# ---------------------------------------------------------------- Pilotage
def attend_table(spark, chemin, requetes):
    while not DeltaTable.isDeltaTable(spark, chemin):
        verifie(requetes)
        time.sleep(3)


def verifie(requetes):
    for q in requetes:
        if not q.isActive:
            raise RuntimeError(f"Requête {q.name} arrêtée : {q.exception()}")


def metriques(requetes, vus):
    for q in requetes:
        M_ACTIF.labels(q.name).set(int(q.isActive))
        for p in q.recentProgress:
            if p["batchId"] <= vus.get(q.name, -1) or not p["numInputRows"]:
                continue
            vus[q.name] = p["batchId"]
            M_DUREE.labels(q.name).set(p["durationMs"].get("triggerExecution", 0) / 1000)
            if q.name == "bronze":
                M_LIGNES.labels("bronze").inc(p["numInputRows"])
        if q.name == "bronze" and q.lastProgress:
            for s in q.lastProgress["sources"]:
                M_RETARD.set(float((s.get("metrics") or {}).get("avgOffsetsBehindLatest", 0)))


def permanent(spark):
    start_http_server(9108)
    while True:
        version = config.version_active()
        print("Flux démarré sur la version", version, flush=True)
        qs, vus = [demarre_bronze(spark, version, False)], {}
        attend_table(spark, config.table("bronze", "evenements", version), qs)
        qs.append(demarre_silver(spark, version, False))
        for t in ("mesures", "troncons", "meteo", "incidents"):
            attend_table(spark, config.table("silver", t, version), qs)
        qs.append(demarre_gold(spark, version))
        while config.version_active() == version:
            verifie(qs)
            metriques(qs, vus)
            time.sleep(5)
        print("Changement de version détecté, redémarrage des requêtes", flush=True)
        for q in qs:
            q.stop()


def une_fois(spark, version):
    demarre_bronze(spark, version, True).awaitTermination()
    demarre_silver(spark, version, True).awaitTermination()
    n = spark.read.format("delta").load(config.table("silver", "mesures", version)).count()
    print(f"Rejeu {version} terminé : {n} mesures en Silver", flush=True)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--version")
    a.add_argument("--une-fois", action="store_true")
    a = a.parse_args()
    s = session("flux-trafic")
    une_fois(s, a.version or config.version_active()) if a.une_fois else permanent(s)
