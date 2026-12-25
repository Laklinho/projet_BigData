"""Couche Gold batch : table de faits, cube Spark SQL et indicateurs de décision."""
import argparse

from pyspark.sql import functions as F

from commun import config, features, service
from commun.session import session

CUBE = """
SELECT
  jour_local, heure, arrondissement, type_route,
  GROUPING_ID(jour_local, heure, arrondissement, type_route) AS id_regroupement,
  SUM(nb_mesures)                                            AS nb_mesures,
  SUM(somme_vitesse) / SUM(nb_mesures)                       AS vitesse_moyenne_kmh,
  SUM(somme_debit) / SUM(nb_mesures)                         AS debit_moyen_vh_h,
  SUM(somme_taux) / SUM(nb_mesures)                          AS taux_vitesse_moyen,
  100.0 * SUM(nb_congestion) / SUM(nb_mesures)               AS pct_congestion,
  SUM(somme_retard_min_km) / SUM(nb_mesures)                 AS retard_moyen_min_par_km
FROM faits
GROUP BY CUBE (jour_local, heure, arrondissement, type_route)
"""

CLASSEMENT = """
SELECT troncon_id, nom, arrondissement, type_route,
  100.0 * SUM(nb_congestion) / SUM(nb_mesures)                                  AS pct_congestion,
  100.0 * SUM(IF(heure IN (7,8,9,17,18,19), nb_congestion, 0))
        / NULLIF(SUM(IF(heure IN (7,8,9,17,18,19), nb_mesures, 0)), 0)          AS pct_congestion_pointe,
  SUM(somme_vitesse) / SUM(nb_mesures)                                          AS vitesse_moyenne_kmh,
  SUM(somme_retard_min_km) / SUM(nb_mesures)                                    AS retard_moyen_min_par_km,
  RANK() OVER (ORDER BY SUM(nb_congestion) / SUM(nb_mesures) DESC)              AS rang
FROM faits GROUP BY troncon_id, nom, arrondissement, type_route
"""


def ecrit(df, nom, version, partition=None):
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    (w.partitionBy(partition) if partition else w).save(config.table("gold", nom, version))


def construit(spark, version):
    def silver(n):
        return spark.read.format("delta").load(config.table("silver", n, version))
    loc = F.from_utc_timestamp("horodatage", config.FUSEAU)
    m = (silver("mesures").join(F.broadcast(silver("troncons").drop("lsn", "ingere_le")), "troncon_id")
         .withColumn("taux", F.col("vitesse_kmh") / F.col("vitesse_libre_kmh"))
         .withColumn("niveau", features.niveau(F.col("taux"), version))
         .withColumn("jour_local", F.to_date(loc)).withColumn("heure", F.hour(loc)))
    # Mesures additives seulement : elles restent exactes à tous les niveaux du cube
    faits = (m.groupBy("jour_local", "heure", "troncon_id", "nom", "arrondissement", "type_route")
             .agg(F.count("*").alias("nb_mesures"), F.sum("vitesse_kmh").alias("somme_vitesse"),
                  F.sum("debit_vh_h").alias("somme_debit"), F.sum("taux").alias("somme_taux"),
                  F.sum((F.col("niveau") == "congestionné").cast("int")).alias("nb_congestion"),
                  F.sum((F.col("niveau") == "dense").cast("int")).alias("nb_dense"),
                  F.sum(60 / F.greatest("vitesse_kmh", F.lit(3)) - 60 / F.col("vitesse_libre_kmh"))
                  .alias("somme_retard_min_km")))
    ecrit(faits, "faits_horaires", version, "jour_local")
    spark.read.format("delta").load(config.table("gold", "faits_horaires", version)).createOrReplaceTempView("faits")
    ecrit(spark.sql(CUBE), "cube_trafic", version)
    ecrit(spark.sql(CLASSEMENT), "classement_troncons", version)

    inc = silver("incidents").join(F.broadcast(silver("troncons").select("troncon_id", "nom", "arrondissement")),
                                   "troncon_id")
    ecrit(inc.select("incident_id", "troncon_id", "nom", "arrondissement", "type_incident", "gravite", "debut", "fin",
                     ((F.col("fin").cast("long") - F.col("debut").cast("long")) / 60).alias("duree_min")),
          "incidents", version)


def suivi_predictions(spark, version):
    """Compare les prédictions passées à ce qui s'est vraiment produit 30 min plus tard."""
    from delta.tables import DeltaTable
    chemin = config.table("gold", "trafic_temps_reel", version)
    vide = "jour_local date, modele string, nb_predictions bigint, exactitude double, precision double, rappel double"
    if not DeltaTable.isDeltaTable(spark, chemin):
        return spark.createDataFrame([], vide)
    p = (spark.read.format("delta").load(chemin).filter("congestion_prevue_30min IS NOT NULL")
         .select("troncon_id", "horodatage", "modele", "congestion_prevue_30min"))
    m = (spark.read.format("delta").load(config.table("silver", "mesures", version))
         .join(F.broadcast(spark.read.format("delta").load(config.table("silver", "troncons", version))
                           .select("troncon_id", "type_route", "vitesse_libre_kmh")), "troncon_id")
         .select(F.col("troncon_id").alias("t"), F.col("horodatage").alias("h"), "type_route",
                 (F.col("vitesse_kmh") / F.col("vitesse_libre_kmh")).alias("taux")))
    d = F.col("h").cast("long") - F.col("horodatage").cast("long")
    r = (p.join(m, (F.col("troncon_id") == F.col("t")) & d.between(28 * 60, 32 * 60))
         .groupBy("troncon_id", "horodatage", "modele", "congestion_prevue_30min", "type_route")
         .agg(F.avg("taux").alias("taux"))
         .withColumn("reel", F.col("taux") < features.seuils(version)[0]))
    vp = F.sum((F.col("reel") & F.col("congestion_prevue_30min")).cast("int"))
    return (r.groupBy(F.to_date(F.from_utc_timestamp("horodatage", config.FUSEAU)).alias("jour_local"), "modele")
            .agg(F.count("*").alias("nb_predictions"),
                 F.avg((F.col("reel") == F.col("congestion_prevue_30min")).cast("int")).alias("exactitude"),
                 (vp / F.nullif(F.sum(F.col("congestion_prevue_30min").cast("int")), F.lit(0))).alias("precision"),
                 (vp / F.nullif(F.sum(F.col("reel").cast("int")), F.lit(0))).alias("rappel")))


def publie(spark, version):
    for nom in ("faits_horaires", "cube_trafic", "classement_troncons", "incidents", "suivi_predictions",
                "profils_troncons"):
        service.publie(spark.read.format("delta").load(config.table("gold", nom, version)), nom)
        print("Publié :", nom)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("action", choices=["construit", "publie"])
    a.add_argument("--version")
    a = a.parse_args()
    v = a.version or config.version_active()
    s = session(f"gold-{a.action}")
    if a.action == "construit":
        construit(s, v)
        ecrit(suivi_predictions(s, v), "suivi_predictions", v)
        n = s.read.format("delta").load(config.table("gold", "cube_trafic", v)).count()
        print(f"Cube {v} : {n} cellules")
    else:
        publie(s, v)
