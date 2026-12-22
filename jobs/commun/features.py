"""Variables du modèle. Le même code sert à l'entraînement (batch) et à la
prédiction en direct (flux) : c'est ce qui évite les écarts entre les deux."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .config import FUSEAU, HORIZON_MIN, LOGIQUES

NUMERIQUES = ["taux", "taux_moy5", "taux_moy15", "taux_moy30", "tendance", "saturation_moy5",
              "occupation_moy5", "heure_sin", "heure_cos", "weekend", "pluie_mm_h",
              "gravite_incident", "voies", "profil_cible", "ecart_profil"]


def seuils(version):
    """Seuils de la logique métier sous forme d'expressions SQL."""
    def cas(i):
        return "CASE type_route " + " ".join(
            f"WHEN '{t}' THEN {s[i]}" for t, s in LOGIQUES[version].items()) + " ELSE 0.5 END"
    return F.expr(cas(0)), F.expr(cas(1))


def niveau(taux, version):
    congestion, dense = seuils(version)
    return F.when(taux < congestion, "congestionné").when(taux < dense, "dense").otherwise("fluide")


def _creneau(ts):
    """(week-end, quart d'heure de la journée) en heure locale."""
    loc = F.from_utc_timestamp(ts, FUSEAU)
    return (F.dayofweek(loc).isin(1, 7).cast("int"),
            (F.hour(loc) * 4 + F.floor(F.minute(loc) / 15)).cast("int"), loc)


def enrichit(mesures, troncons, meteo, incidents):
    """Jointures et fenêtres glissantes, sans aucune information future."""
    m = (mesures.join(F.broadcast(troncons.select(
            "troncon_id", "nom", "arrondissement", "type_route", "voies", "vitesse_libre_kmh",
            "capacite_vh_h", "latitude", "longitude")), "troncon_id")
         .withColumn("taux", F.col("vitesse_kmh") / F.col("vitesse_libre_kmh"))
         .withColumn("s", F.col("horodatage").cast("long")))
    w = Window.partitionBy("troncon_id").orderBy("s")

    def moy(c, debut, fin=0):
        return F.avg(c).over(w.rangeBetween(-60 * debut, -60 * fin))

    m = (m.withColumn("taux_moy5", moy("taux", 5))
          .withColumn("taux_moy15", moy("taux", 15))
          .withColumn("taux_moy30", moy("taux", 30))
          .withColumn("tendance", F.col("taux_moy5") - F.coalesce(moy("taux", 30, 15), F.col("taux_moy5")))
          .withColumn("saturation_moy5", moy("debit_vh_h", 5) / F.col("capacite_vh_h"))
          .withColumn("occupation_moy5", moy("occupation_pct", 5)))

    # Météo : relevé moyen de l'heure
    pluie = (meteo.groupBy(F.date_trunc("hour", "horodatage").alias("h"))
             .agg(F.avg("pluie_mm_h").alias("pluie_mm_h")))
    m = (m.withColumn("h", F.date_trunc("hour", "horodatage"))
          .join(F.broadcast(pluie), "h", "left").drop("h").fillna(0.0, ["pluie_mm_h"]))

    # Incidents déclarés et non clos à l'instant de la mesure. La date de fin
    # n'est utilisée que pour les instants où elle est déjà passée.
    i = incidents.select(F.col("troncon_id").alias("t_i"), "debut", "fin", "gravite")
    act = (m.select("troncon_id", "horodatage").join(
            F.broadcast(i), (F.col("troncon_id") == F.col("t_i")) & (F.col("horodatage") >= F.col("debut"))
            & (F.col("fin").isNull() | (F.col("horodatage") < F.col("fin"))))
           .groupBy("troncon_id", "horodatage").agg(F.max("gravite").alias("gravite_incident")))
    m = m.join(act, ["troncon_id", "horodatage"], "left").fillna(0, ["gravite_incident"])

    # Calendrier à l'instant visé (t + 30 min)
    we, q, loc = _creneau(F.col("horodatage") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES"))
    angle = 2 * 3.141592653589793 * (F.hour(loc) + F.minute(loc) / 60.0) / 24
    return (m.withColumn("weekend", we).withColumn("quart", q)
             .withColumn("heure_sin", F.sin(angle)).withColumn("heure_cos", F.cos(angle)))


def ajoute_cible(df, version):
    """Cible : taux moyen entre t+28 et t+32 min sous le seuil de congestion."""
    w = Window.partitionBy("troncon_id").orderBy("s").rangeBetween(60 * (HORIZON_MIN - 2), 60 * (HORIZON_MIN + 2))
    return (df.withColumn("taux_futur", F.avg("taux").over(w)).filter("taux_futur IS NOT NULL")
              .withColumn("label", (F.col("taux_futur") < seuils(version)[0]).cast("double")))


def profil_par_jour(mesures_enrichies):
    """Sommes par tronçon, créneau et jour, pour construire le profil habituel."""
    we, q, loc = _creneau(F.col("horodatage"))
    return (mesures_enrichies.select("troncon_id", "taux", we.alias("weekend"), q.alias("quart"),
                                     F.to_date(loc).alias("jour_local"))
            .groupBy("troncon_id", "weekend", "quart", "jour_local")
            .agg(F.sum("taux").alias("somme"), F.count("*").alias("n")))


def joint_profil(df, par_jour, exclut_jour=False):
    """Ajoute le taux habituel au créneau visé. À l'entraînement, le jour de la
    ligne est exclu du profil pour ne pas y faire fuiter la cible."""
    cle = ["troncon_id", "weekend", "quart"]
    total = par_jour.groupBy(*cle).agg(F.sum("somme").alias("st"), F.sum("n").alias("nt"))
    d = df.join(F.broadcast(total), cle, "left")
    if exclut_jour:
        loc = F.from_utc_timestamp(F.col("horodatage") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES"), FUSEAU)
        d = (d.withColumn("jour_local", F.to_date(loc))
              .join(par_jour, cle + ["jour_local"], "left").fillna(0, ["somme", "n"])
              .withColumn("st", F.col("st") - F.col("somme")).withColumn("nt", F.col("nt") - F.col("n"))
              .drop("somme", "n", "jour_local"))
    return (d.withColumn("profil_cible", F.coalesce(F.when(F.col("nt") > 0, F.col("st") / F.col("nt")),
                                                    F.col("taux_moy30")))
             .withColumn("ecart_profil", F.col("taux_moy5") - F.col("profil_cible")).drop("st", "nt"))
