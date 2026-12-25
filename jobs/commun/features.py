"""Variables calculées avec des jointures et des fenêtres glissantes. Le même code sert à
l'entraînement (batch) et à la prédiction en direct (flux), pour éviter tout écart.
Le calendrier et le profil habituel sont des étapes du Pipeline ML : voir etapes_ml.py."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .config import HORIZON_MIN, LOGIQUES

# Colonnes produites ici, puis colonnes ajoutées par les étapes du Pipeline
MESUREES = ["taux", "taux_moy5", "taux_moy15", "taux_moy30", "tendance", "saturation_moy5",
            "occupation_moy5", "pluie_mm_h", "gravite_incident", "voies"]
NUMERIQUES = MESUREES + ["heure_sin", "heure_cos", "weekend", "profil_cible", "ecart_profil"]


def seuils(version):
    """Seuils de la logique métier sous forme d'expressions SQL."""
    def cas(i):
        return "CASE type_route " + " ".join(
            f"WHEN '{t}' THEN {s[i]}" for t, s in LOGIQUES[version].items()) + " ELSE 0.5 END"
    return F.expr(cas(0)), F.expr(cas(1))


def niveau(taux, version):
    congestion, dense = seuils(version)
    return F.when(taux < congestion, "congestionné").when(taux < dense, "dense").otherwise("fluide")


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

    # Météo : dernier relevé des 10 minutes précédentes, jamais un relevé futur
    dix = 600
    pluie = (meteo.withColumn("creneau", F.ceil(F.col("horodatage").cast("long") / dix))
             .groupBy("creneau").agg(F.max_by("pluie_mm_h", "horodatage").alias("pluie_mm_h")))
    m = (m.withColumn("creneau", F.floor(F.col("s") / dix))
          .join(F.broadcast(pluie), "creneau", "left").drop("creneau").fillna(0.0, ["pluie_mm_h"]))

    # Incidents déclarés et non clos à l'instant de la mesure. La date de fin
    # n'est utilisée que pour les instants où elle est déjà passée.
    i = incidents.select(F.col("troncon_id").alias("t_i"), "debut", "fin", "gravite")
    act = (m.select("troncon_id", "horodatage").join(
            F.broadcast(i), (F.col("troncon_id") == F.col("t_i")) & (F.col("horodatage") >= F.col("debut"))
            & (F.col("fin").isNull() | (F.col("horodatage") < F.col("fin"))))
           .groupBy("troncon_id", "horodatage").agg(F.max("gravite").alias("gravite_incident")))
    m = m.join(act, ["troncon_id", "horodatage"], "left").fillna(0, ["gravite_incident"])

    return m


def ajoute_cible(df, version):
    """Cible : taux moyen entre t+28 et t+32 min sous le seuil de congestion."""
    w = Window.partitionBy("troncon_id").orderBy("s").rangeBetween(60 * (HORIZON_MIN - 2), 60 * (HORIZON_MIN + 2))
    return (df.withColumn("taux_futur", F.avg("taux").over(w)).filter("taux_futur IS NOT NULL")
              .withColumn("label", (F.col("taux_futur") < seuils(version)[0]).cast("double")))
