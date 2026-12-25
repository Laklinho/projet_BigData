"""Regroupe les tronçons qui se ressemblent (apprentissage non supervisé, KMeans).

Chaque tronçon est décrit par son taux de vitesse à quatre moments. KMeans forme des
familles sans qu'on lui donne de réponse ; le score silhouette choisit leur nombre.
"""
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from commun import config
from commun.session import session

MOMENTS = {"taux_matin": "NOT weekend AND heure BETWEEN 7 AND 9", "taux_midi": "NOT weekend AND heure BETWEEN 12 AND 13",
           "taux_soir": "NOT weekend AND heure BETWEEN 17 AND 19", "taux_weekend": "weekend AND heure BETWEEN 17 AND 20"}


def description(faits):
    """Une ligne par tronçon : son taux moyen (vitesse / vitesse libre) à chaque moment."""
    f = faits.withColumn("weekend", F.dayofweek("jour_local").isin(1, 7))
    return (f.groupBy("troncon_id", "nom", "arrondissement", "type_route")
             .agg(*[(F.sum(F.when(F.expr(c), F.col("somme_taux"))) / F.sum(F.when(F.expr(c), F.col("nb_mesures")))).alias(m)
                    for m, c in MOMENTS.items()])
             .fillna(1.0, list(MOMENTS)))


def regroupe(df):
    """Essaie 2 à 5 familles et garde la meilleure silhouette. Retourne (tableau, silhouette)."""
    juge, essais = ClusteringEvaluator(featuresCol="features", predictionCol="famille"), []
    for k in range(2, 6):
        etapes = [VectorAssembler(inputCols=list(MOMENTS), outputCol="brutes"),
                  StandardScaler(inputCol="brutes", outputCol="features", withMean=True),
                  KMeans(k=k, seed=42, featuresCol="features", predictionCol="famille")]
        res = Pipeline(stages=etapes).fit(df).transform(df)
        essais.append((juge.evaluate(res), k, res))
        print(f"k = {k} : silhouette {essais[-1][0]:.3f}")
    score, _, res = max(essais, key=lambda e: e[0])
    return res.drop("brutes", "features"), score


def nomme(df):
    """Donne un nom lisible à chaque famille d'après son comportement moyen."""
    centres = df.groupBy("famille").agg(F.avg("taux_matin").alias("m"), F.avg("taux_soir").alias("s"))
    pire = F.least("m", "s")
    moment = F.when(F.abs(F.col("m") - F.col("s")) < 0.05, "matin et soir").when(F.col("m") < F.col("s"), "matin").otherwise("soir")
    force = F.when(pire < 0.55, "Saturé").when(pire < 0.8, "Chargé").otherwise("Peu chargé")
    return df.join(centres.select("famille", F.concat_ws(", ", force, moment).alias("profil")), "famille")


if __name__ == "__main__":
    s, v = session("profils"), config.version_active()
    faits = s.read.format("delta").load(config.table("gold", "faits_horaires", v))
    familles, score = regroupe(description(faits).persist())
    res = nomme(familles)
    (res.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(config.table("gold", "profils_troncons", v)))
    print(f"Silhouette retenue : {score:.3f}")
    res.groupBy("profil").agg(F.count("*").alias("troncons"), F.round(F.avg("taux_matin"), 2).alias("matin"),
                              F.round(F.avg("taux_soir"), 2).alias("soir")).show(truncate=False)
