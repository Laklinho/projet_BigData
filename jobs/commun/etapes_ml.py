"""Nos propres étapes Spark ML, à côté de celles de la bibliothèque.

Rappel du cours :
  Transformer : transform(df) -> df. Il n'apprend rien, il ajoute des colonnes.
  Estimator   : fit(df) -> Model. Il apprend quelque chose dans les données.
  Model       : le Transformer rendu par fit(), qui applique ce qui a été appris.
  Pipeline    : une suite d'étapes. pipeline.fit(df) rend un PipelineModel.
"""
from pyspark.ml import Estimator, Model, Transformer
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.util import DefaultParamsReadable, DefaultParamsWritable
from pyspark.sql import functions as F

from .config import FUSEAU, HORIZON_MIN

CRENEAU = ["troncon_id", "weekend", "quart"]


class Calendrier(Transformer, DefaultParamsReadable, DefaultParamsWritable):
    """Transformer : décrit l'instant visé (t + 30 min) en heure de Casablanca."""

    def _transform(self, df):
        vise = F.from_utc_timestamp(F.col("horodatage") + F.expr(f"INTERVAL {HORIZON_MIN} MINUTES"), FUSEAU)
        heure = F.hour(vise) + F.minute(vise) / 60
        return (df.withColumn("jour_vise", F.to_date(vise))
                  .withColumn("weekend", F.dayofweek(vise).isin(1, 7).cast("int"))
                  .withColumn("quart", F.floor(heure * 4).cast("int"))
                  # sinus et cosinus : 23 h 59 et 0 h 00 deviennent voisins
                  .withColumn("heure_sin", F.sin(2 * F.pi() * heure / 24))
                  .withColumn("heure_cos", F.cos(2 * F.pi() * heure / 24)))


class _AvecChemin(Params):
    """Paramètre commun : le dossier où le profil appris est rangé."""
    chemin = Param(Params._dummy(), "chemin", "dossier du profil appris", TypeConverters.toString)

    def __init__(self, chemin=None):
        super().__init__()
        if chemin:
            self._set(chemin=chemin)


class ProfilHabituel(_AvecChemin, Estimator, DefaultParamsReadable, DefaultParamsWritable):
    """Estimator : apprend le taux de vitesse habituel de chaque tronçon, par quart d'heure,
    en semaine et le week-end. On garde le détail par jour pour pouvoir retirer un jour."""

    def _fit(self, df):
        (df.groupBy(*CRENEAU, "jour_vise").agg(F.sum("taux_futur").alias("somme"), F.count("*").alias("n"))
           .coalesce(1).write.format("delta").mode("overwrite").save(self.getOrDefault("chemin")))
        return ProfilHabituelModel(self.getOrDefault("chemin"))


class ProfilHabituelModel(_AvecChemin, Model, DefaultParamsReadable, DefaultParamsWritable):
    """Model : ajoute profil_cible, le taux habituel au créneau visé.
    Le jour de la ligne est toujours retiré de la moyenne : sinon, à l'entraînement,
    le profil contiendrait la réponse à prédire (fuite de données)."""

    def _transform(self, df):
        par_jour = df.sparkSession.read.format("delta").load(self.getOrDefault("chemin"))
        total = par_jour.groupBy(*CRENEAU).agg(F.sum("somme").alias("somme_tot"), F.sum("n").alias("n_tot"))
        n = F.col("n_tot") - F.coalesce("n", F.lit(0))
        somme = F.col("somme_tot") - F.coalesce("somme", F.lit(0.0))
        return (df.join(F.broadcast(total), CRENEAU, "left")
                  .join(F.broadcast(par_jour), CRENEAU + ["jour_vise"], "left")
                  .withColumn("profil_cible", F.coalesce(F.when(n > 0, somme / n), F.col("taux_moy30")))
                  .drop("somme_tot", "n_tot", "somme", "n"))
