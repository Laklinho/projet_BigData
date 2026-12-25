"""Étapes du rejeu Kappa autour de flux.py : préparer, comparer, basculer."""
import os
import shutil
import sys

from pyspark.sql import functions as F

from commun import config
from commun.session import session


def prepare(nouvelle):
    """Efface l'ancien résultat et ses checkpoints : le rejeu repart du tout début de Kafka.
    Sans cela, un deuxième rejeu reprendrait là où le premier s'était arrêté."""
    if nouvelle == config.version_active():
        raise SystemExit(f"{nouvelle} sert déjà les données. Choisir l'autre version dans le DAG.")
    shutil.rmtree(os.path.join(config.LAKE, nouvelle), ignore_errors=True)
    print("Version", nouvelle, "effacée, prête à être rejouée.")


def compare(nouvelle):
    s, ancienne = session("compare-versions"), config.version_active()

    def lit(couche, nom, v):
        return s.read.format("delta").load(config.table(couche, nom, v))

    def messages(v):
        return lit("bronze", "evenements", v).filter("source = 'casa.trafic.mesures'")
    # Aucun message perdu ? On compare Bronze, car Silver change avec les règles de qualité
    fin = messages(nouvelle).agg(F.max("kafka_le")).first()[0]
    n = {v: messages(v).filter(F.col("kafka_le") <= F.lit(fin)).count() for v in (ancienne, nouvelle)}
    print("Messages relus jusqu'à", fin, ":", n)
    for v in (ancienne, nouvelle):
        print("Version", v, ": mesures rejetées par motif")
        (lit("silver", "quarantaine", v).filter("table_silver = 'mesures'")
         .select(F.explode("motifs").alias("motif")).groupBy("motif").count().orderBy("motif").show(truncate=False))
        (lit("gold", "cube_trafic", v).filter("id_regroupement = 14")
         .select(F.lit(v).alias("version"), "type_route", F.round("pct_congestion", 2).alias("pct_congestion"))
         .orderBy("type_route").show())
    if n[nouvelle] < 0.999 * n[ancienne]:
        raise SystemExit("Le rejeu a perdu des messages : bascule refusée.")


def bascule(nouvelle):
    print("Bascule", config.version_active(), "->", nouvelle)
    config.active_version(nouvelle)


if __name__ == "__main__":
    {"prepare": prepare, "compare": compare, "bascule": bascule}[sys.argv[1]](sys.argv[2])
