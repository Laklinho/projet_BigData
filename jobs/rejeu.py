"""Dernière étape du rejeu Kappa : comparer les deux versions puis basculer."""
import sys

from pyspark.sql import functions as F

from commun import config
from commun.session import session


def compare(nouvelle):
    s, ancienne = session("compare-versions"), config.version_active()

    def silver(v):
        return s.read.format("delta").load(config.table("silver", "mesures", v))
    fin = silver(nouvelle).agg(F.max("horodatage")).first()[0]
    n = {v: silver(v).filter(F.col("horodatage") <= F.lit(fin)).count() for v in (ancienne, nouvelle)}
    print("Mesures jusqu'à", fin, ":", n)
    for v in (ancienne, nouvelle):
        (s.read.format("delta").load(config.table("gold", "cube_trafic", v))
         .filter("id_regroupement = 14").select(F.lit(v).alias("version"), "type_route", F.round("pct_congestion", 2)
                                                .alias("pct_congestion")).orderBy("type_route").show())
    if n[nouvelle] < 0.999 * n[ancienne]:
        raise SystemExit("Le rejeu a perdu des données : bascule refusée.")


def bascule(nouvelle):
    print("Bascule", config.version_active(), "->", nouvelle)
    config.active_version(nouvelle)


if __name__ == "__main__":
    {"compare": compare, "bascule": bascule}[sys.argv[1]](sys.argv[2])
