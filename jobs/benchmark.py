"""Mesure ce que Spark apporte : même calcul avec 1, 2 puis 4 cœurs, et deux types de jointure.

  docker compose run --rm --no-deps --entrypoint /opt/venv/bin/python flux jobs/benchmark.py
"""
import os
import time

from pyspark.sql import functions as F

from commun import config
from commun.session import session


def calcul(spark, jointure):
    """Jointure, agrégation puis cube, sans rien écrire (format noop)."""
    def silver(nom):
        return spark.read.format("delta").load(config.table("silver", nom))
    mesures = silver("mesures").select("troncon_id", "horodatage", "vitesse_kmh")
    troncons = silver("troncons").select("troncon_id", "arrondissement", "type_route").hint(jointure)
    return (mesures.join(troncons, "troncon_id")
            .cube(F.to_date("horodatage").alias("jour"), F.hour("horodatage").alias("heure"), "arrondissement", "type_route")
            .agg(F.avg("vitesse_kmh"), F.count("*")))


def chrono(coeurs, jointure):
    os.environ["SPARK_MASTER"] = f"local[{coeurs}]"
    spark = session("benchmark")
    durees = []
    for _ in range(3):                      # le premier passage chauffe la JVM : on garde le meilleur
        t = time.time()
        calcul(spark, jointure).write.format("noop").mode("overwrite").save()
        durees.append(time.time() - t)
    n = spark.read.format("delta").load(config.table("silver", "mesures")).count()
    spark.stop()
    return n, min(durees)


if __name__ == "__main__":
    print(f"{'coeurs':>6} {'jointure':>10} {'lignes':>12} {'secondes':>9}")
    for coeurs in (1, 2, 4):
        for jointure in ("broadcast", "merge"):
            n, d = chrono(coeurs, jointure)
            print(f"{coeurs:>6} {jointure:>10} {n:>12} {d:>9.1f}", flush=True)
