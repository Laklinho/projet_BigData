"""Portes de contrôle du DAG : ingestion active, données fraîches, qualité."""
import os
import sys
from datetime import datetime, timedelta, timezone

import requests
from pyspark.sql import functions as F

from commun import config
from commun.session import session


def ingestion():
    e = requests.get(f"{os.environ['CONNECT_URL']}/connectors/trafic-postgres/status", timeout=15)
    e.raise_for_status()
    etats = [e.json()["connector"]["state"]] + [t["state"] for t in e.json()["tasks"]]
    print("Debezium :", etats)
    if set(etats) != {"RUNNING"} or len(etats) < 2:
        raise SystemExit("Le connecteur Debezium n'est pas actif.")


def fraicheur():
    s = session("fraicheur")
    fin = (s.read.format("delta").load(config.table("silver", "mesures"))
           .agg(F.max("horodatage").cast("long")).first()[0])
    age = datetime.now(timezone.utc) - datetime.fromtimestamp(fin, timezone.utc)
    print("Âge de la dernière mesure Silver :", age)
    if age > timedelta(minutes=10):
        raise SystemExit("Données trop anciennes : le flux n'a pas fini son rattrapage.")


def qualite():
    s = session("qualite")
    q = (s.read.format("delta").load(config.table("silver", "qualite"))
         .filter("controle_le > current_timestamp() - INTERVAL 24 HOURS")
         .groupBy("table_silver", "controle", "colonne").agg(F.sum("nb_defauts").alias("defauts"), F.sum("nb_lignes").alias("lignes"))
         .withColumn("pct", F.round(100 * F.col("defauts") / F.greatest("lignes", F.lit(1)), 3)))
    q.show(truncate=False)
    if q.filter("pct > 5").count():
        raise SystemExit("Plus de 5 % de défauts sur un contrôle en 24 h.")


if __name__ == "__main__":
    {"ingestion": ingestion, "fraicheur": fraicheur, "qualite": qualite}[sys.argv[1]]()
