"""Enregistre (ou met à jour) le connecteur Debezium PostgreSQL."""
import os
import time

import requests

URL = os.environ.get("CONNECT_URL", "http://connect:8083")
NOM = "trafic-postgres"

config = {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": os.environ["DEBEZIUM_PASSWORD"],
    "database.dbname": "trafic",
    "topic.prefix": "casa",
    "schema.include.list": "trafic",
    "publication.name": "pub_trafic",
    "publication.autocreate.mode": "disabled",
    "slot.name": "slot_trafic",
    "snapshot.mode": "initial",
    "snapshot.fetch.size": "20000",
    # Protection des données dès la source : le nom n'entre jamais dans Kafka
    # et le téléphone est remplacé par une empreinte salée.
    "column.exclude.list": "trafic.incidents.declarant_nom",
    f"column.mask.hash.v2.SHA-256.with.salt.{os.environ['SEL_PSEUDONYME']}":
        "trafic.incidents.declarant_telephone",
    # Journal Kappa : rétention illimitée pour pouvoir tout rejouer.
    "topic.creation.default.partitions": "3",
    "topic.creation.default.replication.factor": "1",
    "topic.creation.default.retention.ms": "-1",
    "topic.creation.default.compression.type": "lz4",
    # Exception : les incidents portent une empreinte de téléphone, gardée 90 jours.
    "topic.creation.groups": "incidents",
    "topic.creation.incidents.include": "casa\\.trafic\\.incidents",
    "topic.creation.incidents.partitions": "1",
    "topic.creation.incidents.replication.factor": "1",
    "topic.creation.incidents.retention.ms": str(90 * 24 * 3600 * 1000),
    "tombstones.on.delete": "false",
    "max.batch.size": "8192",
    "max.queue.size": "32768",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
}

for _ in range(60):
    try:
        requests.get(f"{URL}/connectors", timeout=5).raise_for_status()
        break
    except requests.RequestException:
        time.sleep(3)

r = requests.put(f"{URL}/connectors/{NOM}/config", json=config, timeout=60)
if not r.ok:
    raise SystemExit(f"Échec {r.status_code} : {r.json().get('message')}")

for _ in range(40):
    etat = requests.get(f"{URL}/connectors/{NOM}/status", timeout=10)
    if etat.ok and etat.json()["tasks"]:
        e = etat.json()
        print("Connecteur :", e["connector"]["state"], "- tâche :", e["tasks"][0]["state"])
        if e["tasks"][0]["state"] == "RUNNING":
            break
    time.sleep(2)
else:
    raise SystemExit("Le connecteur ne démarre pas.")
