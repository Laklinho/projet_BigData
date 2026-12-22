#!/bin/bash
# Les jeux de données Superset ont besoin des tables Gold : on attend la fin
# du premier passage du DAG (la table du catalogue est la dernière publiée).
until /opt/venv/bin/python - <<'PY'
import sys
sys.path.insert(0, "/opt/projet/jobs")
from commun.service import connexion
with connexion() as c, c.cursor() as k:
    k.execute("SELECT to_regclass('gold.catalogue_colonnes') IS NOT NULL AND to_regclass('gold.trafic_temps_reel') IS NOT NULL")
    sys.exit(0 if k.fetchone()[0] else 1)
PY
do
  echo "En attente du premier passage du DAG pipeline_trafic..."
  sleep 20
done
exec /opt/venv/bin/python /opt/projet/scripts/superset_dashboard.py
