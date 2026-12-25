"""Rejeu Kappa après un changement de logique métier.

Relit tout le journal Kafka avec la nouvelle version, compare les résultats,
puis bascule. L'ancienne version sert les données pendant tout le rejeu.
À déclencher à la main, avec la version qui n'est PAS active (v2, puis v1, puis v2...).
La version visée doit exister dans jobs/commun/config.py.
"""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

PY = "cd /opt/projet && /opt/venv/bin/python jobs/"
V = "{{ params.version }}"

with DAG(
    dag_id="rejeu_kappa",
    description="Retraite le journal Kafka avec une nouvelle version de la logique",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    params={"version": Param("v2", type="string", enum=["v1", "v2"])},
    tags=["trafic", "kappa"],
    doc_md=__doc__,
) as dag:
    preparer = BashOperator(task_id="preparer_version", bash_command=PY + f"rejeu.py prepare {V}")
    rejouer = BashOperator(task_id="rejouer_kafka", bash_command=PY + f"flux.py --une-fois --version {V}")
    cube = BashOperator(task_id="construire_gold", bash_command=PY + f"gold.py construit --version {V}")
    comparer = BashOperator(task_id="comparer_versions", bash_command=PY + f"rejeu.py compare {V}")
    basculer = BashOperator(task_id="basculer", bash_command=PY + f"rejeu.py bascule {V}")
    # Le modèle dépend des seuils : le pipeline le réentraîne sur la nouvelle version
    suite = TriggerDagRunOperator(task_id="relancer_pipeline", trigger_dag_id="pipeline_trafic")
    preparer >> rejouer >> cube >> comparer >> basculer >> suite
