"""Chaîne complète : contrôles -> Gold -> modèle -> publication -> gouvernance.

L'ingestion et les couches Bronze et Silver tournent en continu (service flux) ;
le DAG vérifie qu'elles sont saines avant de construire la suite.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PY = "cd /opt/projet && /opt/venv/bin/python jobs/"

with DAG(
    dag_id="pipeline_trafic",
    description="Contrôles, cube, modèle MLlib, publication et catalogue",
    schedule="0 */6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=False,
    default_args={"owner": "trafic", "retries": 1, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=40)},
    tags=["trafic", "kappa"],
    doc_md=__doc__,
) as dag:
    def tache(nom, commande, **k):
        return BashOperator(task_id=nom, bash_command=PY + commande, **k)

    ingestion = tache("verifier_ingestion", "verifie.py ingestion", retries=5)
    # Au premier démarrage, le flux rattrape l'historique : on laisse le temps
    fraicheur = tache("verifier_fraicheur_silver", "verifie.py fraicheur", retries=15)
    qualite = tache("verifier_qualite_silver", "verifie.py qualite")
    gold = tache("construire_cube_gold", "gold.py construit")
    profils = tache("regrouper_troncons_kmeans", "profils_troncons.py")
    modele = tache("entrainer_et_promouvoir_modele", "modele.py")
    service = tache("publier_couche_service", "gold.py publie")
    maintenance = tache("maintenance_lakehouse", "maintenance.py")
    catalogue = tache("mettre_a_jour_catalogue", "catalogue.py")

    ingestion >> fraicheur >> qualite >> gold >> profils >> [modele, service]
    [modele, service] >> maintenance >> catalogue
