# Trafic routier de Casablanca : plateforme Big Data d'analyse et de prédiction

La plateforme surveille 60 tronçons de Casablanca (30 axes, deux sens). Elle ingère les
mesures en flux, contrôle leur qualité, calcule un cube analytique et **prédit la
congestion de chaque tronçon 30 minutes à l'avance**, pour aider un gestionnaire de trafic
à agir avant la saturation.

> **Données simulées.** Les noms des axes sont réels. Les mesures, la météo, les incidents
> et les déclarants sont générés par `simulateur/simulateur.py`. Les coordonnées sont
> approchées. Les résultats décrivent la simulation, pas le trafic réel de la ville.

## Architecture Kappa

```mermaid
flowchart LR
  SIM[Simulateur] --> PG[(PostgreSQL<br/>base métier)]
  PG -->|CDC| DBZ[Debezium<br/>Kafka Connect]
  DBZ --> K[[Kafka<br/>journal rejouable]]
  K --> B[(Bronze<br/>brut)]
  B -->|Great Expectations| S[(Silver<br/>propre)]
  B -.->|rejets| Q[(Quarantaine)]
  S --> G[(Gold<br/>cube, faits, temps réel)]
  S --> ML[Spark MLlib<br/>+ MLflow]
  ML -->|modèle champion| G
  G --> SRV[(PostgreSQL<br/>couche service)]
  SRV --> SUP[Superset]
  SRV --> GRA[Grafana]
  PROM[Prometheus] --> GRA
  AIR[Airflow] -.->|orchestre| G
  AIR -.-> ML
```

**Pourquoi Kappa ?** Les mesures de trafic sont des événements par nature. Un seul code
(`jobs/flux.py`) traite l'historique et le direct, donc aucune logique n'est écrite deux
fois. Le retraitement se fait en rejouant Kafka (DAG `rejeu_kappa`).
**Limites :** la durée du rejeu croît avec l'historique, et Kafka doit tout conserver.

| Volet demandé | Réalisation | Fichiers |
|---|---|---|
| Ingestion | CDC PostgreSQL avec Debezium sur Kafka Connect | `connect/`, `postgres/` |
| Lakehouse | Delta Lake en Bronze, Silver, Gold | `jobs/flux.py` |
| Qualité | Great Expectations à l'entrée de Silver, quarantaine | `jobs/commun/qualite.py` |
| Analytics | `GROUP BY CUBE` Spark SQL sur 4 dimensions | `jobs/gold.py` |
| Machine Learning | GBT et régression logistique MLlib | `jobs/modele.py`, `jobs/commun/features.py` |
| MLOps | DAG Airflow, suivi et registre MLflow | `dags/` |
| Restitution | Superset (pilotage), Grafana (temps réel) | `scripts/superset_dashboard.py`, `monitoring/` |
| Gouvernance | Catalogue, rôles, protection des données | `gouvernance/`, `jobs/catalogue.py` |

## Démarrage

Prérequis : Docker avec Compose v2, **10 Go de RAM alloués à Docker** (8 Go au minimum),
4 cœurs, 25 Go de disque et Internet pour la première construction.
Sous Windows, régler la mémoire de WSL 2 dans `%UserProfile%\.wslconfig` (`memory=10GB`).

```bash
cp .env.example .env          # sous Windows : copy .env.example .env
# modifier les mots de passe dans .env
docker compose up -d --build
```

Le premier démarrage enchaîne tout seul : génération de 14 jours d'historique (environ
1,2 million de mesures), capture par Debezium, rattrapage du flux, puis premier passage du
DAG `pipeline_trafic`. Compter **environ 10 minutes** après la construction des images
(mesuré sur 4 cœurs et 16 Go). Le tableau de bord Superset apparaît à la fin de ce premier passage ;
d'ici là, suivre l'avancement dans Airflow.

| Interface | Adresse | Compte |
|---|---|---|
| Superset | http://localhost:8088/superset/dashboard/trafic/ | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Grafana | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| Airflow | http://localhost:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| MLflow | http://localhost:5000 | aucun |
| Prometheus | http://localhost:9090 | aucun |

Les ports ne sont ouverts que sur la machine locale. Arrêt : `docker compose down`.
Remise à zéro complète, données comprises : `docker compose down -v`.

Captures : [Superset](captures/superset.png), [Grafana](captures/grafana.png) (prise sans accès
au fond de carte OpenStreetMap, qui s'affiche dès que le navigateur a Internet).

## Scénario de démonstration

1. **Ingestion.** `docker compose logs -f simulateur` puis Grafana : un relevé par minute
   traverse Kafka, Bronze, Silver et Gold.
2. **Qualité.** Dans Grafana, « Mesures rejetées, par motif » montre les défauts injectés
   par le simulateur et isolés en quarantaine.
3. **Orchestration.** Dans Airflow, ouvrir `pipeline_trafic` et ses huit tâches.
4. **Modèle.** Dans MLflow, comparer les deux algorithmes à la persistance ; voir l'alias
   `champion` dans le registre `congestion_30min`.
5. **Décision.** Dans Superset, lire les heures saturées et les tronçons prioritaires.
6. **Rejeu Kappa.** Dans Airflow, déclencher `rejeu_kappa` avec `version = v2`. Les seuils
   de congestion changent, tout le journal est rejoué, comparé, puis la version bascule.
7. **Droit à l'effacement.** Voir plus bas.

## Modèle de prédiction

- **Cible :** le taux moyen (vitesse / vitesse libre) entre t+28 et t+32 min passe-t-il sous
  le seuil de congestion ?
- **Variables :** moyennes glissantes sur 5, 15 et 30 min, tendance, saturation, occupation,
  heure visée, week-end, pluie, incident en cours, profil habituel du tronçon.
- **Contre les fuites de données :** découpage temporel 60/20/20 avec un trou de 35 min,
  profil calculé sur l'entraînement seul et sans le jour de la ligne.
- **Référence :** la persistance, « dans 30 min, ce sera comme maintenant ».
- **Promotion :** seulement si le F1 de test dépasse la persistance et le champion actuel.

Résultats sur le jeu de test (47 822 lignes, dernier passage de vérification) :

| Modèle | Précision | Rappel | F1 | AUC-PR |
|---|---|---|---|---|
| Persistance (référence) | 0,60 | 0,59 | 0,59 | |
| Régression logistique | 0,69 | 0,78 | 0,73 | 0,83 |
| **Gradient boosting (promu)** | **0,76** | **0,77** | **0,76** | **0,85** |

Les valeurs changent un peu à chaque installation, car l'historique est généré à la date du jour.

Le flux recharge le champion dès sa promotion et prédit à chaque nouveau relevé, avec le
même code de variables que l'entraînement. La table `gold.suivi_predictions` compare
ensuite les prédictions à la réalité.

## Gouvernance, sécurité et protection des données

- **Catalogue :** `gouvernance/catalogue.yml` décrit chaque table et colonne. Le DAG le
  compare aux schémas réels et échoue si une colonne n'est pas documentée.
- **Données personnelles :** nom et téléphone des personnes qui déclarent un incident.
  Le nom n'entre jamais dans Kafka et le téléphone y arrive déjà haché avec un sel.
  Un hachage salé reste un pseudonyme, pas une anonymisation : le sel doit rester secret.
- **Conservation :** l'empreinte est effacée après 90 jours dans Bronze, Silver et Kafka.
- **Droit à l'effacement :** `bash scripts/effacement.sh 0600123456`. La suppression passe
  par le CDC jusqu'à Silver ; l'incident disparaît de Gold au passage suivant du DAG.
  Des copies pseudonymisées restent dans Kafka et Bronze jusqu'à 90 jours.
- **Accès :** un rôle PostgreSQL par usage ; Superset et Grafana lisent avec le rôle `bi`,
  limité à la couche Gold. Les secrets sont dans `.env`, exclu de Git.
- **Cadre :** RGPD et loi marocaine 09-08.

## Tests

```bash
docker compose run --rm --no-deps --entrypoint /opt/venv/bin/python flux -W ignore -m unittest discover -s tests
```

## Réglages (`.env`)

`JOURS_HISTORIQUE` (14 par défaut, 3 au minimum pour l'entraînement), `PAS_LIVE_SECONDES`,
`SPARK_MEMOIRE`, `SPARK_MASTER`.

## Limites connues

- Données simulées : la performance du modèle ne vaut pas pour le trafic réel.
- Un seul nœud Kafka, et Spark en mode local (parallèle, mais sur une machine).
- Kafka n'est ni chiffré ni authentifié ; il n'est accessible que sur le réseau Docker.
- MLflow et Prometheus n'ont pas de connexion par mot de passe.
