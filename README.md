# Trafic routier de Casablanca : plateforme Big Data d'analyse et de prédiction

La plateforme surveille 60 tronçons de Casablanca (30 axes, deux sens). Elle ingère les
mesures en flux, contrôle leur qualité, calcule un cube analytique et **repère
les tronçons qui roulent encore mais vont saturer dans 30 minutes**. Elle dit au
gestionnaire où agir en premier et quoi faire, avant le bouchon.

> **Données simulées, météo réelle.** Les noms des axes sont réels, et la pluie et la
> température viennent d'[Open-Meteo](https://open-meteo.com/) (sans Internet, elles sont
> simulées aussi ; la colonne `origine` le dit). Les mesures, les incidents et les
> déclarants sont générés par `simulateur/simulateur.py`. Les coordonnées sont
> approchées. Les résultats décrivent la simulation, pas le trafic réel de la ville.

## Architecture Kappa

```mermaid
flowchart LR
  METEO[Open-Meteo<br/>pluie réelle] --> SIM[Simulateur]
  SIM --> PG[(PostgreSQL<br/>base métier)]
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
| Qualité | Great Expectations sur les quatre tables à l'entrée de Silver, quarantaine | `jobs/commun/qualite.py` |
| Analytics | `GROUP BY CUBE` Spark SQL sur 4 dimensions | `jobs/gold.py` |
| Machine Learning | Pipeline MLlib (GBT, régression logistique), étapes maison, KMeans | `jobs/modele.py`, `jobs/commun/etapes_ml.py`, `jobs/profils_troncons.py` |
| MLOps | DAG Airflow, suivi et registre MLflow | `dags/` |
| Restitution | Superset (pilotage), Grafana (temps réel) | `scripts/superset_dashboard.py`, `monitoring/` |
| Gouvernance | Catalogue, registre RGPD, rôles | `gouvernance/`, `jobs/catalogue.py` |

## Notions Spark du module, et où les trouver

| Notion | Dans le projet | Fichier |
|---|---|---|
| **Transformer** maison | `Calendrier` : ajoute l'heure visée, le week-end. Il n'apprend rien | `jobs/commun/etapes_ml.py` |
| **Estimator** maison | `ProfilHabituel` : `fit()` apprend le taux habituel de chaque tronçon et rend un `Model` | `jobs/commun/etapes_ml.py` |
| **Pipeline / PipelineModel** | 8 étapes, de l'horodatage à la prédiction ; le flux recharge le tout d'un bloc | `jobs/modele.py` |
| Étapes MLlib | `SQLTransformer`, `StringIndexer`, `OneHotEncoder`, `VectorAssembler`, `StandardScaler` | `jobs/modele.py` |
| Grille de réglages, Evaluator | `ParamGridBuilder`, `BinaryClassificationEvaluator`, `ClusteringEvaluator` | `jobs/modele.py` |
| Non supervisé | `KMeans`, nombre de familles choisi par la silhouette | `jobs/profils_troncons.py` |
| Fenêtres glissantes, broadcast join | moyennes sur 5, 15 et 30 min ; petites tables diffusées | `jobs/commun/features.py` |
| Structured Streaming | `foreachBatch`, checkpoints, écritures idempotentes | `jobs/flux.py` |
| Delta Lake | `MERGE`, `OPTIMIZE`, `VACUUM`, partitions | `jobs/flux.py`, `jobs/maintenance.py` |
| Cube Spark SQL | `GROUP BY CUBE`, `GROUPING_ID` | `jobs/gold.py` |
| Parallélisme | même calcul sur 1, 2 puis 4 cœurs | `jobs/benchmark.py` |

```mermaid
flowchart LR
  D[Mesures enrichies] --> C[Calendrier<br/>Transformer]
  C --> P[ProfilHabituel<br/>Estimator]
  P --> Q[SQLTransformer] --> I[StringIndexer<br/>OneHotEncoder] --> V[VectorAssembler<br/>StandardScaler] --> G[GBTClassifier<br/>Estimator]
  G --> M[PipelineModel<br/>rechargé par le flux]
```

## Démarrage

Prérequis : Docker avec Compose v2, **10 Go de RAM alloués à Docker** (8 Go au minimum),
4 cœurs, 25 Go de disque et Internet pour la première construction.
Sous Windows, régler la mémoire de WSL 2 dans `%UserProfile%\.wslconfig` (`memory=10GB`).

```bash
cp .env.example .env          # sous Windows : copy .env.example .env
# modifier les mots de passe dans .env
docker compose up -d --build
docker compose ps             # tout doit être « running », sauf historique et connecteur (« exited 0 »)
docker compose logs -f flux   # suivre le rattrapage de l'historique, Ctrl+C pour quitter
```

**Ancienne version déjà lancée sur ce poste ?** Les tables ont changé : faire d'abord
`docker compose down -v`, qui efface les données locales du projet, puis relancer.

Le premier démarrage enchaîne tout seul : génération de 14 jours d'historique (environ
1,2 million de mesures), capture par Debezium, rattrapage du flux, puis premier passage du
DAG `pipeline_trafic`. Compter **10 à 15 minutes** après la construction des images
(première version mesurée à 10 minutes sur 4 cœurs et 16 Go ; l'entraînement est depuis un peu plus long). Le tableau de bord Superset apparaît à la fin de ce premier passage ;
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

Captures de la première version, à refaire avec les nouveaux panneaux :
[Superset](captures/superset.png), [Grafana](captures/grafana.png).

## Scénario de démonstration

Lancer la plateforme au moins 45 minutes avant : la fiabilité en direct a besoin de 30 minutes
de recul. Le meilleur moment est **juste avant une heure de pointe** (vers 7 h ou 16 h 30 en
semaine), quand des tronçons sont sur le point de basculer. La nuit, il n'y a rien à annoncer.

1. **Ingestion.** `docker compose logs -f simulateur` puis Grafana : un relevé par minute
   traverse Kafka, Bronze, Silver et Gold.
2. **Qualité.** Dans Grafana, « Mesures rejetées, par motif » montre les défauts isolés en quarantaine.
3. **Orchestration.** Dans Airflow, ouvrir `pipeline_trafic` et ses neuf tâches.
4. **Modèle.** Dans MLflow, comparer les quatre essais et les deux références simples ; voir
   l'alias `champion` dans le registre `congestion_30min`.
5. **Décision.** Dans Superset, « Où agir en premier » et « Familles de tronçons ».
6. **Preuve.** Dans Grafana, « Fiabilité du modèle en direct » confronte chaque prédiction à la réalité.
7. **Rejeu Kappa.** Dans Airflow, déclencher `rejeu_kappa` avec `version = v2`. Voir ci-dessous.
8. **Droit à l'effacement.** `bash scripts/effacement.sh 0600123456`.

### Ce que montre le rejeu

Un capteur bloqué envoie une vitesse de 0 alors que des véhicules passent. La logique `v1` accepte
ces mesures, la `v2` les rejette à l'entrée de Silver et adapte les seuils au type de route.
Silver change, donc recalculer Gold ne suffit pas : il faut relire Kafka depuis le début.
La tâche `comparer_versions` affiche les deux résultats avant la bascule.
Le rejeu se répète autant qu'on veut, en choisissant la version qui n'est pas active (v2, puis v1...).

## Modèle de prédiction

- **Cible :** le taux moyen (vitesse / vitesse libre) entre t+28 et t+32 min passe-t-il sous
  le seuil de congestion ?
- **Variables :** moyennes glissantes sur 5, 15 et 30 min, tendance, saturation, occupation,
  heure visée, week-end, dernière pluie relevée, incident en cours, profil habituel du tronçon.
- **Contre les fuites de données :** découpage temporel 60/20/20 avec un trou de 35 min, pluie
  passée seulement, et profil calculé sans le jour de la ligne. Des tests le vérifient.
- **Références :** « comme maintenant » (persistance) et « comme d'habitude » (profil du tronçon).
- **Promotion :** seulement si le F1 de test bat les deux références et le champion actuel.

Résultats sur la période de test (14 jours simulés, météo simulée) :

| Méthode | Précision | Rappel | F1 |
|---|---|---|---|
| Persistance, « comme maintenant » | 0,62 | 0,62 | 0,62 |
| Profil habituel, « comme d'habitude » | 0,77 | 0,66 | 0,71 |
| **Gradient boosting (promu)** | **0,77** | **0,82** | **0,79** |
| dont tronçons encore fluides (bascules) | 0,66 | 0,67 | 0,66 |

La dernière ligne est la plus utile : ce sont les bouchons qu'on peut encore éviter. La persistance
n'en trouve aucun, par construction. Les valeurs changent un peu à chaque installation,
car l'historique est généré à la date du jour.

Le flux recharge le champion dès sa promotion et prédit à chaque relevé avec le même Pipeline.
`jobs/commun/decision.py` transforme ensuite la probabilité en priorité et en action. Ces règles
sont illustratives et devraient être validées par un gestionnaire de trafic.

### Mesurer l'apport de Spark

```bash
docker compose run --rm --no-deps --entrypoint /opt/venv/bin/python flux jobs/benchmark.py
```

Pour un volume plus parlant, mettre `JOURS_HISTORIQUE=90` dans `.env` avant le premier démarrage
(7,8 millions de mesures). Le démarrage est alors nettement plus long ; donner plus de mémoire à
Spark avec `SPARK_MEMOIRE=2g`.

## Gouvernance, sécurité et protection des données

- **Catalogue :** `gouvernance/catalogue.yml` décrit chaque table et colonne. Le DAG le
  compare aux schémas réels et échoue si une colonne n'est pas documentée.
- **Registre des traitements :** `gouvernance/registre_rgpd.md`.
- **Données personnelles :** nom et téléphone des personnes qui déclarent un incident.
  Le nom n'entre jamais dans Kafka et le téléphone y arrive déjà haché avec un sel.
  Un hachage salé reste un pseudonyme, pas une anonymisation : le sel doit rester secret.
- **Conservation :** le nom et le téléphone sont effacés après 90 jours dans la base source,
  et l'empreinte dans Bronze, Silver et Kafka.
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
`SPARK_MEMOIRE`, `SPARK_MASTER`, `METEO_REELLE` (`oui` ou `non`).

## Limites connues

- Données simulées : la performance du modèle ne vaut pas pour le trafic réel.
- Les tronçons sont simulés indépendamment : un bouchon ne se propage pas au tronçon voisin.
- Kafka garde les incidents 90 jours (RGPD) : un rejeu ne retrouve pas les incidents plus anciens.
- Un seul nœud Kafka, et Spark en mode local (parallèle, mais sur une machine).
- Kafka n'est ni chiffré ni authentifié ; il n'est accessible que sur le réseau Docker.
- MLflow et Prometheus n'ont pas de connexion par mot de passe.
