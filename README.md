# TA_2-air-quality-platform

![CI](https://github.com/miae-airquality-team88/TA_2-air-quality-platform/actions/workflows/ci.yml/badge.svg)
![Release](https://img.shields.io/github/v/release/miae-airquality-team88/TA_2-air-quality-platform)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Licence](https://img.shields.io/badge/licence-MIT-green)

**Plateforme DataOps/MLOps de détection d'anomalies de qualité de l'air en temps réel.**

Des capteurs simulés publient leurs mesures dans Kafka. Un consumer de streaming les valide, applique des règles métier et un modèle de machine learning, puis les stocke dans PostgreSQL. Airflow orchestre les traitements quotidiens (extraction, contrôles qualité, agrégats, réentraînement et surveillance du modèle). MLflow suit les expériences et gère le registre des modèles. Une API FastAPI sert le modèle et Grafana affiche les tableaux de bord. Toute la plateforme démarre avec Docker Compose.

> Projet intégrateur du module **DataOps & MLOps** – Master MIAE, FSA Aït Melloul, Université Ibn Zohr – année 2026/2027.
> Encadrement : Pr. Yasmine Lamari.

---

## Sommaire

1. [Fonctionnalités](#1-fonctionnalités)
2. [Architecture](#2-architecture)
3. [Prérequis](#3-prérequis)
4. [Installation (première fois)](#4-installation-première-fois)
5. [Utilisation au quotidien](#5-utilisation-au-quotidien)
6. [Services et profils](#6-services-et-profils)
7. [DAGs Airflow](#7-dags-airflow)
8. [API](#8-api)
9. [Tests et intégration continue](#9-tests-et-intégration-continue)
10. [Résultats clés](#10-résultats-clés)
11. [Dépannage](#11-dépannage)
12. [Structure du dépôt](#12-structure-du-dépôt)
13. [Documentation](#13-documentation)
14. [Équipe](#14-équipe)

---

## 1. Fonctionnalités

| Phase | Contenu |
|---|---|
| **1. Ingestion et streaming** | Simulateur IoT (5 capteurs autour d'Agadir, environ 90 000 mesures par jour, 5 % d'anomalies injectées et étiquetées : pic, valeur négative, hors plage, capteur bloqué, valeurs manquantes), topics Kafka `raw_data`, `processed_data` et `anomalies`, consumer avec validation du contrat de message, règles métier (seuils OMS, capteur bloqué…) et écriture idempotente dans PostgreSQL |
| **2. Orchestration DataOps** | DAG quotidien avec capteurs (sensors), extraction, contrôles qualité, agrégats journaliers ; DAG de backfill historique ; surveillance du streaming et alertes (Slack ou e-mail) |
| **3. MLOps** | Suivi des expériences MLflow (3 familles de modèles comparées), registre des modèles, déploiement seulement si le candidat est meilleur (« deploy if better »), score du modèle en temps réel dans le streaming, API de prédiction, surveillance de la dérive (PSI) avec réentraînement automatique |
| **4. Gouvernance et visualisation** | Catalogue de données avec lignée (16 jeux de données), 3 tableaux de bord Grafana provisionnés « as code » avec un compte PostgreSQL en lecture seule, recette automatique de la plateforme (14 contrôles) |

## 2. Architecture

```mermaid
flowchart LR
    SIM[Simulateur<br/>5 capteurs] -->|raw_data| K[(Kafka)]
    K --> C[Consumer streaming<br/>validation, règles, score ML]
    C --> PG[(PostgreSQL)]
    C -->|processed_data, anomalies| K
    PG <--> AF[Airflow<br/>5 DAGs]
    AF -->|entraînement, registre| ML[MLflow]
    ML -->|modèle en Production| C
    ML --> API[API FastAPI]
    PG --> API
    PG --> GF[Grafana]
```

| Composant | Technologie |
|---|---|
| Messagerie | Apache Kafka 3.8 (mode KRaft) + Kafka UI |
| Stockage | PostgreSQL 16 (bases `airquality`, `airflow`, `mlflow`) |
| Orchestration | Apache Airflow 2.10 |
| MLOps | MLflow 2.22 (suivi, registre, artefacts), scikit-learn, XGBoost |
| Service du modèle | FastAPI |
| Visualisation | Grafana 11.3 |
| Conteneurisation | Docker Compose (profils) |
| CI | GitHub Actions (ruff, pytest, DAGs, build des images) |

## 3. Prérequis

- **Docker Desktop** (avec Docker Compose v2)
- **Git**
- **Anaconda** ou Miniconda (Python 3.11)
- Sous Windows, les commandes ci-dessous sont écrites pour **Git Bash**

## 4. Installation (première fois)

### 4.1 Récupérer le code et créer l'environnement Python

```bash
git clone https://github.com/miae-airquality-team88/TA_2-air-quality-platform.git
cd TA_2-air-quality-platform
conda create -n airquality python=3.11 -y
conda activate airquality
pip install -r requirements.txt
```

### 4.2 Configurer

```bash
cp .env.example .env
```

Ouvrir `.env` et remplacer **toutes** les valeurs `change_moi` par vos propres mots de passe. Le fichier `.env` n'est jamais commité.

### 4.3 Démarrer l'infrastructure et préparer les données

```bash
# Kafka, PostgreSQL et Kafka UI
docker compose up -d --wait kafka postgres kafka-ui

# Topics Kafka (raw_data, processed_data, anomalies) – relançable sans risque
python -m scripts.create_topics

# Tables PostgreSQL (tous les fichiers sql/*.sql) – relançable sans risque
python -m scripts.init_db
```

### 4.4 Démarrer toute la plateforme

```bash
docker compose --profile app --profile airflow --profile api --profile dashboards up -d --build
```

Le premier démarrage construit les images et prend plusieurs minutes. Ensuite :

```bash
# Compte PostgreSQL en lecture seule pour Grafana
python -m scripts.grafana_reader

# Catalogue de données
python -m catalog.refresh
```

### 4.5 (Facultatif) Charger l'historique

Sur une base neuve, pour disposer de 30 jours d'historique :

```bash
python -m ingestion.history --start 2026-10-27 --end 2026-11-25 --seed 42
```

Puis activer le DAG `air_quality_backfill` dans Airflow.

### 4.6 Vérifier

```bash
python -m scripts.check_platform
```

✅ Attendu : **14/14 contrôles réussis – Plateforme prête pour la démonstration.**

## 5. Utilisation au quotidien

### Démarrer

```bash
conda activate airquality
docker compose --profile app --profile airflow --profile api --profile dashboards start
sleep 90
docker restart aq-simulator   # indispensable après un redémarrage du PC ou de Docker
sleep 60
python -m scripts.check_platform
```

### Arrêter

```bash
docker compose --profile app --profile airflow --profile api --profile dashboards stop
```

> ⚠️ **Toujours `stop`, jamais `docker compose down`.** Kafka n'a pas de volume persistant : `down` supprime le conteneur, les offsets repartent de 0 et les nouvelles mesures entrent en collision avec les anciennes clés `(partition, offset)`. Elles sont alors ignorées sans erreur. Voir [Dépannage](#11-dépannage).

### Après un `git pull` qui modifie `orchestration/` ou `airflow/dags/`

```bash
docker compose restart airflow
```

Le code est monté dans le conteneur, mais Airflow garde en mémoire les modules déjà chargés.

## 6. Services et profils

| Service | Adresse | Profil |
|---|---|---|
| Kafka (depuis Windows) | `localhost:9092` | – (toujours démarré) |
| Kafka (depuis un conteneur) | `kafka:29092` | – |
| Kafka UI | http://localhost:8085 | – |
| PostgreSQL | `localhost:5433` | – |
| Consumer streaming + simulateur | – | `app` |
| Airflow | http://localhost:8080 | `airflow` |
| MLflow | http://localhost:5000 | `mlflow`, `airflow`, `api` |
| API (documentation Swagger) | http://localhost:8000/docs | `api` |
| Grafana | http://localhost:3000 | `dashboards` |

Les profils permettent de ne lancer que ce dont on a besoin. Exemple, pour le streaming seul :

```bash
docker compose --profile app up -d
```

Identifiants : Airflow (`admin` / `AIRFLOW_ADMIN_PASSWORD`), Grafana (`admin` / `GRAFANA_ADMIN_PASSWORD`), définis dans `.env`.

## 7. DAGs Airflow

| DAG | Planification | Rôle |
|---|---|---|
| `air_quality_daily` | quotidien | Attend les données (`wait_new_data`, `wait_streaming_done`), extrait la journée, contrôle sa qualité, calcule les agrégats, entraîne et évalue un modèle candidat, puis le déploie seulement s'il est meilleur |
| `air_quality_backfill` | quotidien, `catchup=True` | Rejoue extraction, contrôles qualité et agrégats sur toute la période historique |
| `model_monitoring` | quotidien | Mesure la performance réelle du modèle en Production et la dérive (PSI) ; au-delà de `DRIFT_PSI_THRESHOLD`, alerte et relance le réentraînement |
| `catalog_refresh` | quotidien | Met à jour le catalogue de données et la lignée |
| `streaming_monitor` | toutes les 15 min | Vérifie que le consumer est vivant et à jour, sinon alerte |

Une journée sans données (plateforme arrêtée) est volontairement refusée par `wait_new_data` : la porte qualité empêche de traiter ou d'entraîner sur des données absentes.

## 8. API

| Méthode | Route | Rôle |
|---|---|---|
| GET | `/health` | `ok`, ou `degraded` si MLflow est injoignable (le service reste disponible) |
| GET | `/model-info` | Nom, version et stage du modèle chargé |
| POST | `/predict` | Score d'anomalie pour une mesure |
| GET | `/catalog` | Catalogue de données et lignée (page HTML) |

Documentation interactive et exemples : http://localhost:8000/docs.

## 9. Tests et intégration continue

```bash
python -m pytest -q   # tests unitaires et d'intégration (PostgreSQL requis pour certains)
ruff check .          # style et imports
```

Chaque Pull Request vers `main` passe par 4 jobs GitHub Actions :

| Job | Vérification |
|---|---|
| Lint (ruff) | Style et ordre des imports |
| Tests (pytest + PostgreSQL) | Tests unitaires et d'intégration sur une vraie base |
| DAGs Airflow | Chargement des DAGs sans erreur et tests de structure |
| Build Docker | Construction des images application, MLflow et API, et validation du `docker-compose.yml` pour tous les profils |

Méthode de travail : un ticket Jira = une branche = une Pull Request relue par un autre membre. Voir [CONTRIBUTING.md](CONTRIBUTING.md).

## 10. Résultats clés

| Indicateur | Valeur | Source |
|---|---|---|
| Modèle retenu | Forêt aléatoire (300 arbres, profondeur 12) | [comparaison-modeles.md](docs/metrics/comparaison-modeles.md) |
| F1 du modèle en Production | 0,900 (précision 1,00, rappel 0,818) | idem |
| Familles comparées | Régression logistique, forêt aléatoire, XGBoost (6 configurations) | idem |
| Latence de bout en bout (p95) | ≈ 3,1 s ; +23 ms avec le score ML | [latence-sprint6.md](docs/metrics/latence-sprint6.md) |
| Dérive détectée (démonstration du 08/12) | PSI 4,98 > 0,25 : réentraînement déclenché, version en Production conservée car le candidat n'était pas meilleur | DAG `model_monitoring` |
| Recette | 14 contrôles automatiques | `scripts/check_platform.py` |

## 11. Dépannage

| Symptôme | Cause | Solution |
|---|---|---|
| Grafana : 0 capteur actif après un redémarrage du PC, conteneurs pourtant « Up » | Le simulateur reste bloqué | `docker restart aq-simulator`, puis `python -m scripts.check_platform --profils app` |
| Aucune nouvelle mesure en base, consumer actif, après un `docker compose down` | Kafka recréé : offsets repartis de 0, collisions sur `(partition, offset)` | Décaler les anciens offsets dans `measurements`, recréer les topics (`python -m scripts.create_topics`), redémarrer `aq-streaming` et `aq-simulator` |
| Une modification de `orchestration/` n'est pas prise en compte par Airflow | Modules gardés en mémoire | `docker compose restart airflow` |
| `wait_new_data` reste en attente pour une journée | Moins de 100 mesures ce jour-là (plateforme arrêtée) | Comportement voulu : marquer l'exécution en échec |
| Git Bash transforme `/opt/...` en `C:/Program Files/Git/opt/...` | Conversion automatique des chemins | Préfixer la commande par `MSYS_NO_PATHCONV=1` |
| Table manquante (ex. `model_monitoring`) | Schéma non mis à jour | `python -m scripts.init_db` |

## 12. Structure du dépôt

```
├── airflow/          DAGs, image et plugins Airflow
├── api/              API FastAPI (service du modèle, page catalogue)
├── catalog/          Catalogue de données (métadonnées, rafraîchissement)
├── common/           Configuration, connexion PostgreSQL, contrat de message
├── docs/             Documentation, métriques, démonstration, comptes rendus
├── grafana/          Tableaux de bord et provisioning « as code »
├── ingestion/        Simulateur, producteur Kafka, historique, OpenAQ
├── mlflow/           Image du serveur MLflow
├── mlops/            Suivi, registre, scoring, surveillance, réentraînement
├── orchestration/    Tâches appelées par les DAGs (extraction, qualité, agrégats…)
├── schemas/          Schéma JSON des messages capteurs
├── scripts/          Outils : topics, init_db, recette, rapports
├── sql/              Schéma PostgreSQL
├── streaming/        Consumer : validation, règles, score ML, stockage
├── tests/            Tests pytest
└── docker-compose.yml
```

## 13. Documentation

| Document | Contenu |
|---|---|
| [docs/model_card.md](docs/model_card.md) | Fiche du modèle en Production (générée depuis le registre MLflow) |
| [docs/metrics/](docs/metrics/) | Comparaison des modèles, latence, qualité du backfill |
| [docs/quality-checks.md](docs/quality-checks.md) | Contrôles qualité des données |
| [docs/demo/liste-demo.md](docs/demo/liste-demo.md) | Scénario et liste de contrôle de la démonstration |
| [docs/reunions/](docs/reunions/) | Comptes rendus des revues de sprint |
| [schemas/README.md](schemas/README.md) | Contrat des messages capteurs |
| [sql/README.md](sql/README.md) | Schéma de la base |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Branches, commits, Pull Requests |

## 14. Équipe

Équipe TA_2 :

- Zakaria Daoudi : zakaria.daoudi.iae@gmail.com
- Ismail Bouabid : ismailbouabid@gmail.com
- Aziz Agourram : aziz19021982@gmail.com
- Dris Alamass : dra444706@gmail.com
- Abderrahim Elharragui : abderrahim.elharragui@gmail.com

Suivi du projet : Jira (projet `AQ`), 8 sprints Scrum.

## Licence

Distribué sous licence MIT. Voir [LICENSE](LICENSE).
