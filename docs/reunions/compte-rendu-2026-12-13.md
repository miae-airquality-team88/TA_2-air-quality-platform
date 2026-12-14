# Compte rendu — Réunion n°9 : revue des Sprints 6 et 7 et planification du sprint de finition

| | |
|---|---|
| **Date** | Dimanche 13 décembre 2026 |
| **Équipe** | TA_2 — plateforme de détection d'anomalies de la qualité de l'air |
| **Participants** | Zakaria Daoudi (Scrum Master / DevOps), Ismail Bouabid, Driss Alamass, Aziz Agourram, Abderrahim Elharragui |
| **Rédacteur** | Zakaria Daoudi |

## Ordre du jour

1. Bilan des Sprints 6 et 7 (7 → 13 décembre, en parallèle) : fin de la Phase 3 et Phase 4
2. Démonstration de bout en bout
3. Incidents rencontrés et solutions
4. Rétrospective
5. Décisions
6. Planification du sprint de finition (14 → 20 décembre)

---

## 1. Bilan des Sprints 6 et 7

**Résultat : objectifs atteints.** Les 14 tickets engagés (45 points) sont terminés et fusionnés sur `main`, après relecture et passage des contrôles de la CI. Les quatre phases du sujet sont réalisées.

### Sprint 6 : fin de la Phase 3 (MLOps)

**Objectif :** « Le modèle en production est servi par une API et utilisé en temps réel ; ses prédictions sont journalisées, sa performance et sa dérive suivies chaque jour, avec un réentraînement automatique en cas de dérive. »

| Ticket | Réalisation | Responsable | Points | Livraison |
|---|---|---|---|---|
| AQ-52 | Compte rendu de la réunion n°8 | Zakaria | 1 | PR #62 |
| AQ-53 | API FastAPI `/predict`, `/health`, `/model-info` | Aziz | 5 | PR #64 |
| AQ-54 | Score du modèle en production dans le consumer | Zakaria (repris pour Ismail, malade) | 5 | PR #67 |
| AQ-55 | DAG `model_monitoring` : performance réelle et dérive (PSI) | Abderrahim | 5 | PR #68 |
| AQ-56 | Fiche du modèle générée depuis le Registry | Aziz | 2 | PR #71 |
| AQ-57 | Journal des prédictions de l'API dans PostgreSQL | Driss | 3 | PR #66 |
| AQ-58 | Règle d'imports Ruff, puis image Docker de l'API, profil `api` et CI | Zakaria | 3 | PR #60 et #70 |
| AQ-59 | Réentraînement automatique déclenché par la dérive | Zakaria (repris pour Driss, indisponible) | 2 | PR #72 |
| AQ-60 | Release `v0.3.0` : fin de la Phase 3 | Zakaria | 1 | Tag et release `v0.3.0` |
| | **Total** | | **27** | |

### Sprint 7 : Phase 4 (gouvernance et visualisation)

**Objectif :** « Les données sont cataloguées avec leur lignée et leur qualité ; trois tableaux de bord suivent l'air, les modèles et les pipelines. »

| Ticket | Réalisation | Responsable | Points | Livraison |
|---|---|---|---|---|
| AQ-61 | Catalogue simplifié : tables de métadonnées et DAG `catalog_refresh` | Driss | 5 | Fusionné sur `main` |
| AQ-62 | Grafana provisionné et tableau « qualité de l'air en temps réel » | Zakaria | 5 | Fusionné sur `main` |
| AQ-63 | Page web du catalogue (`/catalog` servie par l'API) | Aziz | 2 | Fusionné sur `main` |
| AQ-64 | Tableau de bord « performance des modèles » | Abderrahim | 3 | Fusionné sur `main` |
| AQ-65 | Tableau de bord « métriques DataOps » | Ismail | 3 | Fusionné sur `main` |
| | **Total** | | **18** | |

**Suivi de la vélocité :** Sprint 1 : 22 · Sprint 2 : 29 · Sprint 3 : 27 · Sprint 4 : 25 · Sprint 5 : 27 (avec AQ-66) · Sprints 6 et 7 : 45 en une semaine. Total depuis le début du projet : **175 points**.

---

## 2. Démonstration

### 2.1 API de prédiction (AQ-53, AQ-58)

- L'API tourne dans son propre conteneur (`aq-api`, état *healthy*) et répond depuis Windows : `/health`, `/model-info` et la documentation `/docs`.
- Modèle servi : `air_quality_anomaly_model`, version 2, en Production. **F1 0,900**, précision 1,00, rappel 0,818, ROC AUC 0,941, cohérents avec la comparaison finale des modèles (AQ-66).
- **Robustesse :** MLflow arrêté, l'API démarre en quelques secondes en mode dégradé (`"status": "degraded"`) au lieu de planter. Au retour de MLflow, elle recharge le modèle seule, sans redémarrage.

### 2.2 Score du modèle en temps réel (AQ-54)

| Latence p95 | Sans le modèle | Avec le modèle | Écart |
|---|---|---|---|
| Lecture, règles et score | 103 ms | 139 ms | +36 ms |
| **De bout en bout (Kafka → PostgreSQL)** | **3,07 s** | **3,09 s** | **+23 ms (+0,8 %)** |

- Le modèle note les messages par lots (50 messages ou 0,5 s) : son coût est négligeable devant l'écriture en base par lots.
- Sur les anomalies injectées, les règles métier en détectent 97,6 % et le modèle 80,2 %. Les deux avis sont conservés : les règles détectent les anomalies connues, le modèle les combinaisons inhabituelles.
- MLflow arrêté : le streaming continue avec les règles seules, puis le modèle revient seul (« Nouveau modèle en production chargé : version 2 »).

### 2.3 Surveillance et réentraînement (AQ-55, AQ-59)

Essai sur une journée « changement de saison » (8 décembre : humidité +30 %, température +8 °C) :

- `model_monitoring` mesure une dérive forte : **PSI de l'humidité 4,98**, pour un seuil de 0,25 ;
- l'alerte est envoyée et `decide_retrain` prend la branche `trigger_retrain`, qui relance `air_quality_daily` ;
- la décision et sa raison sont tracées en base : « dérive de humidity : PSI 4.9798 > 0.25 » ;
- le DAG relancé réentraîne le modèle puis applique « deploy if better » : **le candidat n'était pas meilleur, la version 2 est restée en Production**. Un réentraînement automatique ne peut donc pas dégrader la production.

### 2.4 Journal des prédictions et fiche du modèle (AQ-57, AQ-56)

- Chaque appel à `/predict` est enregistré dans la table `predictions` (entrée, résultat, probabilité, version du modèle, durée), **après** l'envoi de la réponse : le journal ne ralentit ni ne bloque l'API.
- La fiche du modèle est générée automatiquement depuis le Registry.

### 2.5 Catalogue de données (AQ-61, AQ-63)

- **16 jeux de données** (sources, topics Kafka, tables, fichier, modèle) et **16 liens de lignée**, du capteur jusqu'aux prédictions.
- Rôle, responsable et lignée décrits dans `catalog/metadata.yml` (versionné et relu en PR) ; colonnes, volume, fraîcheur et complétude mesurés automatiquement chaque jour par le DAG `catalog_refresh`.
- Page `/catalog` servie par l'API.

### 2.6 Tableaux de bord Grafana (AQ-62, AQ-64, AQ-65)

- Grafana « as code » : sources et tableaux chargés depuis des fichiers versionnés, sans aucun clic. Tout revient après un `down` puis un `up`.
- Trois tableaux : qualité de l'air en temps réel (rafraîchi toutes les 10 s, seuils OMS), performance des modèles, métriques DataOps.
- Grafana lit les bases avec un compte **en lecture seule** : un `DELETE FROM measurements` lancé depuis Grafana est refusé (`permission denied`).

---

## 3. Incidents et solutions

| Incident | Cause | Solution |
|---|---|---|
| Après un `docker compose down`, les nouvelles mesures n'étaient plus enregistrées, sans aucune erreur | Kafka n'a pas de volume : le topic est recréé et ses offsets repartent de 0. La clé d'unicité `(kafka_partition, kafka_offset)` prend alors les nouveaux messages pour des doublons | Contournement : décalage des offsets des anciennes lignes, sans perte de données. Consigne : `stop` / `start` au lieu de `down`. Correction durable à prévoir (volume Kafka, clé d'unicité plus robuste) |
| Le consumer et l'API mettaient plusieurs minutes à démarrer quand MLflow était arrêté | Le client MLflow réessaie de nombreuses fois par défaut | `MLFLOW_HTTP_REQUEST_MAX_RETRIES=1` et `MLFLOW_HTTP_REQUEST_TIMEOUT=5` dans les services `streaming` et `api` : bascule immédiate sur le mode dégradé |
| Deux premières mesures de latence faussées | Gel du poste (73 s), puis rattrapage des messages accumulés pendant l'arrêt du consumer | Mesure refaite uniquement en régime stable, après la fin du rattrapage |
| `model_monitoring` en échec : table `model_monitoring` absente | `init_db` non relancé après la fusion d'AQ-55 | `python -m scripts.init_db` (scripts idempotents), puis relance de la tâche |
| `wait_streaming_done` en attente prolongée | Le sensor exige un retard Kafka exactement nul, rarement atteint avec un flux continu | Arrêt temporaire du simulateur pour l'essai. Limite à documenter dans le rapport |
| La comparaison des modèles affichait encore F1 0,886 sur `main` | Un commit d'AQ-66 poussé après la fusion de sa PR | Commit repris sur une nouvelle branche (`cherry-pick`), conflit résolu, PR #69 |
| AQ-54 et AQ-59 sans responsable disponible | Ismail malade, Driss indisponible | Tickets repris par Zakaria, changement d'assigné et commentaire dans Jira, relecteurs adaptés |

---

## 4. Rétrospective

**Ce qui a bien fonctionné**

- 45 points livrés en une semaine, sur deux sprints menés en parallèle.
- L'ordre de fusion a évité les conflits : la règle d'imports Ruff d'abord, puis l'API (AQ-53), qui débloquait trois autres tickets.
- Les tests de robustesse (MLflow arrêté, base vide comme dans la CI) ont révélé de vrais défauts, corrigés avant la fusion.
- L'infrastructure « as code » (Docker Compose, Grafana provisionné, catalogue versionné) rend la plateforme reproductible sur chaque poste.

**Ce qu'il faut améliorer**

- 45 points dépassaient notre vélocité habituelle (25 à 29) : deux tickets ont dû être repris par le Scrum Master, ce qui déséquilibre la contribution visible de chacun.
- Les PR ont démarré tard dans la semaine malgré le calendrier : un rappel a été nécessaire le mercredi.
- Des mises à jour locales oubliées (`init_db` après un nouveau script SQL) ont fait perdre du temps.
- Un commit poussé après la fusion de sa PR a laissé `main` incohérent avec la présentation.

**Actions**

- Ne plus pousser sur une branche dont la PR est fusionnée : ouvrir une nouvelle branche et une nouvelle PR.
- Après chaque fusion, appliquer la règle n°8 du guide (`git pull`, `pip install`, `init_db`, profils Docker).
- Documenter les limites connues dans le rapport plutôt que de les cacher.

---

## 5. Décisions

1. **Les Sprints 6 et 7 sont clôturés** dans Jira, ainsi que les Epics AQ-4 (Phase 3) et AQ-5 (Phase 4).
2. **Plus de nouvelle fonctionnalité** : la dernière semaine est consacrée à la finition (rapport, vidéo, soutenance, `v1.0`). Seuls les correctifs nécessaires à la démonstration sont acceptés.
3. **Démonstration enregistrée en vidéo** plutôt qu'en direct, pour éviter tout incident le jour de la soutenance.
4. **Limites connues présentées dans le rapport** : Kafka sans volume persistant et collision d'offsets, sensor `wait_streaming_done` exigeant un retard nul, message de repli de l'API peu précis quand MLflow est injoignable.
5. **Release `v1.0`** à la fin du sprint de finition, avec la Phase 4 et la documentation finale.

---

## 6. Planification du sprint de finition (14 → 20 décembre)

**Objectif :** « Rapport final, vidéo de démonstration et soutenance prêts ; release `v1.0` publiée. »

| Livrable | Contenu | Responsable |
|---|---|---|
| Rapport LaTeX (Overleaf) | Page de garde, tables des matières et des figures, texte justifié ; chacun rédige la partie de ses briques | Toute l'équipe, coordination Zakaria |
| Partie « Ingestion et streaming » | Simulateur, Kafka, consumer, score en temps réel, latence | Ismail |
| Partie « Données et qualité » | Validation, stockage, contrôles qualité, catalogue, journal des prédictions | Driss |
| Partie « Machine learning » | Expérimentations, comparaison, Registry, API, fiche du modèle | Aziz |
| Partie « Orchestration » | DAGs Airflow, backfill, surveillance de la dérive, tableaux de bord | Abderrahim |
| Partie « DevOps et méthode » | Architecture, Docker, CI, Grafana, Scrum, Jira et GitHub, releases | Zakaria |
| Vidéo de démonstration | Scénario de bout en bout, enregistrement et montage | À répartir en début de sprint |
| Soutenance (20 minutes) | Diapositives et répartition de la parole : environ 4 minutes par membre | Toute l'équipe |
| Release `v1.0` | Tag, note de version, README final | Zakaria |

**Points d'attention**

- Tout le monde enregistre avec la même plateforme : `git pull`, `python -m scripts.init_db`, puis les profils Docker nécessaires.
- Pas de `docker compose down` avant l'enregistrement de la vidéo (bogue des offsets Kafka).
- Les chiffres du rapport et des diapositives doivent correspondre à ceux de `main` (comparaison des modèles, latence, dérive).

---

**Prochaine réunion :** dimanche 20 décembre 2026 — répétition de la soutenance et publication de la `v1.0`.
