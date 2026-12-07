# Compte rendu — Réunion n°8 : revue du Sprint 5 et planification des Sprints 6 et 7

|||
|-|-|
|**Date**|Dimanche 6 décembre 2026|
|**Équipe**|TA\_2 — plateforme de détection d'anomalies de la qualité de l'air|
|**Participants**|Zakaria Daoudi (Scrum Master / DevOps), Ismail Bouabid, Driss Alamass, Aziz Agourram, Abderrahim Elharragui|
|**Rédacteur**|Zakaria Daoudi|
|**Ticket Jira**|AQ-52|

## Ordre du jour

1. Bilan du Sprint 5 (30 novembre → 6 décembre) : Phase 3, MLflow
2. Démonstration : expérimentations, Model Registry, DAG quotidien branché sur MLflow
3. Rétrospective
4. Décisions
5. Planification des Sprints 6 et 7 (7 → 13 décembre, en parallèle)

---

## 1. Bilan du Sprint 5

**Objectif du sprint :** « MLflow en service ; trois familles de modèles comparées et tracées ; le meilleur modèle passe de Staging à Production, piloté depuis Airflow par un opérateur personnalisé. »

**Résultat : objectif atteint.** Les 7 tickets sont terminés et fusionnés sur `main` après relecture et passage des contrôles de la CI.

| Ticket | Résumé | Responsable | Points | Statut |
|---|---|---|---|---|
| AQ-45 | Compte rendu de la revue du Sprint 4 | Zakaria | 1 | Terminé (PR #52) |
| AQ-46 | Serveur MLflow dans le docker-compose | Zakaria | 5 | Terminé (PR #53) |
| AQ-47 | Contrôle qualité du modèle candidat | Driss | 2 | Terminé (PR #54) |
| AQ-48 | Expérimentations : régression logistique, forêt aléatoire, XGBoost | Aziz | 5 | Terminé (PR #55, conclusion PR #59) |
| AQ-49 | MLflow Registry : versions et transitions Staging → Production | Ismail | 5 | Terminé (PR #56) |
| AQ-50 | Lignée et qualité des données d'entraînement dans MLflow | Driss | 3 | Terminé (PR #57) |
| AQ-51 | Opérateurs Airflow personnalisés dans le DAG quotidien | Abderrahim | 5 | Terminé (PR #58) |
| | **Total** | | **26** | |

**Suivi de la vélocité :** Sprint 1 : 22 points · Sprint 2 : 29 · Sprint 3 : 27 · Sprint 4 : 25 · Sprint 5 : 26. Total depuis le début du projet : 129 points.

La Phase 3 du sujet demande cinq tâches. Quatre sont faites : expérimentations, MLflow Tracking, Model Registry, opérateur Airflow personnalisé. La cinquième, l'API FastAPI, ouvre le Sprint 6.

## 2. Démonstration

### 2.1 Comparaison des modèles (AQ-48)

Campagne de 6 essais sur la même fenêtre de 7 jours (19 → 25 novembre), même découpage et même graine. Résultats tracés dans MLflow et résumés dans `docs/metrics/comparaison-modeles.md` :

| Rang | Famille | Réglage | F1 | Précision | Rappel |
|---|---|---|---|---|---|
| 1 | Forêt aléatoire | 300 arbres, profondeur 12 | 0,886 | 1,000 | 0,795 |
| 2 | Régression logistique | C = 0,1 | 0,883 | 0,981 | 0,803 |
| 3 | Forêt aléatoire | 100 arbres | 0,882 | 0,990 | 0,795 |
| 4 | Régression logistique | C = 1,0 | 0,879 | 0,971 | 0,803 |
| 5 | XGBoost | 400 arbres, profondeur 6 | 0,835 | 0,932 | 0,756 |
| 6 | XGBoost | 200 arbres, profondeur 4 | 0,784 | 0,814 | 0,756 |

La forêt aléatoire de 300 arbres est retenue (meilleur F1, aucune fausse alerte). La régression logistique C = 0,1 reste une alternative si l'on veut privilégier le rappel.

### 2.2 Registry et DAG quotidien (AQ-47, AQ-49, AQ-50, AQ-51)

Le DAG `air_quality_daily` passe maintenant par MLflow à chaque exécution :

- `MLflowTrainOperator` entraîne le modèle et trace le run : paramètres, métriques, modèle et lignée des données (fichiers utilisés, empreinte, contrôles qualité) ;
- `evaluate` contrôle le candidat (seuils F1, rappel, taille du test) puis l'enregistre en Staging ;
- `deploy_if_better` compare le candidat au modèle en Production : `deploy_model` (`MLflowPromoteOperator`) le promeut, sinon `skip_deploy` l'archive.

## 3. Rétrospective

**Ce qui a bien fonctionné**

- Les 26 points engagés sont livrés ; la vélocité reste stable (25 à 29 points depuis le Sprint 2).
- Le serveur MLflow (AQ-46) a été fusionné dès le lundi : il n'a bloqué personne.
- Les tests MLflow tournent sur un MLflow local temporaire : la CI reste rapide et n'écrit jamais dans le serveur de l'équipe.

**Ce qu'il faut améliorer**

- AQ-51, qui intègre le travail de tous, a été fusionné le dernier jour du sprint : il restait peu de marge en cas de problème.
- Deux messages de commit ne respectent pas la convention (`docs(aq-48)` en minuscules, texte en anglais) : avec une clé en minuscules, Jira ne rattache pas le commit au ticket.

**Actions**

- Les tickets qui en débloquent d'autres ouvrent leur PR au plus tard le mardi (AQ-53 cette semaine).
- Convention rappelée : `type(portée): AQ-xx description en français`, clé du ticket en majuscules.

## 4. Décisions

1. **Deux sprints en parallèle du 7 au 13 décembre.** Le Sprint 6 termine la Phase 3 (Epic AQ-4) ; le Sprint 7 réalise la Phase 4 (Epic AQ-5). La semaine du 14 au 20 décembre reste pour la finition : rapport, vidéo, soutenance, `v1.0`.
2. **L'API charge le modèle par l'alias `production` du Registry** et le recharge seule quand une nouvelle version est promue : aucun redémarrage après un déploiement.
3. **Surveillance de la dérive par la PSI** (Population Stability Index), sans bibliothèque lourde : en dessous de 0,1 la distribution est stable, au-dessus de 0,25 la dérive est forte. Le seuil est réglable dans le `.env`.
4. **Une dérive déclenche un réentraînement automatique**, qui garde la règle « deploy if better » : un modèle réentraîné moins bon ne remplace jamais celui en production.
5. **Grafana plutôt que Metabase :** les tableaux de bord sont des fichiers JSON versionnés et relus en PR (infrastructure as code). Grafana lit la base avec un compte en lecture seule.
6. **Catalogue simplifié dans PostgreSQL plutôt qu'Amundsen :** le sujet l'autorise, et Amundsen exige Elasticsearch et Neo4j, trop lourds pour nos PC.
7. **Ruff :** `mlflow` est déclaré comme bibliothèque externe (le dossier `mlflow/` du dépôt contient l'image du serveur). Cette PR est fusionnée en premier, avant toutes les autres.

## 5. Planification des Sprints 6 et 7 (7 → 13 décembre)

### Sprint 6 : fin de la Phase 3

**Objectif :** « Le modèle en production est servi par une API et utilisé en temps réel ; ses prédictions sont journalisées, sa performance et sa dérive suivies chaque jour, avec un réentraînement automatique en cas de dérive. »

| Ordre | Ticket | Résumé | Responsable | Points | Relecteur |
|---|---|---|---|---|---|
| 1 | AQ-52 | Compte rendu de la revue du Sprint 5 | Zakaria | 1 | Driss |
| 2 | AQ-53 | API FastAPI `/predict`, `/health`, `/model-info` | Aziz | 5 | Ismail |
| 3 | AQ-54 | Score du modèle Production en temps réel dans le consumer | Ismail | 5 | Aziz |
| 4 | AQ-55 | DAG `model_monitoring` : performance réelle et dérive (PSI) | Abderrahim | 5 | Aziz |
| 5 | AQ-56 | Fiche du modèle générée depuis le Registry | Aziz | 2 | Driss |
| 6 | AQ-57 | Journal des prédictions de l'API dans PostgreSQL | Driss | 3 | Abderrahim |
| 7 | AQ-58 | Image Docker de l'API + profil `api` + tests dans la CI | Zakaria | 3 | Abderrahim |
| 8 | AQ-59 | Réentraînement automatique déclenché par la dérive | Driss | 2 | Zakaria |
| 9 | AQ-60 | Release `v0.3.0` : fin de la Phase 3 | Zakaria | 1 | Ismail |
| | | **Total** | | **27** | |

### Sprint 7 : Phase 4

**Objectif :** « Les données sont cataloguées avec leur lignée et leur qualité ; trois tableaux de bord suivent l'air, les modèles et les pipelines. »

| Ordre | Ticket | Résumé | Responsable | Points | Relecteur |
|---|---|---|---|---|---|
| 1 | AQ-61 | Catalogue simplifié : tables de métadonnées et ingestion automatique | Driss | 5 | Ismail |
| 2 | AQ-62 | Grafana provisionné + tableau de bord « qualité de l'air en temps réel » | Zakaria | 5 | Abderrahim |
| 3 | AQ-63 | Page web du catalogue (`/catalog` servie par l'API) | Aziz | 2 | Driss |
| 4 | AQ-64 | Tableau de bord « performance des modèles » | Abderrahim | 3 | Aziz |
| 5 | AQ-65 | Tableau de bord « métriques DataOps » | Ismail | 3 | Zakaria |
| | | **Total** | | **18** | |

**Dépendances**

```
Sprint 6
  AQ-53 API ─┬─► AQ-54 score temps réel
             ├─► AQ-55 surveillance ──► AQ-59 réentraînement sur dérive
             ├─► AQ-57 journal des prédictions
             └─► AQ-58 image Docker + CI
  AQ-56 fiche du modèle : indépendant
  tous les tickets du Sprint 6 ──► AQ-60 release v0.3.0 (en dernier)

Sprint 7
  AQ-61 catalogue + AQ-53 API ──► AQ-63 page /catalog
  AQ-62 Grafana + AQ-55 ────────► AQ-64 tableau « performance des modèles »
  AQ-62 Grafana ────────────────► AQ-65 tableau « métriques DataOps »
```

**Points d'attention**

- 45 points dans la semaine, au-dessus de notre vélocité (25 à 29). Priorité : AQ-53, AQ-54, AQ-55, AQ-58, AQ-61 et AQ-62. AQ-56, AQ-59, AQ-63, AQ-64 et AQ-65 peuvent glisser à la semaine du 14 au 20 décembre sans rien bloquer.
- AQ-53 est le goulot de la semaine : `mlops/scoring.py` (chargement du modèle Production) est réutilisé par AQ-54 et AQ-55.
- Après la fusion d'AQ-53 : `git pull`, puis `pip install -r requirements.txt` (FastAPI arrive).

---

**Prochaine réunion :** dimanche 13 décembre 2026 — revue des Sprints 6 et 7, préparation de la finition.
