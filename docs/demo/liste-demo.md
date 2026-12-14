# Liste de démonstration (AQ-68)

Ce document sert à enregistrer la vidéo (AQ-74, 8 minutes au maximum) et à préparer la démonstration de la soutenance. Il se lit avec la recette automatique :

```
python -m scripts.check_platform
```

La démonstration ne commence que lorsque la recette affiche **« Plateforme prête pour la démonstration »**.

---

## 1. Préparer le poste (la veille ou 30 minutes avant)

| Étape | Commande | Résultat attendu |
|---|---|---|
| Code à jour | `git checkout main && git pull` | Dernier commit de `main` |
| Dépendances | `pip install -r requirements.txt` | Aucune erreur |
| Tables | `python -m scripts.init_db` | Tous les fichiers `sql/*.sql` exécutés |
| Services | `docker compose --profile app --profile airflow --profile api --profile dashboards up -d --build` | Tous les conteneurs `Up`, la plupart `healthy` |
| Compte Grafana | `python -m scripts.grafana_reader` | Lecture seule accordée sur `airquality`, `airflow` et `mlflow` |
| Catalogue | `python -m catalog.refresh` | 16 jeux de données, 16 liens de lignée |
| Recette | `python -m scripts.check_platform` | 14/14 contrôles réussis |

**Données à préparer pour la démonstration :**

- **Historique du backfill** (si la base est neuve) : `python -m ingestion.history --start 2026-10-27 --end 2026-11-25 --seed 42`, puis activer `air_quality_backfill` dans Airflow.
- **Journée « changement de saison »** pour la dérive :
  ```
  python -m ingestion.history --start 2026-12-08 --end 2026-12-08
  docker exec aq-postgres psql -U airquality -d airquality -c "UPDATE measurements SET humidity = LEAST(humidity + 30, 100), temperature = temperature + 8 WHERE measured_at >= '2026-12-08' AND measured_at < '2026-12-09';"
  ```
- Laisser tourner le streaming au moins **15 minutes** avant l'enregistrement, pour que les courbes de Grafana soient remplies.

**À ne pas faire avant ou pendant l'enregistrement :**

- ❌ `docker compose down` : Kafka n'a pas de volume, ses offsets repartent de 0 et les nouvelles mesures sont ignorées. Utiliser `stop` / `start`.
- ❌ Modifier un tableau de bord dans l'interface de Grafana : seuls les fichiers du dépôt comptent.
- ❌ Lancer une démonstration sans avoir vu la recette au vert.

**Onglets à ouvrir à l'avance :** Kafka UI (http://localhost:8085), Airflow (http://localhost:8080), MLflow (http://localhost:5000), API (http://localhost:8000/docs et `/catalog`), Grafana (http://localhost:3000), le dépôt GitHub (Releases) et Jira (le tableau du sprint).

---

## 2. Scénario de la vidéo (8 minutes)

| Temps | Partie | Ce qu'on montre | Ce qu'on dit (chiffres clés) |
|---|---|---|---|
| 0:00 – 0:45 | Introduction | Schéma d'architecture, `docker compose ps` | Une plateforme complète qui démarre avec `docker compose`, en 4 phases, développée en 8 sprints Scrum |
| 0:45 – 1:45 | **Phase 1 : ingestion et streaming** | Kafka UI : les 3 topics et des messages de `raw_data` ; console du consumer (lignes `lus=…` et `score ML (v2)`) | 5 capteurs simulés, anomalies injectées ; validation, règles OMS et score du modèle ; latence p95 de bout en bout ≈ 3,1 s |
| 1:45 – 3:00 | **Phase 2 : orchestration** | Airflow : vue Graph d'`air_quality_daily` (11 tâches), grille d'`air_quality_backfill` (30 journées vertes), un échec volontaire de `validate_quality` | Sensors, contrôles qualité, « deploy if better » ; backfill de 30 jours sur 30 ; alertes en cas d'échec |
| 3:00 – 5:00 | **Phase 3 : MLOps** | MLflow : comparaison des 6 runs, Registry (version 2 en Production) ; API `/docs` : exécuter l'exemple de `POST /predict`, puis `/model-info` ; `model_monitoring` sur le 08/12 : `trigger_retrain` vert | Forêt aléatoire retenue, F1 0,900 ; API dans Docker ; dérive PSI 4,98 > 0,25, réentraînement déclenché, candidat non meilleur donc production conservée |
| 5:00 – 7:00 | **Phase 4 : gouvernance et visualisation** | Page `/catalog` (lignée d'une table) ; les 3 tableaux Grafana : temps réel (courbes qui défilent), performance des modèles, métriques DataOps | 16 jeux de données, 16 liens de lignée ; Grafana « as code », compte en lecture seule |
| 7:00 – 8:00 | Robustesse et conclusion | `docker stop aq-mlflow` → `curl /health` : `degraded` ; `docker start aq-mlflow` → retour à `ok` ; page Releases de GitHub (`v0.1.0` → `v1.0`) | Le streaming et l'API ne dépendent jamais du ML ; 4 releases, CI verte sur toutes les PR |

Conseils d'enregistrement : un plan par partie (on coupe entre les parties au montage), la souris lente, le zoom du navigateur à 125 %, et les fenêtres de terminal en police large.

---

## 3. Contrôle avant chaque partie

| Partie | Vérification rapide | Si ça ne va pas |
|---|---|---|
| Phase 1 | Grafana « temps réel » : 5 capteurs actifs | `docker start aq-simulator aq-streaming` |
| Phase 2 | `air_quality_daily` activé, pas d'exécution bloquée | Marquer l'exécution bloquée en échec (Browse → DAG Runs) |
| Phase 3 | `curl http://localhost:8000/health` → `"status":"ok"` | `docker start aq-mlflow`, attendre 5 minutes |
| Phase 4 | `/catalog` s'affiche | `python -m catalog.refresh` |
| Robustesse | MLflow redémarré après la démonstration | `docker start aq-mlflow` |

## 4. Plan B

Si un service ne répond pas pendant la soutenance, on passe à la vidéo enregistrée pour cette partie, sans chercher à réparer en direct. La vidéo et les captures du rapport couvrent toutes les parties du scénario.
