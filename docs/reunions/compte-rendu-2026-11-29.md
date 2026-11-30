# Compte rendu — Réunion n°7 : revue du Sprint 4 et planification du Sprint 5

|||
|-|-|
|**Date**|Dimanche 29 novembre 2026|
|**Équipe**|TA\_2 — plateforme de détection d'anomalies de la qualité de l'air|
|**Participants**|Zakaria Daoudi (Scrum Master / DevOps), Ismail Bouabid, Driss Alamass, Aziz Agourram, Abderrahim Elharragui|
|**Rédacteur**|Zakaria Daoudi|
|**Ticket Jira**|AQ-45|

## Ordre du jour

1. Bilan du Sprint 4 (23 → 29 novembre) : fin de la Phase 2
2. Démonstration : backfill, alertes, surveillance du consumer
3. Rétrospective
4. Décisions
5. Planification du Sprint 5 (30 novembre → 6 décembre) : début de la Phase 3

\---

## 1\. Bilan du Sprint 4

**Objectif du sprint :** « Phase 2 terminée : rejeu de l'historique par un DAG de backfill, alertes automatiques en cas d'échec. »

**Résultat : objectif atteint.** Les 10 tickets sont terminés et fusionnés sur `main` après relecture et passage des 4 contrôles de la CI. La release `v0.2.0` marque la fin de la Phase 2.

|Ticket|Résumé|Responsable|Points|Statut|
|-|-|-|-|-|
|AQ-35|Compte rendu de la revue du Sprint 3|Zakaria|1|Terminé (PR #41)|
|AQ-36|Générateur d'historique : 30 jours simulés|Driss|3|Terminé (PR #42)|
|AQ-37|Historique réel OpenAQ en base|Aziz|3|Terminé (PR #43)|
|AQ-38|Alertes en cas d'échec + historique des alertes en base|Ismail|3|Terminé (PR #45)|
|AQ-39|DAG de surveillance du consumer (+ correction de `compute\\\_lag`)|Ismail|2|Terminé (PR #46)|
|AQ-40|Fiche descriptive du modèle (model card)|Aziz|2|Terminé (PR #47)|
|AQ-41|DAG de backfill (`catchup=True`, dates de début et de fin)|Abderrahim|5|Terminé (PR #48)|
|AQ-42|Tests de structure des DAGs dans la CI|Zakaria|3|Terminé (PR #51)|
|AQ-43|Rapport qualité de la période rejouée|Driss|2|Terminé (PR #44)|
|AQ-44|Release `v0.2.0` : fin de la Phase 2|Zakaria|1|Terminé (PR #50)|
||**Total**||**25**||

**Suivi de la vélocité :** Sprint 1 : 22 points · Sprint 2 : 29 · Sprint 3 : 27 · Sprint 4 : 25. Total des Phases 1 et 2 : 103 points.

## 2\. Démonstration

### 2.1 Backfill de 30 journées (AQ-36, AQ-41, AQ-43)

Le DAG `air\\\_quality\\\_backfill` a rejoué la période du 27 octobre au 25 novembre (fichier `docs/metrics/qualite-backfill-2026-10-27\\\_2026-11-25.csv`) :

* 30 journées, 43 200 mesures ;
* les 30 journées passent les 3 contrôles qualité (volume, complétude, fraîcheur) ;
* complétude de 97,1 % sur la période, entre 96,3 % et 98,2 % selon la journée ;
* 2 664 anomalies enregistrées.

### 2.2 Modèle en production (AQ-40)

D'après la fiche `docs/model\\\_card.md` : forêt aléatoire déployée le 27 novembre par `air\\\_quality\\\_daily`, entraînée sur une journée (1 080 mesures d'entraînement, 360 de test). F1 0,80 · précision 0,92 · rappel 0,71 · ROC AUC 0,92.

### 2.3 Alertes et surveillance (AQ-38, AQ-39)

Une tâche en échec déclenche une alerte (Slack, email ou aucun canal) enregistrée dans `pipeline\\\_alerts`. Le DAG `streaming\\\_monitor` vérifie toutes les 15 minutes que le consumer est vivant et à jour, et n'alerte qu'au changement de situation.

## 3\. Rétrospective

**Ce qui a bien fonctionné**

* Les 25 points engagés sont livrés ; la vélocité est stable depuis le Sprint 2.
* L'ordre de fusion fixé par les dépendances Jira a évité les conflits Git.
* La CI vérifie maintenant aussi la structure des DAGs (AQ-42).

**Ce qu'il faut améliorer**

* Le modèle en production n'a vu qu'une journée de données, alors que le backfill en a produit trente : l'entraînement et le backfill n'ont pas été lancés sur le même poste.

**Actions**

* Au Sprint 5, chaque entraînement est tracé dans MLflow avec la liste exacte des données utilisées (AQ-50) : on saura toujours sur quelles journées un modèle a appris.

## 4\. Décisions

1. **Le Sprint 5 ouvre la Phase 3 (MLflow).** Le serveur MLflow, reporté du Sprint 4, est le premier ticket technique (AQ-46).
2. **MLflow 2.22, version figée.** Le sujet demande des transitions de stage Staging → Production, dépréciées par MLflow depuis la version 2.9 au profit des alias. Nous faisons les deux : stage « Production » et alias `production`.
3. **Contrôle qualité du modèle avant le Registry (AQ-47) :** un candidat sous les seuils minimaux (F1, rappel, taille du jeu de test) n'est jamais enregistré.
4. **Le DAG quotidien garde sa branche visible** (`deploy\\\_if\\\_better` → `deploy\\\_model` | `skip\\\_deploy`) ; entraînement et promotion passent par des opérateurs Airflow personnalisés (AQ-51).

## 5\. Planification du Sprint 5 (30 novembre → 6 décembre)

**Objectif :** « MLflow en service ; trois familles de modèles comparées et tracées ; le meilleur modèle passe de Staging à Production, piloté depuis Airflow par un opérateur personnalisé. »

|Ordre|Ticket|Résumé|Responsable|Points|Relecteur|
|-|-|-|-|-|-|
|1|AQ-45|Compte rendu de la revue du Sprint 4|Zakaria|1|Ismail|
|2|AQ-46|Serveur MLflow dans le docker-compose|Zakaria|5|Aziz|
|3|AQ-47|Contrôle qualité du modèle candidat|Driss|2|Abderrahim|
|4|AQ-48|Expérimentations : régression logistique, forêt aléatoire, XGBoost|Aziz|5|Driss|
|5|AQ-49|MLflow Registry : versions et transitions Staging → Production|Ismail|5|Abderrahim|
|6|AQ-50|Lignée et qualité des données d'entraînement dans MLflow|Driss|3|Aziz|
|7|AQ-51|Opérateurs Airflow personnalisés dans le DAG quotidien|Abderrahim|5|Zakaria|
|||**Total**||**26**||

**Dépendances**

```
AQ-46 serveur MLflow ─┬─► AQ-48 expérimentations ──┐
                      ├─► AQ-49 Registry ──────────┤
                      └─► AQ-50 lignée ────────────┼─► AQ-51 opérateurs + DAG
AQ-47 contrôle du modèle ──────────────────────────┘
```

**Points d'attention**

* Après la fusion d'AQ-46 : `git pull`, puis `pip install -r requirements.txt` (MLflow et XGBoost arrivent).
* Les tests utilisent un MLflow local temporaire : ils n'écrivent jamais dans le serveur de l'équipe.

\---

**Prochaine réunion :** dimanche 6 décembre 2026 — revue du Sprint 5 et planification du Sprint 6.

