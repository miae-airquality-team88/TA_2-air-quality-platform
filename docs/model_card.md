# Fiche descriptive du modèle (model card)

> Générée automatiquement par `python -m scripts.model_card` à partir du **MLflow Model Registry**.
> Ne pas modifier les chiffres à la main : relancer le script après chaque déploiement.

## 1. Objectif
Détecter automatiquement les **mesures anormales** des capteurs de qualité de l'air
(classification binaire « anomalie / normal », supervisée). Le modèle complète les règles métier
du streaming : il est réentraîné chaque jour par le DAG `air_quality_daily`, contrôlé (AQ-47),
puis promu en Production seulement s'il est meilleur que la version actuelle (AQ-49).

## 2. Version en production
| Élément | Valeur |
|---|---|
| Modèle du Registry | `air_quality_anomaly_model` |
| Version | **2** (stage « Production », alias `production`) |
| Déployée le | 2026-12-05T16:39:58Z |
| Raison du déploiement | f1 0.9 > 0.877 (production) : candidat meilleur |
| Algorithme | Forêt aléatoire (`RandomForestClassifier`, scikit-learn) |
| Hyperparamètres | `n_estimators=300`, `max_depth=12` |
| Run MLflow | `a1574317b6764bea9e986dd5e228c1ef` |
| Origine | DAG `air_quality_daily`, run `manual__2026-12-05T16:28:31+00:00` |

## 3. Données d'entraînement (lignée, AQ-50)
| Élément | Valeur |
|---|---|
| Fichiers utilisés | `measurements_2026-11-19.csv`, `measurements_2026-11-20.csv`, `measurements_2026-11-21.csv`, `measurements_2026-11-22.csv`, `measurements_2026-11-23.csv`, `measurements_2026-11-24.csv`, `measurements_2026-11-25.csv` |
| Période | du 2026-11-19 au 2026-11-25 |
| Empreinte du jeu de données | `01f2a0297780a59e317eae11dabbc73d` |
| Mesures d'entraînement / de test | 7860 / 2620 (découpage 75 % / 25 %, stratifié) |
| Taux d'anomalies | 5.1% |
| Contrôles qualité des journées | ok |
| Étiquette | `injected_anomaly` non vide : anomalie injectée par le simulateur (vérité terrain) |

**Variables les plus utiles** : `issue_count` (0.2855), `no2` (0.1096), `o3` (0.0677), `pm2_5_ratio_15min` (0.0663), `temperature` (0.0583)

## 4. Performances au test (données jamais vues à l'entraînement)
| Métrique | Valeur | Lecture |
|---|---|---|
| **F1** (métrique de décision) | **0.9** | équilibre entre précision et rappel |
| Précision | 1.0 | part des alertes du modèle qui sont de vraies anomalies |
| Rappel | 0.8182 | part des vraies anomalies retrouvées par le modèle |
| Exactitude | 0.9908 | peu informative : les anomalies sont rares |
| ROC AUC | 0.9408 | 1 = classement parfait, 0,5 = hasard |

## 5. Performance en production (DAG `model_monitoring`, AQ-55)
| Jour | F1 réel | Précision | Rappel | PSI max | Dérive |
|---|---|---|---|---|---|
| 2026-12-17 | 0.8357 | 0.9974 | 0.719 | 0.0024 (pm10) | non |
| 2026-12-16 | 0.8538 | 1.0 | 0.7448 | 0.0022 (pm10) | non |
| 2026-12-14 | 0.8543 | 1.0 | 0.7456 | 0.0015 (temperature) | non |
| 2026-12-13 | 0.8523 | 0.9997 | 0.7428 | 0.0017 (temperature) | non |
| 2026-12-10 | 0.8515 | 0.9997 | 0.7415 | 0.0017 (temperature) | non |
| 2026-12-08 | 0.8846 | 0.9787 | 0.807 | 4.9798 (humidity) | oui |

## 6. Historique des versions
| Version | Stage | F1 | Décision | Raison |
|---|---|---|---|---|
| 10 | Archived | 0.8892 | kept_current | f1 0.8892 <= 0.9 (production) : on garde le modèle actuel |
| 9 | Archived | 0.8928 | kept_current | f1 0.8928 <= 0.9 (production) : on garde le modèle actuel |
| 8 | Archived | 0.8887 | kept_current | f1 0.8887 <= 0.9 (production) : on garde le modèle actuel |
| 7 | Archived | 0.8937 | kept_current | f1 0.8937 <= 0.9 (production) : on garde le modèle actuel |
| 6 | Archived | 0.7826 | kept_current | f1 0.7826 <= 0.9 (production) : on garde le modèle actuel |
| 5 | Archived | 0.7826 | kept_current | f1 0.7826 <= 0.9 (production) : on garde le modèle actuel |
| 4 | Archived | 0.9 | kept_current | f1 0.9 <= 0.9 (production) : on garde le modèle actuel |
| 3 | Archived | 0.9 | kept_current | f1 0.9 <= 0.9 (production) : on garde le modèle actuel |
| 2 | Production | 0.9 | deployed | f1 0.9 > 0.877 (production) : candidat meilleur |
| 1 | Archived | 0.877 | deployed | aucun modèle en production : le candidat est déployé |

## 7. Choix du modèle
Comparaison de trois familles sur les mêmes données (AQ-48) :
`docs/metrics/comparaison-modeles.md`.

## 8. Limites connues
- **Capteur bloqué peu détecté** : le modèle examine chaque mesure seule, sans la comparer à la
  précédente ; une mesure « bloquée » ressemble à une mesure normale. La règle métier
  `capteur_bloque` du streaming reste nécessaire.
- **Données simulées** : les étiquettes viennent du simulateur. Les performances sur des
  anomalies réelles (OpenAQ) ne sont pas mesurées, faute d'étiquettes.
- **Valeurs absentes** : remplacées par -1 avec un indicateur ; le modèle s'appuie fortement sur
  ces indicateurs, déjà couverts par la validation.
