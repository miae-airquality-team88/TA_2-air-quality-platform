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
| Version | **1** (stage « Production », alias `production`) |
| Déployée le | 2026-12-07T13:18:44Z |
| Raison du déploiement | - |
| Algorithme | Forêt aléatoire (`RandomForestClassifier`, scikit-learn) |
| Hyperparamètres | `n_estimators=300`, `max_depth=12` |
| Run MLflow | `8f2182842f4c48338a08a44a15cf59cf` |
| Origine | source `experiment` |

## 3. Données d'entraînement (lignée, AQ-50)
| Élément | Valeur |
|---|---|
| Fichiers utilisés | non enregistrés pour ce run |
| Période | - |
| Empreinte du jeu de données | `-` |
| Mesures d'entraînement / de test | 7560 / 2520 (découpage 75 % / 25 %, stratifié) |
| Taux d'anomalies | - |
| Contrôles qualité des journées | - |
| Étiquette | `injected_anomaly` non vide : anomalie injectée par le simulateur (vérité terrain) |

**Variables les plus utiles** : `issue_count` (0.284), `no2` (0.1214), `o3` (0.0762), `temperature` (0.0546), `pm2_5_ratio_15min` (0.0535)

## 4. Performances au test (données jamais vues à l'entraînement)
| Métrique | Valeur | Lecture |
|---|---|---|
| **F1** (métrique de décision) | **0.886** | équilibre entre précision et rappel |
| Précision | 1.0 | part des alertes du modèle qui sont de vraies anomalies |
| Rappel | 0.7953 | part des vraies anomalies retrouvées par le modèle |
| Exactitude | 0.9897 | peu informative : les anomalies sont rares |
| ROC AUC | 0.9243 | 1 = classement parfait, 0,5 = hasard |

## 5. Performance en production (DAG `model_monitoring`, AQ-55)
_Pas encore de surveillance pour cette version._

## 6. Historique des versions
| Version | Stage | F1 | Décision | Raison |
|---|---|---|---|---|
| 1 | Production | 0.886 | - | - |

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
