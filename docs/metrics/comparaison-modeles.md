# Comparaison des modèles (2026-11-25)

Fenêtre de données : measurements_2026-11-19.csv, measurements_2026-11-20.csv, measurements_2026-11-21.csv, measurements_2026-11-22.csv, measurements_2026-11-23.csv, measurements_2026-11-24.csv, measurements_2026-11-25.csv

| rang | famille | reglage | f1 | precision | recall | roc_auc | accuracy |
|---|---|---|---|---|---|---|---|
| 1 | random_forest | {'n_estimators': 300, 'max_depth': 12} | 0.886 | 1.0 | 0.7953 | 0.9243 | 0.9897 |
| 2 | logreg | {'C': 0.1} | 0.8831 | 0.9808 | 0.8031 | 0.9007 | 0.9893 |
| 3 | random_forest | {'n_estimators': 100, 'max_depth': None} | 0.8821 | 0.9902 | 0.7953 | 0.8978 | 0.9893 |
| 4 | logreg | {'C': 1.0} | 0.8793 | 0.9714 | 0.8031 | 0.904 | 0.9889 |
| 5 | xgboost | {'n_estimators': 400, 'max_depth': 6, 'learning_rate': 0.05} | 0.8348 | 0.932 | 0.7559 | 0.916 | 0.9849 |
| 6 | xgboost | {'n_estimators': 200, 'max_depth': 4, 'learning_rate': 0.1} | 0.7837 | 0.8136 | 0.7559 | 0.9173 | 0.979 |

Meilleur essai : **random_forest** {'n_estimators': 300, 'max_depth': 12} (F1 0.886, rappel 0.7953), run MLflow `8f2182842f4c48338a08a44a15cf59cf`.
