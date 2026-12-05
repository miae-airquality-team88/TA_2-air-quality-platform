# Comparaison des modèles (2026-11-25)

Fenêtre de données : measurements_2026-11-19.csv, measurements_2026-11-20.csv, measurements_2026-11-21.csv, measurements_2026-11-22.csv, measurements_2026-11-23.csv, measurements_2026-11-24.csv, measurements_2026-11-25.csv

| rang | famille | reglage | f1 | precision | recall | roc_auc | accuracy |
|---|---|---|---|---|---|---|---|
| 1 | random_forest | {'n_estimators': 300, 'max_depth': 12} | 0.9 | 1.0 | 0.8182 | 0.9408 | 0.9908 |
| 2 | logreg | {'C': 0.1} | 0.8926 | 0.9818 | 0.8182 | 0.9056 | 0.9901 |
| 3 | logreg | {'C': 1.0} | 0.8926 | 0.9818 | 0.8182 | 0.9067 | 0.9901 |
| 4 | random_forest | {'n_estimators': 100, 'max_depth': None} | 0.877 | 0.9554 | 0.8106 | 0.9433 | 0.9885 |
| 5 | xgboost | {'n_estimators': 400, 'max_depth': 6, 'learning_rate': 0.05} | 0.8413 | 0.8833 | 0.803 | 0.9249 | 0.9847 |
| 6 | xgboost | {'n_estimators': 200, 'max_depth': 4, 'learning_rate': 0.1} | 0.8168 | 0.8231 | 0.8106 | 0.9238 | 0.9817 |

Meilleur essai : **random_forest** {'n_estimators': 300, 'max_depth': 12} (F1 0.9, rappel 0.8182), run MLflow `d85604f7f55b4971bdbbd8bee5cc5c0b`.
