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

## Conclusion

Six configurations de trois familles de modèles (régression logistique, Random Forest, XGBoost) ont été comparées sur la même fenêtre de 7 jours, avec le même découpage et la même graine. Random Forest avec 300 arbres et une profondeur maximale de 12 obtient le meilleur F1-score (0,900), avec une précision de 1,00 : aucune fausse alerte sur le jeu de test. Son rappel de 0,818 montre en revanche qu'environ une anomalie sur cinq n'est pas détectée.

La régression logistique suit de près (F1 0,893 pour les deux réglages). Elle reste une alternative simple et rapide. Random Forest avec 100 arbres et sans limite de profondeur est en retrait (F1 0,877). XGBoost obtient les résultats les plus faibles sur ces données (F1 0,841 et 0,817).

Nous retenons donc Random Forest (300 arbres, profondeur maximale de 12). C'est le modèle entraîné par le DAG quotidien et en production depuis AQ-66.

Cette campagne a été relancée le 5 décembre sur la machine de démonstration, dans l'environnement du projet (`python -m mlops.experiments --day 2026-11-25`). Les F1 obtenus sont identiques à ceux des runs du DAG : 0,877 pour 100 arbres, 0,900 pour 300 arbres. Mêmes données, même environnement et même graine donnent le même modèle, ce qui montre la reproductibilité permise par MLflow. Une première campagne, faite sur d'autres données générées localement, donnait le même classement (F1 0,886 pour le modèle retenu).
