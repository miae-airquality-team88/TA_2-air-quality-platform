# Latence du streaming avec et sans le score du modèle (AQ-54)

**Mesure du 9 décembre 2026** · simulateur à 5 capteurs (environ 5 messages par seconde) · consumer lancé sur Windows · Kafka et PostgreSQL dans Docker · calcul : `python -m scripts.latency_report`.

## Résultats

| Étape | Sans ML p50 | Sans ML p95 | Avec ML p50 | Avec ML p95 | Écart p95 |
|---|---|---|---|---|---|
| `kafka_vers_traitement` (lecture, règles, score) | 61 ms | 103 ms | 77 ms | 139 ms | **+36 ms** |
| `traitement_vers_db` (attente du lot, écriture) | 1 010 ms | 2 979 ms | 1 984 ms | 2 984 ms | +5 ms |
| **`kafka_vers_db` (de bout en bout)** | 1 068 ms | **3 066 ms** | 2 073 ms | **3 089 ms** | **+23 ms (+0,8 %)** |

Fichiers : `latence-sprint6-sans-ml.csv` (1 553 messages, 8 minutes de régime stable) et `latence-sprint6-avec-ml.csv` (2 937 messages, 10 minutes).

## Analyse

- **Le coût du score est faible.** Le modèle note les messages par petits lots (50 messages ou 0,5 s). Sur l'étape qui l'inclut, `kafka_vers_traitement`, il ajoute 16 ms au p50 et 36 ms au p95. De bout en bout, le p95 passe de 3,07 s à 3,09 s.
- **La latence est dominée par l'écriture en base par lots**, pas par le ML. Avec seulement 5 messages par seconde, un lot n'est presque jamais plein : c'est le délai maximal d'attente qui déclenche l'écriture, d'où un p95 d'environ 3 s dans les deux cas. L'écart de p50 entre les deux mesures (1,07 s contre 2,07 s) vient de ce cycle d'écriture et de la durée plus courte de la mesure « sans ML », pas du score : l'étape de traitement, qui contient le score, ne varie que de 16 ms.
- **Conclusion :** le coût du score est acceptable. Une latence de bout en bout d'environ 3 s au p95 est largement compatible avec un tableau de bord Grafana rafraîchi toutes les 10 s.

## Qualité de détection observée pendant la mesure

Sur les anomalies injectées par le simulateur, les règles métier en détectent 97,6 % et le modèle (version 2 en Production) 80,2 %. C'est attendu : les anomalies du simulateur suivent justement les règles (seuils OMS, valeurs négatives, capteur bloqué). Le modèle sert à repérer des combinaisons inhabituelles que les règles ne décrivent pas. Les deux avis sont donc conservés côte à côte.

## Conditions de mesure et précautions

Deux premiers essais ont été écartés, et cet écart est lui-même instructif :

1. **Gel du poste de 73 s** : Kafka a retiré ses partitions au consumer (« session timed out »), ce qui a faussé la latence de plus d'une minute.
2. **Rattrapage après un arrêt** : au redémarrage, le consumer lit d'abord les messages accumulés pendant son arrêt. Leur ancienneté (jusqu'à 8 minutes) gonfle le p95 si la fenêtre de mesure inclut ce rattrapage.

Les mesures retenues portent donc uniquement sur le régime stable, après la fin du rattrapage. Elles montrent aussi que la latence de bout en bout dépend autant de la disponibilité du consumer et de la validation des offsets que du code de traitement : c'est pour cela que le consumer ne valide les offsets Kafka qu'après avoir tout écrit en base.

*Mesure réalisée par Zakaria Daoudi (ticket repris en l'absence d'Ismail Bouabid).*
