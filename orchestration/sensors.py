"""Conditions attendues par les sensors du DAG quotidien (AQ-33, AQ-34).

1. new_data_sql() — pour le SqlSensor « wait_new_data » (AQ-33) :
   requête qui renvoie VRAI quand la journée contient assez de mesures.
   Le SqlSensor d'Airflow l'exécute à intervalles réguliers jusqu'à ce que
   la première valeur du résultat soit vraie.

2. is_streaming_done() — pour le PythonSensor « wait_streaming_done » (AQ-34) :
   vrai quand le consumer streaming a traité toutes les données de la journée,
   d'après son signal d'activité (table pipeline_heartbeats), y compris quand le
   flux ne s'arrête jamais (AQ-79).
"""
from datetime import date, datetime, time, timedelta, timezone

MIN_NEW_ROWS = 100

# Flux continu (AQ-79) : avec le simulateur qui envoie sans arrêt, le retard Kafka
# n'est presque jamais exactement 0 (quelques messages arrivent pendant chaque lot).
# On considère alors la journée terminée si le consumer traite déjà des mesures
# postérieures à minuit d'au moins CONTINUOUS_MARGIN, avec un retard faible.
CONTINUOUS_MARGIN = timedelta(minutes=10)
CONTINUOUS_MAX_LAG = 500


def new_data_sql(day_expr, min_rows=MIN_NEW_ROWS):
    """Requête du SqlSensor : vrai si la journée `day_expr` contient au moins `min_rows` mesures.

    `day_expr` est une date 'AAAA-MM-JJ' ou un modèle Jinja d'Airflow qui produit
    cette date au moment de l'exécution (ex. "{{ data_interval_start | ds }}").
    """
    return (
        f"SELECT COUNT(*) >= {int(min_rows)} FROM measurements "
        f"WHERE measured_at >= '{day_expr}'::timestamp AT TIME ZONE 'UTC' "
        f"AND measured_at < ('{day_expr}'::date + 1)::timestamp AT TIME ZONE 'UTC'"
    )


HEARTBEAT_SQL = """
SELECT status, last_seen, consumer_lag, pending_rows, last_measured_at
FROM pipeline_heartbeats WHERE component = %s
"""


def is_streaming_done(conn, day, component="aq-streaming"):
    """Vrai si le consumer a traité toutes les données de la journée `day`.

    Le dernier signal d'activité du consumer doit avoir été envoyé APRÈS la fin de
    la journée (minuit UTC) : le consumer tournait encore quand la journée s'est
    terminée. Ensuite, l'un des deux cas suffit :

      a. consumer à jour : retard Kafka nul (consumer_lag = 0) et aucune ligne en
         attente d'écriture (pending_rows = 0) ;
      b. flux continu (AQ-79) : le consumer traite déjà des mesures postérieures à
         minuit d'au moins 10 minutes (last_measured_at) et son retard reste faible
         (≤ 500 messages, quelques secondes de flux). Les mesures de `day` sont donc
         toutes lues, et écrites, puisque les lots partent au plus toutes les 2 s.

    Renvoie (vrai/faux, explication).
    """
    if isinstance(day, str):
        day = date.fromisoformat(day)
    day_end = datetime.combine(day + timedelta(days=1), time(0), tzinfo=timezone.utc)
    with conn.cursor() as cur:
        cur.execute(HEARTBEAT_SQL, (component,))
        row = cur.fetchone()
    if row is None:
        return False, "aucun signal du consumer (n'a jamais tourné ?)"
    status, last_seen, lag, pending, last_measured_at = row
    if last_seen < day_end:
        return False, f"dernier signal à {last_seen:%Y-%m-%d %H:%M} UTC, avant la fin de la journée"
    if lag == 0 and not pending:
        return True, (f"streaming à jour (consumer {status}, "
                      f"dernier signal {last_seen:%H:%M:%S} UTC)")
    if (lag is not None and lag <= CONTINUOUS_MAX_LAG and last_measured_at is not None
            and last_measured_at >= day_end + CONTINUOUS_MARGIN):
        return True, (f"flux continu : mesures traitées jusqu'à "
                      f"{last_measured_at:%Y-%m-%d %H:%M} UTC, retard Kafka {lag} message(s)")
    if lag is None or lag > 0:
        return False, f"retard Kafka = {lag} message(s) restant à lire"
    return False, f"{pending} ligne(s) en attente d'écriture en base"


def streaming_done_for_sensor(day):
    """Version pour le PythonSensor d'Airflow : ouvre la connexion, affiche la raison."""
    from common.db import get_connection

    conn = get_connection()
    try:
        done, reason = is_streaming_done(conn, day)
    finally:
        conn.close()
    print(reason)
    return done
