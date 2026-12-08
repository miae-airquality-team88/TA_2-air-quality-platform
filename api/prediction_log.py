"""Journalise les résultats de /predict après l'envoi de la réponse (AQ-57)."""
import json
import logging
from contextlib import closing

from psycopg2.extras import execute_values

from common.db import get_connection

logger = logging.getLogger(__name__)

INSERT_SQL = """
    INSERT INTO predictions (requested_at, request_id, sensor_id, measured_at, input,
                             is_anomaly, probability, model_version, duration_ms)
    VALUES %s
"""


def prediction_rows(request_id, messages, predictions, duration_ms, *, requested_at):
    """Associe chaque mesure telle que reçue par le modèle à son résultat."""
    return [
        (
            requested_at,
            request_id,
            prediction["sensor_id"],
            message.get("timestamp"),
            json.dumps(message, ensure_ascii=False, allow_nan=False),
            prediction["is_anomaly"],
            prediction["probability"],
            prediction["model_version"],
            round(duration_ms, 3),
        )
        for message, prediction in zip(messages, predictions, strict=True)
    ]


def log_predictions(request_id, messages, predictions, duration_ms, *, requested_at):
    """Écrit le lot en une transaction. Renvoie 0 si le journal est indisponible."""
    try:
        rows = prediction_rows(
            request_id, messages, predictions, duration_ms, requested_at=requested_at,
        )
        if not rows:
            return 0
        with closing(get_connection(connect_timeout=2)) as conn, conn, conn.cursor() as cursor:
            # Borne aussi l'attente si PostgreSQL répond mais que la table est verrouillée.
            cursor.execute("SET LOCAL statement_timeout = '2s'")
            execute_values(cursor, INSERT_SQL, rows, page_size=len(rows))
    except Exception as exc:
        logger.warning("Écriture du journal impossible pour l'appel %s (%s)",
                       request_id, type(exc).__name__)
        return 0
    return len(rows)
