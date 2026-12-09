"""Score du modèle en production dans le streaming (AQ-54).

Les règles métier (AQ-21) détectent les anomalies connues. Le modèle ML, lui,
donne une PROBABILITÉ d'anomalie à chaque message : les deux avis sont publiés
côte à côte dans processed_data et enregistrés en base.

Choix techniques :
  - SCORE PAR PETITS LOTS : prédire 50 messages d'un coup coûte à peu près le
    même temps que d'en prédire un seul (≈ 9 ms pour la forêt aléatoire). Le
    consumer accumule donc les messages au plus 50 ou 0,5 s, puis les note ;
  - RECHARGEMENT AUTOMATIQUE : toutes les 5 min, on regarde si une autre version
    est passée en Production dans le Registry ; si oui, on la charge ;
  - DÉGRADATION PROPRE : sans MLflow ou sans modèle en production, le streaming
    continue avec les règles seules (les champs ml_* restent vides).
"""
from collections import Counter

from mlops.scoring import ModelUnavailable, ProductionModel


class StreamScorer:
    """Ajoute ml_anomaly_score / ml_is_anomaly / ml_model_version aux messages traités."""

    def __init__(self, model=None, refresh_every_s=300, enabled=True):
        self.model = model if model is not None else ProductionModel()
        self.refresh_every_s = refresh_every_s
        self.enabled = enabled
        self.stats = Counter()
        if enabled and not self.model.ready:
            try:
                self.model.load()
                print(f"Score ML activé : modèle version {self.model.version}")
            except ModelUnavailable as exc:
                print(f"Score ML désactivé pour l'instant ({exc}) : règles seules")

    def score_batch(self, messages):
        """Note une liste de messages traités (modifiés sur place). Ne lève jamais."""
        messages = [m for m in messages if m is not None]
        if not self.enabled or not messages:
            return messages
        if self.model.refresh_if_changed(self.refresh_every_s):
            print(f"Nouveau modèle en production chargé : version {self.model.version}")
        if not self.model.ready:
            self.stats["sans_modele"] += len(messages)
            return messages
        try:
            predictions = self.model.predict(messages)
        except Exception as exc:     # le streaming ne doit jamais s'arrêter à cause du ML
            self.stats["erreurs"] += len(messages)
            print(f"Score ML impossible pour ce lot : {exc}")
            return messages
        for message, prediction in zip(messages, predictions):
            message["ml_anomaly_score"] = prediction["probability"]
            message["ml_is_anomaly"] = prediction["is_anomaly"]
            message["ml_model_version"] = prediction["model_version"]
            self._count(message, prediction)
        return messages

    def _count(self, message, prediction):
        self.stats["notes"] += 1
        if prediction["is_anomaly"]:
            self.stats["signales_ml"] += 1
        if message.get("injected_anomaly"):
            self.stats["injectees"] += 1
            if prediction["is_anomaly"]:
                self.stats["injectees_vues_ml"] += 1

    def summary(self):
        s = self.stats
        if not self.enabled:
            return "score ML : désactivé"
        rate = f"{100 * s['injectees_vues_ml'] / s['injectees']:.1f} %" if s["injectees"] else "-"
        return (f"score ML (v{self.model.version or '-'}) : notés={s['notes']} "
                f"signalés={s['signales_ml']} | anomalies injectées vues par le modèle : "
                f"{s['injectees_vues_ml']}/{s['injectees']} ({rate})")
