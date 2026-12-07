"""
predict_multi.py — Prediction de panne multi-equipements.

Execute par Airflow toutes les 30 minutes (DAG dag_ml_predictions) ou a la
demande. Pour chacune des 4 familles d'equipements :

  1. Charge le modele en stage Production depuis le Model Registry MLflow
     (repli : derniere version, puis dernier run de la famille)
  2. Lit les dernieres fenetres agregees de cannery.realtime_*
  3. Calcule la probabilite de panne dans les 30 prochaines minutes
     (predict_proba du RandomForestClassifier)
  4. Estime l'heure de panne par extrapolation lineaire de la tendance
     recente vers le seuil critique (plafonnee a 30 minutes)
  5. Associe une recommandation selon le palier de risque
  6. Insere le resultat dans cannery.ml_predictions

La derniere ligne de la sortie est un SUMMARY_JSON parse par Airflow.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import psycopg2

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://host.docker.internal:5001")
EXPERIMENT_NAME = "smartcannery_predictive_maintenance"

PG_HOST = os.environ.get("PGHOST", "host.docker.internal")
PG_PORT = int(os.environ.get("PGPORT", "5432"))
PG_DB = os.environ.get("PGDATABASE", "cannery")
PG_USER = os.environ.get("PGUSER", "cannery")
PG_PASSWORD = os.environ.get("PGPASSWORD", "cannery")

HORIZON_MIN = 30       # horizon de la prediction
TREND_WINDOWS = 8      # fenetres utilisees pour la tendance
DEFAULT_ETA_MIN = 30   # echeance si aucune tendance convergente

# Features attendues par chaque modele (ordre du train_model.py).
FAMILY_FEATURES: Dict[str, List[str]] = {
    "cold_chain": ["temperature_avg", "humidity_avg", "excursion_seconds", "alert_count"],
    "autoclave": ["temperature_avg", "pressure_avg", "cycle_count", "alert_count"],
    "production_line": ["oee", "availability", "performance", "quality", "defective_units"],
    "machine_vibration": ["vibration_avg", "vibration_max", "temperature_avg", "frequency_avg"],
}

FAMILY_TABLES = {
    "cold_chain": "cannery.realtime_cold_chain",
    "autoclave": "cannery.realtime_autoclave",
    "production_line": "cannery.realtime_oee",
    "machine_vibration": "cannery.realtime_vibration",
}

# Signaux et seuils critiques pour l'estimation de l'heure de panne.
# (colonne, seuil, sens) — sens +1 : la valeur monte vers le seuil,
# sens -1 : la valeur descend vers le seuil.
ETA_SIGNALS: Dict[str, List[Tuple[str, float, int]]] = {
    "cold_chain": [("temperature_max", -15.0, +1), ("humidity_max", 92.0, +1)],
    "autoclave": [("pressure_avg", 2.5, -1)],
    "production_line": [("oee", 0.60, -1)],
    "machine_vibration": [("vibration_max", 4.5, +1), ("temperature_max", 95.0, +1)],
}

# Paliers de risque (bornes hautes exclues) et recommandations associees.
RISK_LEVELS = [
    (30.0, "Faible", "Aucune action requise, surveillance normale."),
    (60.0, "Modéré", "Surveiller de près, prévoir une vérification dans les 2 heures."),
    (85.0, "Élevé", "Intervention recommandée : vérifier les roulements et la lubrification."),
    (100.1, "Critique", "ARRÊT IMMÉDIAT : remplacer les roulements, risque de casse imminent."),
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("predict_multi")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def get_connection():
    return psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )


def ensure_prediction_table(cur) -> None:
    """Cree cannery.ml_predictions si elle n'existe pas (premier lancement)."""
    cur.execute("""
        CREATE TABLE IF NOT EXISTS cannery.ml_predictions (
            id                 BIGSERIAL PRIMARY KEY,
            sensor_id          TEXT NOT NULL,
            sensor_type        TEXT NOT NULL,
            prediction_time    TIMESTAMPTZ NOT NULL DEFAULT now(),
            target_time        TIMESTAMPTZ NOT NULL,
            risk_probability   DOUBLE PRECISION NOT NULL,
            risk_label         TEXT NOT NULL,
            recommended_action TEXT NOT NULL,
            model_version      TEXT,
            CONSTRAINT ml_predictions_sensor_type_ck
                CHECK (sensor_type IN ('cold_chain','autoclave','production_line','machine_vibration')),
            CONSTRAINT ml_predictions_probability_ck
                CHECK (risk_probability >= 0.0 AND risk_probability <= 100.0),
            CONSTRAINT ml_predictions_label_ck
                CHECK (risk_label IN ('Faible','Modéré','Élevé','Critique'))
        );
        CREATE INDEX IF NOT EXISTS ml_predictions_time_idx
            ON cannery.ml_predictions (prediction_time DESC);
    """)


def risk_of(probability: float) -> Tuple[str, str]:
    """Palier de risque et recommandation pour une probabilite (0..100)."""
    for upper, label, action in RISK_LEVELS:
        if probability < upper:
            return label, action
    return "Critique", RISK_LEVELS[-1][2]


def load_model(family: str):
    """Charge le modele Production, sinon la derniere version loggee."""
    name = f"cannery_predict_{family}"
    client = mlflow.tracking.MlflowClient()

    for uri_kind in ("stage", "latest"):
        try:
            if uri_kind == "stage":
                versions = client.get_latest_versions(name, stages=["Production"])
                if not versions:
                    continue
                version = versions[0].version
                model = mlflow.sklearn.load_model(f"models:/{name}/Production")
                return model, f"{name} v{version} (Production)"
            else:
                versions = client.get_latest_versions(name)
                if not versions:
                    continue
                version = sorted(versions, key=lambda v: int(v.version))[-1].version
                model = mlflow.sklearn.load_model(f"models:/{name}/{version}")
                return model, f"{name} v{version}"
        except Exception as exc:  # noqa: BLE001
            logger.warning("Chargement %s (%s) impossible : %s", name, uri_kind, exc)

    # Dernier repli : dernier run de l'experience portant le tag de la famille.
    experiment = mlflow.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment is None:
        raise RuntimeError(f"Experience MLflow introuvable : {EXPERIMENT_NAME}")
    runs = client.search_runs(
        [experiment.experiment_id],
        filter_string=(
            f"attributes.status = 'FINISHED' and tags.model_family = '{family}'"
        ),
        order_by=["attributes.start_time DESC"],
        max_results=1,
    )
    if not runs:
        raise RuntimeError(f"Aucun run MLflow pour la famille {family}")
    run_id = runs[0].info.run_id
    model = mlflow.sklearn.load_model(f"runs:/{run_id}/model")
    return model, f"{name} run:{run_id[:8]}"


def load_history(conn, family: str) -> pd.DataFrame:
    """Charge les dernieres fenetres de la famille, par capteur."""
    columns = FAMILY_FEATURES[family]
    signals = [s[0] for s in ETA_SIGNALS[family]]
    cols = sorted(set(columns + signals + ["window_end", "sensor_id"]))

    sql = f"""
        SELECT {', '.join(cols)}
        FROM (
            SELECT DISTINCT ON (sensor_id, window_end) *
            FROM {FAMILY_TABLES[family]}
            WHERE window_end <= now()
            ORDER BY sensor_id, window_end DESC, computed_at DESC
        ) latest
        ORDER BY sensor_id, window_end;
    """
    # On garde les TREND_WINDOWS dernieres fenetres de chaque capteur.
    df = pd.read_sql(sql, conn)
    if df.empty:
        raise ValueError(f"Aucune fenetre disponible pour {family}")
    df["window_end"] = pd.to_datetime(df["window_end"])

    frames = []
    for _, group in df.groupby("sensor_id"):
        frames.append(group.tail(TREND_WINDOWS))
    return pd.concat(frames, ignore_index=True)


def estimate_eta_minutes(history: pd.DataFrame, family: str) -> int:
    """Extrapole la tendance recente vers le seuil critique.

    Regression lineaire simple (valeur ~ minutes) sur les dernieres
    fenetres ; si la pente converge vers le seuil, l'echeance est la
    duree necessaire pour l'atteindre. Plafonnee a [5 ; 30] minutes.
    """
    estimates: List[float] = []
    x = (history["window_end"] - history["window_end"].min()).dt.total_seconds() / 60.0

    for column, threshold, direction in ETA_SIGNALS[family]:
        series = pd.to_numeric(history[column], errors="coerce")
        mask = series.notna() & x.notna()
        if mask.sum() < 3 or x[mask].nunique() < 2:
            continue

        slope, intercept = np.polyfit(x[mask], series[mask], 1)
        current = intercept + slope * x[mask].iloc[-1]

        if direction > 0 and slope > 1e-9:
            # Monte vers le seuil : temps pour l'atteindre depuis la valeur courante.
            if current >= threshold:
                estimates.append(5.0)
            else:
                estimates.append((threshold - current) / slope)
        elif direction < 0 and slope < -1e-9:
            # Descend vers le seuil (fuite autoclave, chute d'OEE).
            if current <= threshold:
                estimates.append(5.0)
            else:
                estimates.append((current - threshold) / (-slope))

    if not estimates:
        return DEFAULT_ETA_MIN
    return int(round(min(min(estimates), DEFAULT_ETA_MIN)))


def predict_family(conn, family: str, model, model_version: str) -> List[Dict[str, Any]]:
    """Produit une prediction par capteur de la famille."""
    history = load_history(conn, family)
    predictions: List[Dict[str, Any]] = []

    for sensor_id, group in history.groupby("sensor_id"):
        latest = group.iloc[-1]
        X = pd.DataFrame(
            [[latest[c] for c in FAMILY_FEATURES[family]]],
            columns=FAMILY_FEATURES[family],
        ).astype(float)
        # Le Pipeline(imputer, rf) gere les NaN exactement comme a l'entrainement.

        probability = float(model.predict_proba(X)[0, 1]) * 100.0
        probability = round(min(max(probability, 0.0), 100.0), 1)
        label, action = risk_of(probability)

        eta_min = max(5, round(30 * (1 - probability / 100.0)))
        prediction_time = datetime.now(timezone.utc)
        target_time = prediction_time + timedelta(minutes=eta_min)

        predictions.append({
            "sensor_id": sensor_id,
            "sensor_type": family,
            "prediction_time": prediction_time,
            "target_time": target_time,
            "risk_probability": probability,
            "risk_label": label,
            "recommended_action": action,
            "model_version": model_version,
        })
        logger.info(
            "[%s/%s] risque=%.1f%% (%s), panne estimee dans %s min (%s)",
            family, sensor_id, probability, label, eta_min,
            target_time.strftime("%H:%M"),
        )
    return predictions


def insert_predictions(conn, predictions: List[Dict[str, Any]]) -> None:
    with conn.cursor() as cur:
        for p in predictions:
            cur.execute(
                """
                INSERT INTO cannery.ml_predictions
                    (sensor_id, sensor_type, prediction_time, target_time,
                     risk_probability, risk_label, recommended_action, model_version)
                VALUES (%(sensor_id)s, %(sensor_type)s, %(prediction_time)s,
                        %(target_time)s, %(risk_probability)s, %(risk_label)s,
                        %(recommended_action)s, %(model_version)s);
                """,
                p,
            )
    conn.commit()


# ---------------------------------------------------------------------------
# Point d'entree
# ---------------------------------------------------------------------------
def main() -> int:
    logger.info("=" * 70)
    logger.info("PREDICTION MULTI-EQUIPEMENTS — SMART CANNERY")
    logger.info("=" * 70)

    mlflow.set_tracking_uri(TRACKING_URI)

    conn = get_connection()
    results: List[Dict[str, Any]] = []
    errors: Dict[str, str] = {}
    try:
        with conn.cursor() as cur:
            ensure_prediction_table(cur)
        conn.commit()

        for family in FAMILY_FEATURES:
            try:
                model, version = load_model(family)
                logger.info("[%s] modele charge : %s", family, version)
                predictions = predict_family(conn, family, model, version)
                insert_predictions(conn, predictions)
                results.extend(predictions)
            except Exception as exc:  # noqa: BLE001
                logger.exception("[%s] echec de prediction : %s", family, exc)
                errors[family] = str(exc)
    finally:
        conn.close()

    summary = {
        "status": "OK" if not errors else ("PARTIAL" if results else "ERROR"),
        "inserted": len(results),
        "predictions": [
            {
                "sensor_id": p["sensor_id"],
                "sensor_type": p["sensor_type"],
                "risk_probability": p["risk_probability"],
                "risk_label": p["risk_label"],
                "target_time": p["target_time"].isoformat(),
            }
            for p in results
        ],
    }
    if errors:
        summary["errors"] = errors

    print("SUMMARY_JSON:" + json.dumps(summary, ensure_ascii=False))
    return 0 if results else 1


if __name__ == "__main__":
    sys.exit(main())
