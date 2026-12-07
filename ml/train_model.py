"""
train_model.py — Entrainement multi-equipements de la maintenance predictive.

Un classifieur RandomForest par famille d'equipement (4 modeles) :
    - cold_chain       : chambre froide
    - autoclave        : autoclave de sterilisation
    - production_line  : ligne de production (OEE)
    - machine_vibration: moteur de la ligne 1

Cible : `panne_imminente` (0/1) — une panne est imminente si une alerte
CRITICAL apparait dans les 30 minutes suivant la fenetre agregee
(ou si l'OEE passe sous 0.60 pour la ligne de production, seule famille
sans historique d'alertes : le pipeline ne produit jamais d'alerte
production_line).

Derivation de la cible avec notion de DEBUT d'episode : une fenetre est
positive si une alerte CRITICAL survient dans les 30 minutes suivantes
SANS qu'il y en ait eu dans les 10 minutes precedentes. Sans cette
condition, la chambre froide ressort a 96,6 % de positifs (les alertes
tirent toutes les 2 s quand l'humidite depasse 92 %HR) et le modele
n'apprend qu'une constante. Avec la condition, la cible reste l'evenement
"la panne arrive" et non "la panne est deja la".

Par famille :
  1. Charge les fenetres de cannery.realtime_* (< 30 min de recul pour
     que l'horizon de 30 min soit integralement observe)
  2. Construit la cible
  3. Entraine un Pipeline(SimpleImputer, RandomForestClassifier)
  4. Logge dans MLflow : accuracy, precision, recall, F1, matrice de
     confusion, importances des variables, modele
  5. Enregistre le modele dans le Model Registry sous
     cannery_predict_<famille>

Idempotent : chaque execution cree un nouveau run MLflow par famille.
La derniere ligne de la sortie est un SUMMARY_JSON parse par Airflow.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from typing import Any, Dict, List

import mlflow
import mlflow.sklearn
import numpy as np
import pandas as pd
import psycopg2
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import (
    accuracy_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
)
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline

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

RANDOM_STATE = 42
TEST_SIZE = 0.2
HORIZON_MIN = 30      # horizon de prediction (minutes)
ONSET_MIN = 10        # fenetre "pas deja en panne" (minutes)

# Definition d'une famille = table source + features + regle de cible.
# `value_rule` remplace la cible alertes quand la famille n'en produit pas.
FAMILIES: Dict[str, Dict[str, Any]] = {
    "cold_chain": {
        "table": "cannery.realtime_cold_chain",
        "features": ["temperature_avg", "humidity_avg", "excursion_seconds", "alert_count"],
        "value_rule": None,
    },
    "autoclave": {
        "table": "cannery.realtime_autoclave",
        "features": ["temperature_avg", "pressure_avg", "cycle_count", "alert_count"],
        "value_rule": None,
    },
    "production_line": {
        "table": "cannery.realtime_oee",
        "features": ["oee", "availability", "performance", "quality", "defective_units"],
        # Aucune alerte CRITICAL n'est produite pour cette famille :
        # le seuil critique metier est un OEE sous 60 %.
        "value_rule": "oee < 0.60",
    },
    "machine_vibration": {
        "table": "cannery.realtime_vibration",
        "features": ["vibration_avg", "vibration_max", "temperature_avg", "frequency_avg"],
        "value_rule": None,
    },
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("train_model")


# ---------------------------------------------------------------------------
# Base de donnees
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


def load_family_frame(conn, family: str) -> pd.DataFrame:
    """Charge les fenetres agregees d'une famille + la cible `panne_imminente`."""
    config = FAMILIES[family]
    features = config["features"]
    cols = ", ".join(["window_start", "window_end", "sensor_id"] + features)

    # 30 minutes de recul : l'horizon de prediction doit etre entierement
    # observe pour que la cible soit connue (pas de fuite du futur).
    query = f"""
        SELECT {cols}
        FROM {config['table']}
        WHERE window_end <= now() - interval '{HORIZON_MIN} minutes'
        ORDER BY sensor_id, window_end;
    """
    df = pd.read_sql(query, conn)
    if df.empty:
        raise ValueError(f"Aucune donnee exploitable pour {family}")

    df["window_end"] = pd.to_datetime(df["window_end"])
    df["window_start"] = pd.to_datetime(df["window_start"])

    if config["value_rule"]:
        # Cible sur seuil critique metier (famille sans alertes).
        df["panne_imminente"] = df.eval(config["value_rule"]).astype(int)
        logger.info(
            "[%s] Cible sur seuil critique '%s' : %s positives / %s",
            family, config["value_rule"], int(df["panne_imminente"].sum()), len(df),
        )
        return df

    # Cible "alerte CRITICAL dans les 30 min" avec condition de debut d'episode.
    for sensor_id, group in df.groupby("sensor_id"):
        crit_sql = """
            SELECT event_time
            FROM cannery.alerts_log
            WHERE sensor_id = %s AND severity = 'CRITICAL'
              AND event_time >= %s
            ORDER BY event_time;
        """
        start = group["window_end"].min() - pd.Timedelta(minutes=ONSET_MIN)
        crit = pd.read_sql(
            crit_sql, conn, params=(sensor_id, start),
        )
        # Epoques en nanosecondes : comparaison exacte meme en timestamptz.
        events = (
            pd.to_datetime(crit["event_time"])
            .sort_values()
            .astype("int64")
            .to_numpy()
        )

        labels = []
        for end in group["window_end"]:
            now_ns = end.value
            horizon_ns = (end + pd.Timedelta(minutes=HORIZON_MIN)).value
            onset_ns = (end - pd.Timedelta(minutes=ONSET_MIN)).value
            # Alerte dans (now, now+30min] ...
            future = np.searchsorted(events, horizon_ns, side="right") > \
                np.searchsorted(events, now_ns, side="right")
            # ... et aucune alerte dans [now-10min, now] (debut d'episode).
            ongoing = np.searchsorted(events, now_ns, side="right") > \
                np.searchsorted(events, onset_ns, side="left")
            labels.append(int(future and not ongoing))

        df.loc[group.index, "panne_imminente"] = labels

    df["panne_imminente"] = df["panne_imminente"].astype(int)
    logger.info(
        "[%s] Cible alertes CRITICAL (debut d'episode, horizon %s min) : "
        "%s positives / %s",
        family, HORIZON_MIN, int(df["panne_imminente"].sum()), len(df),
    )
    return df


# ---------------------------------------------------------------------------
# Entrainement d'une famille
# ---------------------------------------------------------------------------
def train_family(conn, family: str) -> Dict[str, Any]:
    """Entraine, evalue et logge le modele d'une famille. Retourne le resume."""
    config = FAMILIES[family]
    features = config["features"]

    df = load_family_frame(conn, family)

    # Une seule ligne par fenetre et par capteur ; X garde l'ordre des colonnes.
    X = df[features].astype(float)
    y = df["panne_imminente"]

    if y.nunique() < 2:
        raise ValueError(
            f"[{family}] une seule classe presente ({y.unique().tolist()}) : "
            "entrainement impossible."
        )
    if y.sum() < 20:
        raise ValueError(f"[{family}] seulement {int(y.sum())} positifs : trop peu")

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=TEST_SIZE, random_state=RANDOM_STATE, stratify=y,
    )

    pipeline = Pipeline([
        # Les fenetres peuvent contenir des trous (job en retard) : imputation
        # par la mediane, apprise sur le train uniquement.
        ("imputer", SimpleImputer(strategy="median")),
        ("rf", RandomForestClassifier(
            n_estimators=200,
            max_depth=8,
            min_samples_split=4,
            class_weight="balanced",  # panne rare : on ne veut pas rater les positifs
            random_state=RANDOM_STATE,
            n_jobs=-1,
        )),
    ])

    run_name = f"rf_classifier_{family}"
    with mlflow.start_run(run_name=run_name) as run:
        run_id = run.info.run_id
        mlflow.set_tag("model_family", family)
        mlflow.set_tag("model_type", "RandomForestClassifier")
        mlflow.set_tag("target", "panne_imminente")
        mlflow.set_tag("target_rule", config["value_rule"] or
                       f"alerte CRITICAL dans {HORIZON_MIN} min (debut d'episode)")

        params = {
            "n_estimators": 200,
            "max_depth": 8,
            "min_samples_split": 4,
            "class_weight": "balanced",
            "horizon_min": HORIZON_MIN,
            "train_rows": len(X_train),
            "test_rows": len(X_test),
        }
        mlflow.log_params(params)

        pipeline.fit(X_train, y_train)
        y_pred = pipeline.predict(X_test)

        metrics = {
            "accuracy_test": accuracy_score(y_test, y_pred),
            "precision_test": precision_score(y_test, y_pred, zero_division=0),
            "recall_test": recall_score(y_test, y_pred, zero_division=0),
            "f1_test": f1_score(y_test, y_pred, zero_division=0),
        }
        mlflow.log_metrics(metrics)
        logger.info(
            "[%s] accuracy=%.3f precision=%.3f recall=%.3f f1=%.3f",
            family, metrics["accuracy_test"], metrics["precision_test"],
            metrics["recall_test"], metrics["f1_test"],
        )

        # Matrice de confusion + importances : artefacts JSON auditales.
        cm = confusion_matrix(y_test, y_pred, labels=[0, 1])
        mlflow.log_dict(
            {"labels": ["non_panne", "panne"], "matrix": cm.tolist()},
            f"confusion_matrix_{family}.json",
        )
        importances = dict(zip(
            features, pipeline.named_steps["rf"].feature_importances_.round(4).tolist(),
        ))
        mlflow.log_dict(importances, f"feature_importance_{family}.json")
        logger.info("[%s] importances : %s", family, importances)

        model_name = f"cannery_predict_{family}"
        mlflow.sklearn.log_model(pipeline, artifact_path="model")
        registered = mlflow.register_model(f"runs:/{run_id}/model", model_name)

    return {
        "family": family,
        "run_id": run_id,
        "run_name": run_name,
        "model_name": model_name,
        "model_version": registered.version,
        "rows": len(df),
        "positives": int(y.sum()),
        **{k: round(float(v), 4) for k, v in metrics.items()},
    }


# ---------------------------------------------------------------------------
# Point d'entree
# ---------------------------------------------------------------------------
def main() -> int:
    logger.info("=" * 70)
    logger.info("ENTRAINEMENT MULTI-EQUIPEMENTS — SMART CANNERY")
    logger.info("=" * 70)
    logger.info("Tracking URI : %s", TRACKING_URI)
    logger.info("Experience   : %s", EXPERIMENT_NAME)
    logger.info("Familles     : %s", list(FAMILIES))

    mlflow.set_tracking_uri(TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)

    results: List[Dict[str, Any]] = []
    errors: Dict[str, str] = {}

    conn = get_connection()
    try:
        with conn.cursor() as cur:
            ensure_prediction_table(cur)
        conn.commit()

        for family in FAMILIES:
            logger.info("-" * 70)
            logger.info("Famille : %s", family)
            logger.info("-" * 70)
            try:
                results.append(train_family(conn, family))
            except Exception as exc:  # noqa: BLE001
                logger.exception("[%s] echec : %s", family, exc)
                errors[family] = str(exc)
    finally:
        conn.close()

    summary: Dict[str, Any] = {
        "status": "OK" if not errors else ("PARTIAL" if results else "ERROR"),
        "models": results,
    }
    if errors:
        summary["errors"] = errors

    # Derniere ligne du script : contrat d'interface avec le DAG Airflow.
    print("SUMMARY_JSON:" + json.dumps(summary, ensure_ascii=False))
    return 0 if not errors else 1


if __name__ == "__main__":
    sys.exit(main())
