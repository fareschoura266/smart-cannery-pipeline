"""
promote_model.py — Promotion des 4 modeles de maintenance predictive.

Pour chaque famille d'equipements (cold_chain, autoclave, production_line,
machine_vibration) :

  1. Recupere les runs FINISHED de l'experience portant le tag
     model_family=<famille> et la metrique f1_test
  2. Garde le meilleur (f1_test decroissant)
  3. Enregistre sa version dans le Model Registry si besoin
  4. La passe en stage Production et archive les versions Production
     precedentes
  5. Logge un resume par famille

Idempotent : peut etre relance sans casser l'etat.
"""

from __future__ import annotations

import json
import logging
import os
import sys
from typing import Any, Dict, List, Optional

import mlflow
from mlflow.tracking import MlflowClient

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://host.docker.internal:5001")
EXPERIMENT_NAME = "smartcannery_predictive_maintenance"
METRIC_KEY = "f1_test"
MIN_IMPROVEMENT = 0.001

FAMILIES = ["cold_chain", "autoclave", "production_line", "machine_vibration"]
MODEL_PREFIX = "cannery_predict_"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("promote_model")


def model_name(family: str) -> str:
    return f"{MODEL_PREFIX}{family}"


def best_run(client: MlflowClient, experiment_id: str, family: str):
    """Meilleur run FINISHED de la famille, selon f1_test."""
    runs = client.search_runs(
        [experiment_id],
        filter_string=(
            f"attributes.status = 'FINISHED' and tags.model_family = '{family}'"
        ),
        order_by=[f"metrics.{METRIC_KEY} DESC"],
        max_results=20,
    )
    valid = [r for r in runs if METRIC_KEY in r.data.metrics]
    return valid[0] if valid else None


def promote_family(client: MlflowClient, experiment_id: str, family: str) -> Dict[str, Any]:
    """Enregistre et promeut le meilleur modele d'une famille."""
    name = model_name(family)
    run = best_run(client, experiment_id, family)
    if run is None:
        return {"family": family, "status": "NO_RUN"}

    run_id = run.info.run_id
    metric = float(run.data.metrics[METRIC_KEY])

    # Version actuellement en Production (s'il y en a une).
    prod_versions = client.get_latest_versions(name, stages=["Production"])
    current: Optional[Any] = prod_versions[0] if prod_versions else None

    if current is not None and current.run_id == run_id:
        return {
            "family": family,
            "status": "NO_CHANGE",
            "version": current.version,
            "f1_test": metric,
        }

    current_f1 = None
    if current is not None:
        try:
            current_f1 = client.get_run(current.run_id).data.metrics.get(METRIC_KEY)
        except Exception:  # noqa: BLE001
            current_f1 = None

    if current_f1 is not None and metric <= current_f1 + MIN_IMPROVEMENT:
        return {
            "family": family,
            "status": "NO_PROMOTION",
            "version": current.version,
            "f1_test": metric,
            "production_f1": current_f1,
        }

    # Enregistrement s'il s'agit d'un run inconnu du Registry.
    registered_version = None
    for version in client.search_model_versions(f"name='{name}'"):
        if version.run_id == run_id:
            registered_version = version.version
            break
    if registered_version is None:
        registered = mlflow.register_model(f"runs:/{run_id}/model", name)
        registered_version = registered.version

    client.transition_model_version_stage(
        name=name, version=registered_version, stage="Production",
        archive_existing_versions=True,
    )
    logger.info(
        "[%s] %s v%s promu en Production (f1_test=%.4f)",
        family, name, registered_version, metric,
    )
    return {
        "family": family,
        "status": "PROMOTED",
        "version": registered_version,
        "run_id": run_id,
        "f1_test": metric,
        "previous_f1": current_f1,
    }


def main() -> int:
    logger.info("=" * 70)
    logger.info("PROMOTION DES MODELES MULTI-EQUIPEMENTS")
    logger.info("=" * 70)

    mlflow.set_tracking_uri(TRACKING_URI)
    client = MlflowClient(tracking_uri=TRACKING_URI)

    experiment = client.get_experiment_by_name(EXPERIMENT_NAME)
    if experiment is None:
        logger.error("Experience introuvable : %s", EXPERIMENT_NAME)
        print("SUMMARY_JSON:" + json.dumps({"status": "ERROR"}))
        return 1

    results: List[Dict[str, Any]] = []
    for family in FAMILIES:
        try:
            results.append(promote_family(client, experiment.experiment_id, family))
        except Exception as exc:  # noqa: BLE001
            logger.exception("[%s] echec : %s", family, exc)
            results.append({"family": family, "status": "ERROR", "error": str(exc)})

    statuses = {r["status"] for r in results}
    overall = "OK" if statuses <= {"PROMOTED", "NO_CHANGE", "NO_PROMOTION"} else "PARTIAL"

    summary = {"status": overall, "models": results}
    print("SUMMARY_JSON:" + json.dumps(summary, ensure_ascii=False))
    return 0 if overall != "PARTIAL" else 1


if __name__ == "__main__":
    sys.exit(main())
