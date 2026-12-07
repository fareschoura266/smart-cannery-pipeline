"""Backend du dashboard Cannery SmartPulse.

Expose les indicateurs reels du pipeline (PostgreSQL temps reel + API MLflow)
et sert la page statique `static/dashboard.html`.

Lancement :
    pip install -r requirements.txt
    python app.py
Puis ouvrir http://localhost:5050
"""

from __future__ import annotations

import os
import time
import uuid
from contextlib import closing
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import RealDictCursor
import requests
from flask import Flask, jsonify, request, send_from_directory, make_response, redirect, url_for, session

# Reportlab pour la generation de rapports PDF (demos / soutenances).
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, Image as RLImage,
)

# --------------------------------------------------------------------------- #
# Configuration (surchargeable par variables d'environnement)
# --------------------------------------------------------------------------- #

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "cannery"),
    "user": os.getenv("DB_USER", "cannery"),
    "password": os.getenv("DB_PASSWORD", "cannery"),
}

MLFLOW_URL = os.getenv("MLFLOW_URL", "http://localhost:5001").rstrip("/")
MLFLOW_EXPERIMENT = os.getenv(
    "MLFLOW_EXPERIMENT", "smartcannery_predictive_maintenance"
)

# Seuil metier de vibration (mm/s) utilise par le KPI et la jauge de risque.
VIBRATION_THRESHOLD = 2.0
# Seuil metier d'avertissement de la chaine du froid (°C).
# Aligne sur les alertes produites par le pipeline ("-18.00 °C").
TEMPERATURE_THRESHOLD = -18.0

# Periodes autorisees pour les graphiques (whitelist => pas d'injection SQL).
RANGE_INTERVALS = {"1h": "1 hour", "6h": "6 hours", "24h": "24 hours"}
ALERT_PERIODS = {
    "today": "date_trunc('day', now())",
    "week": "now() - interval '7 days'",
}

# Les 4 equipements suivis par le statut temps reel (sensor_type -> libelle).
EQUIPMENT_LABELS = {
    "cold_chain": "Chambre Froide",
    "autoclave": "Autoclave",
    "production_line": "Ligne de Production",
    "machine_vibration": "Vibration",
}

# Capteur de reference par famille (utilise par la simulation de panne).
EQUIPMENT_SENSOR_ID = {
    "cold_chain": "CC-CHAMBER-01",
    "autoclave": "AC-AUTOCLAVE-01",
    "production_line": "PL-LINE-01",
    "machine_vibration": "VIB-MOTEUR-LIGNE1",
}

app = Flask(__name__, static_folder="static", static_url_path="/static")

# --------------------------------------------------------------------------- #
# Authentification
# --------------------------------------------------------------------------- #
app.secret_key = "cannery_smartpulse_2026"
app.permanent_session_lifetime = timedelta(hours=8)

# Comptes utilisateurs autorisés (email -> {password, role, name}).
# Rôles : "admin" (accès complet) / "technicien" (lecture seule, actions cachées).
USERS = {
    "admin@cannery.com": {"password": "admin123", "role": "admin", "name": "Admin"},
    "technicien@cannery.com": {"password": "tech123", "role": "technicien", "name": "Technicien"},
    "fares.choura@email.com": {"password": "12345678", "role": "admin", "name": "fares choura"},
}

# Chemins exemptés de l'obligation d'authentification.
AUTH_EXEMPT_PREFIXES = ("/static/", "/favicon.ico")
AUTH_EXEMPT_PATHS = {"/login", "/api/login", "/api/logout", "/api/me"}


@app.after_request
def add_no_cache_headers(response):
    """Force le navigateur a ne jamais mettre en cache les reponses API."""
    if request.path.startswith("/api/"):
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    return response


@app.before_request
def require_login():
    """Redirige vers /login toute requete hors liste blanche si l'utilisateur n'est pas en session."""
    path = request.path
    if path == "/favicon.ico" or path.startswith("/static/") or path in AUTH_EXEMPT_PATHS:
        return None
    if session.get("user"):
        return None
    if path.startswith("/api/"):
        return jsonify({"error": "non authentifie"}), 401
    return redirect(url_for("login"))
# --------------------------------------------------------------------------- #
# Cache en mémoire (TTL) pour eviter de surcharger PostgreSQL lors d'un
# rafraichissement a 1 seconde.
# Structure : { endpoint_key: {"data": <dict>, "ts": <float_timestamp>} }
# TTL par defaut : 1 seconde (rafraichissement visuel temps reel).
# --------------------------------------------------------------------------- #
_CACHE: dict = {}
CACHE_TTL_SECONDS = 1


def _cache_get(key: str):
    """Retourne la valeur cachee si elle est encore valide, sinon None."""
    entry = _CACHE.get(key)
    if entry is None:
        return None
    if time.time() - entry["ts"] > CACHE_TTL_SECONDS:
        return None
    return entry["data"]


def _cache_set(key: str, data):
    """Stocke une valeur dans le cache avec l'horodatage courant."""
    _CACHE[key] = {"data": data, "ts": time.time()}


def cached(ttl: int = CACHE_TTL_SECONDS):
    """Decorateur de cache memoire avec TTL pour les endpoints API.

    La cle de cache est construite a partir du nom de la fonction et de la
    query string de la requete (pour distinguer /api/temps_reel?range=1h de
    /api/temps_reel?range=6h par exemple).
    """

    def decorator(func):
        from functools import wraps

        @wraps(func)
        def wrapper(*args, **kwargs):
            query = request.query_string.decode("utf-8")
            key = f"{func.__name__}?{query}"
            cached_data = _cache_get(key)
            if cached_data is not None:
                return _json_no_cache(cached_data)
            result = func(*args, **kwargs)
            # result est une reponse Flask (make_response) ; extraire le JSON.
            try:
                data = result.get_json()
            except Exception:
                data = None
            if data is not None:
                _cache_set(key, data)
            return result

        return wrapper

    return decorator


def _json_no_cache(payload, status_code=200):
    """Construit une reponse JSON avec Cache-Control: no-cache (evite le cache navigateur)."""
    resp = make_response(jsonify(payload), status_code)
    resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
    resp.headers["Pragma"] = "no-cache"
    resp.headers["Expires"] = "0"
    return resp


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #

def get_connection():
    """Nouvelle connexion PostgreSQL (fermee par l'appelant)."""
    return psycopg2.connect(**DB_CONFIG)


def scalar(cur, sql: str, params=None):
    """Execute une requete et renvoie la premiere colonne de la premiere ligne."""
    cur.execute(sql, params)
    row = cur.fetchone()
    if row is None:
        return None
    return list(row.values())[0] if isinstance(row, dict) else row[0]


def iso(value):
    """Serialise un datetime (ou renvoie None) pour JSON."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.isoformat()
    return value


def risk_from_vibration(vibration_max: float | None) -> tuple[float | None, str]:
    """Risque de panne (%) selon une echelle metier par paliers ISO 10816.

    Paliers : < 0.5 mm/s -> 5 %, 0.5-1.5 -> 30 %, 1.5-2.0 -> 60 %, > 2.0 -> 95 %.
    """
    if vibration_max is None:
        return None, "Indisponible"
    if vibration_max < 0.5:
        return 5.0, "Faible"
    if vibration_max < 1.5:
        return 30.0, "Modéré"
    if vibration_max <= 2.0:
        return 60.0, "Élevé"
    return 95.0, "Critique"


# --------------------------------------------------------------------------- #
# Endpoints API
# --------------------------------------------------------------------------- #

@app.get("/api/kpi")
@cached(ttl=CACHE_TTL_SECONDS)
def api_kpi():
    """4 KPI : TRS, alertes critiques 24 h, boites produites, vibration."""
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            # TRS : derniere fenetre OEE (valeur 0..1)
            cur.execute(
                "SELECT oee FROM cannery.realtime_oee "
                "ORDER BY window_end DESC LIMIT 2"
            )
            oee_rows = [float(r["oee"]) for r in cur.fetchall() if r["oee"] is not None]
            trs = oee_rows[0] if oee_rows else None
            prev = oee_rows[1] if len(oee_rows) > 1 else None
            trs_delta_pts = (
                round((trs - prev) * 100, 1) if trs is not None and prev is not None else None
            )

            # Temperature chambre froide (derniere fenetre)
            temperature = scalar(
                cur,
                "SELECT temperature_avg FROM cannery.realtime_cold_chain "
                "ORDER BY window_end DESC LIMIT 1",
            )

            # Alertes critiques sur 24 h (requete de l'audit)
            alertes = scalar(
                cur,
                "SELECT COUNT(*) FROM cannery.alerts_log "
                "WHERE severity='CRITICAL' AND event_time > NOW() - INTERVAL '24 hours'",
            )

            # Boites produites aujourd'hui
            boites = scalar(
                cur,
                "SELECT COALESCE(SUM(units_produced), 0) FROM cannery.realtime_oee "
                "WHERE window_end >= date_trunc('day', now())",
            )

            # Vibration max sur les dernieres fenetres de chaque capteur
            vibration = scalar(
                cur,
                "SELECT MAX(vibration_max) FROM ("
                "  SELECT DISTINCT ON (sensor_id) sensor_id, vibration_max "
                "  FROM cannery.realtime_vibration "
                "  ORDER BY sensor_id, window_end DESC"
                ") t",
            )

            # Contexte equipements (bandeaux de l'usine 3D)
            cadence = scalar(
                cur,
                "SELECT COALESCE(SUM(units_produced), 0) FROM cannery.realtime_oee "
                "WHERE window_end > now() - interval '1 hour'",
            )
            pression = scalar(
                cur,
                "SELECT pressure_avg FROM cannery.realtime_autoclave "
                "ORDER BY window_end DESC LIMIT 1",
            )
            temp_autoclave = scalar(
                cur,
                "SELECT temperature_avg FROM cannery.realtime_autoclave "
                "ORDER BY window_end DESC LIMIT 1",
            )

            # Volume total de messages traites (somme des echantillons agreges)
            messages = scalar(
                cur,
                "SELECT "
                " (SELECT COALESCE(SUM(sample_count), 0) FROM cannery.realtime_cold_chain)"
                "+ (SELECT COALESCE(SUM(sample_count), 0) FROM cannery.realtime_autoclave)"
                "+ (SELECT COALESCE(SUM(sample_count), 0) FROM cannery.realtime_oee)"
                "+ (SELECT COALESCE(SUM(sample_count), 0) FROM cannery.realtime_vibration)",
            )

            # Derniere agrégation toutes tables confondues
            derniere = scalar(
                cur,
                "SELECT GREATEST("
                " (SELECT MAX(computed_at) FROM cannery.realtime_cold_chain),"
                " (SELECT MAX(computed_at) FROM cannery.realtime_autoclave),"
                " (SELECT MAX(computed_at) FROM cannery.realtime_oee),"
                " (SELECT MAX(computed_at) FROM cannery.realtime_vibration)"
                ")",
            )

        return jsonify({
            "trs": trs,
            "trs_percent": round(trs * 100, 1) if trs is not None else None,
            "trs_delta_pts": trs_delta_pts,
            "temperature_actuelle": temperature,
            "alertes_critiques_24h": alertes,
            "boites_produites": boites,
            "vibration_max": vibration,
            "cadence_horaire": cadence,
            "pression_autoclave": pression,
            "temperature_autoclave": temp_autoclave,
            "messages_total": messages,
            "derniere_agregation": iso(derniere),
            "seuil_temperature": TEMPERATURE_THRESHOLD,
            "seuil_vibration": VIBRATION_THRESHOLD,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "latence_pipeline": round((datetime.now(timezone.utc) - derniere).total_seconds(), 0) if derniere else None,
        })
    except Exception as exc:  # pragma: no cover - depend de l'environnement
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/temps_reel")
@cached(ttl=CACHE_TTL_SECONDS)
def api_temps_reel():
    """Serie temperature chambre froide pour le graphique (1h / 6h / 24h)."""
    period = request.args.get("range", "1h")
    interval = RANGE_INTERVALS.get(period, RANGE_INTERVALS["1h"])
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT window_end, temperature_avg "
                "FROM cannery.realtime_cold_chain "
                f"WHERE window_end > now() - INTERVAL '{interval}' "
                "ORDER BY window_end"
            )
            rows = [
                {"t": r["window_end"], "v": float(r["temperature_avg"])}
                for r in cur.fetchall()
                if r["temperature_avg"] is not None
            ]

        # Sous-echantillonnage si la serie est longue (24 h), en gardant la derniere mesure.
        if len(rows) > 240:
            step = (len(rows) + 239) // 240
            sampled = rows[::step]
            if sampled[-1] is not rows[-1]:
                sampled.append(rows[-1])
            rows = sampled

        return jsonify({
            "range": period,
            "labels": [iso(r["t"]) for r in rows],
            "values": [r["v"] for r in rows],
            "latest": rows[-1]["v"] if rows else None,
            "threshold": TEMPERATURE_THRESHOLD,
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/alertes")
@cached(ttl=CACHE_TTL_SECONDS)
def api_alertes():
    """Dernières alertes avec pagination (limit/offset) pour le flux d'activité."""
    try:
        # Récupération et validation des paramètres de pagination.
        limit_raw = request.args.get("limit", "10")
        offset_raw = request.args.get("offset", "0")
        try:
            limit = int(limit_raw)
        except (TypeError, ValueError):
            limit = 10
        try:
            offset = int(offset_raw)
        except (TypeError, ValueError):
            offset = 0

        # Validation/contrainte des paramètres.
        if limit < 1:
            limit = 10
        if limit > 100:
            limit = 100
        if offset < 0:
            offset = 0

        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Nombre total d'alertes (pour le calcul de has_more).
            cur.execute("SELECT COUNT(*) AS total FROM cannery.alerts_log")
            total = int(cur.fetchone()["total"])

            # Liste paginée des alertes.
            cur.execute(
                "SELECT event_time, severity, rule_code, description "
                "FROM cannery.alerts_log ORDER BY event_time DESC "
                "LIMIT %s OFFSET %s",
                (limit, offset),
            )
            rows = [
                {
                    "event_time": iso(r["event_time"]),
                    "severity": r["severity"],
                    "rule_code": r["rule_code"],
                    "description": r["description"],
                }
                for r in cur.fetchall()
            ]

        has_more = (offset + limit) < total
        return jsonify({
            "alertes": rows,
            "total": total,
            "limit": limit,
            "offset": offset,
            "has_more": has_more,
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/repartition_alertes")
@cached(ttl=CACHE_TTL_SECONDS)
def api_repartition_alertes():
    """Repartition des alertes CRITICAL / WARNING (INFO exclu : jamais genere)."""
    period = request.args.get("period", "today")
    since = ALERT_PERIODS.get(period, ALERT_PERIODS["today"])
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT severity, COUNT(*) AS n FROM cannery.alerts_log "
                f"WHERE event_time >= {since} GROUP BY severity"
            )
            counts = {"CRITICAL": 0, "WARNING": 0}
            for r in cur.fetchall():
                if r["severity"] in counts:
                    counts[r["severity"]] = int(r["n"])
        total = counts["CRITICAL"] + counts["WARNING"]
        return jsonify({"period": period, **counts, "total": total})
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/vibrations")
@cached(ttl=CACHE_TTL_SECONDS)
def api_vibrations():
    """Historique des 10 dernieres fenetres du capteur de vibration actif.

    Le simulateur ne publie qu'un seul capteur (VIB-MOTEUR-LIGNE1) : plutot qu'un
    Top 5 vide, on renvoie la tendance recente de ce capteur (ordre
    chronologique) pour alimenter une courbe.
    """
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Capteur actif = celui de la derniere fenetre agregee.
            cur.execute(
                "SELECT sensor_id, location FROM cannery.realtime_vibration "
                "ORDER BY window_end DESC LIMIT 1"
            )
            active = cur.fetchone()
            if active is None:
                return jsonify({
                    "sensor_id": None,
                    "location": None,
                    "seuil": VIBRATION_THRESHOLD,
                    "history": [],
                })

            cur.execute(
                "SELECT window_end, vibration_max FROM cannery.realtime_vibration "
                "WHERE sensor_id = %s AND vibration_max IS NOT NULL "
                "ORDER BY window_end DESC LIMIT 10",
                (active["sensor_id"],),
            )
            history = [
                {
                    "window_end": iso(r["window_end"]),
                    "vibration_max": float(r["vibration_max"]),
                }
                for r in cur.fetchall()
            ]
            history.reverse()  # du plus ancien au plus recent

        return jsonify({
            "sensor_id": active["sensor_id"],
            "location": active["location"],
            "seuil": VIBRATION_THRESHOLD,
            "history": history,
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/mlflow")
@cached(ttl=CACHE_TTL_SECONDS)
def api_mlflow():
    """Metriques du dernier run MLflow + risque de panne et capteur concerne."""
    vibration = None
    sensor_id = None
    location = None
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Derniere mesure de vibration, avec le capteur qui l'a produite.
            cur.execute(
                "SELECT sensor_id, location, vibration_max "
                "FROM cannery.realtime_vibration "
                "WHERE vibration_max IS NOT NULL "
                "ORDER BY window_end DESC LIMIT 1"
            )
            row = cur.fetchone()
            if row is not None:
                vibration = float(row["vibration_max"])
                sensor_id = row["sensor_id"]
                location = row["location"]
    except Exception:
        vibration = None

    risk_percent, risk_label = risk_from_vibration(vibration)

    payload = {
        "available": False,
        "tracking_uri": MLFLOW_URL,
        "experiment": MLFLOW_EXPERIMENT,
        "run_name": None,
        "run_id": None,
        "r2": None,
        "mae": None,
        "rmse": None,
        "risk_percent": risk_percent,
        "risk_label": risk_label,
        "sensor_id": sensor_id,
        "location": location,
    }

    try:
        exp = requests.get(
            f"{MLFLOW_URL}/api/2.0/mlflow/experiments/get-by-name",
            params={"experiment_name": MLFLOW_EXPERIMENT},
            timeout=4,
        )
        exp.raise_for_status()
        experiment_id = exp.json()["experiment"]["experiment_id"]

        runs = requests.post(
            f"{MLFLOW_URL}/api/2.0/mlflow/runs/search",
            json={
                "experiment_ids": [experiment_id],
                "order_by": ["attributes.start_time DESC"],
                "max_results": 1,
            },
            timeout=6,
        )
        runs.raise_for_status()
        run = runs.json()["runs"][0]
        metrics = {m["key"]: m["value"] for m in run["data"].get("metrics", [])}

        def pick(*keys):
            for key in keys:
                if key in metrics:
                    return metrics[key]
            return None

        tags = run["data"].get("tags") or []
        tags_map = {t.get("key"): t.get("value") for t in tags} if isinstance(tags, list) else tags

        payload.update({
            "available": True,
            "run_name": run["info"].get("run_name"),
            "run_id": run["info"].get("run_id"),
            # Classifieurs multi-equipements (train_model.py) : accuracy + F1.
            "accuracy": pick("accuracy_test"),
            "f1": pick("f1_test"),
            "model_family": tags_map.get("model_family"),
            # Anciennes metriques de regression (compatibilite).
            "r2": pick("r2_test", "r2_train"),
            "mae": pick("mae_test", "mae_train"),
            "rmse": pick("rmse_test", "rmse_train"),
        })
        return jsonify(payload)
    except Exception as exc:
        payload["error"] = f"MLflow indisponible : {exc}"
        return jsonify(payload), 200  # 200 : la jauge reste exploitable via la vibration


@app.get("/api/predictions")
@cached(ttl=CACHE_TTL_SECONDS)
def api_predictions():
    """Predictions de panne des 4 familles d'equipements (30 min d'horizon).

    Lit cannery.ml_predictions (alimentee par ml/predict_multi.py via
    Airflow). Si aucune prediction recente n'existe (premier lancement ou
    DAG en attente), calcule des predictions a la volee a partir des
    dernieres fenetres temps reel et des alertes de la derniere heure.
    """
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT sensor_id, sensor_type, target_time, risk_probability, "
                "risk_label, recommended_action, model_version, prediction_time "
                "FROM cannery.ml_predictions "
                "WHERE prediction_time > NOW() - INTERVAL '5 minutes' "
                "ORDER BY risk_probability DESC"
            )
            rows = cur.fetchall()

            if rows:
                predictions = [{
                    "sensor_id": r["sensor_id"],
                    "sensor_type": r["sensor_type"],
                    "nom": EQUIPMENT_LABELS.get(r["sensor_type"], r["sensor_type"]),
                    "prediction_time": iso(r["prediction_time"]),
                    "target_time": iso(r["target_time"]),
                    "risk_probability": float(r["risk_probability"]),
                    "risk_label": r["risk_label"],
                    "recommended_action": r["recommended_action"],
                    "model_version": r["model_version"],
                    "source": "model",
                } for r in rows]
                return jsonify({
                    "predictions": predictions,
                    "source": "model",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                })

            predictions = _fallback_predictions(cur)
        return jsonify({
            "predictions": predictions,
            "source": "fallback",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


# Seuils critiques utilises par les predictions de repli, alignes sur les
# regles du pipeline (streaming/alerts.py).
FALLBACK_SIGNALS = {
    "cold_chain": [
        ("temperature_avg", -15.0, 1),   # rupture chaine du froid
        ("humidity_avg", 92.0, 1),       # condensation critique
    ],
    "autoclave": [
        ("pressure_avg", 2.5, -1),       # fuite en palier (pression basse)
    ],
    "production_line": [
        ("oee", 0.60, -1),               # OEE critique
    ],
    "machine_vibration": [
        ("vibration_max", 4.5, 1),       # zone D ISO 10816-3
        ("temperature_avg", 95.0, 1),    # roulement surchauffe
    ],
}


def _fallback_predictions(cur) -> list[dict]:
    """Predictions heuristiques quand cannery.ml_predictions est vide.

    Probabilite = 100 * (ecart de la mesure vers son seuil critique +
    pression des alertes recentes). Plafonnee entre 2 % et 95 % : le
    repli ne remplace pas le modele, il evite un ecran vide.
    """
    latest_queries = {
        "cold_chain": "SELECT sensor_id, temperature_avg, humidity_avg FROM cannery.realtime_cold_chain ORDER BY window_end DESC LIMIT 1",
        "autoclave": "SELECT sensor_id, temperature_avg, pressure_avg FROM cannery.realtime_autoclave ORDER BY window_end DESC LIMIT 1",
        "production_line": "SELECT sensor_id, oee FROM cannery.realtime_oee ORDER BY window_end DESC LIMIT 1",
        "machine_vibration": "SELECT sensor_id, vibration_max, temperature_avg FROM cannery.realtime_vibration ORDER BY window_end DESC LIMIT 1",
    }

    cur.execute(
        "SELECT sensor_type, "
        "COUNT(*) FILTER (WHERE severity='CRITICAL') AS crit, "
        "COUNT(*) FILTER (WHERE severity='WARNING') AS warn "
        "FROM cannery.alerts_log "
        "WHERE event_time > NOW() - INTERVAL '1 hour' GROUP BY sensor_type"
    )
    alert_pressure = {
        r["sensor_type"]: (int(r["crit"]), int(r["warn"])) for r in cur.fetchall()
    }

    predictions = []
    for sensor_type, sql in latest_queries.items():
        cur.execute(sql)
        row = cur.fetchone()
        if row is None:
            continue

        # Ecart maximal vers le seuil critique, normalise par l'amplitude utile.
        score = 0.0
        for column, threshold, direction in FALLBACK_SIGNALS[sensor_type]:
            value = row.get(column)
            if value is None:
                continue
            if direction > 0:
                # Proximite du seuil : 1 quand la valeur l'atteint.
                ref = abs(threshold) * 0.3 or 1.0
                score = max(score, min(1.0, 1.0 - max(0.0, threshold - value) / ref))
            else:
                ref = threshold * 0.5 or 1.0
                score = max(score, min(1.0, 1.0 - max(0.0, value - threshold) / ref))

        crit, warn = alert_pressure.get(sensor_type, (0, 0))
        if crit:
            score = max(score, 0.85)
        elif warn:
            score = max(score, 0.45)

        probability = round(min(95.0, max(2.0, score * 100.0)), 1)
        label, action = _prediction_level(probability)
        now = datetime.now(timezone.utc)
        target_time = now + timedelta(
            minutes=max(5, round(30 * (1 - probability / 100)))
        )
        predictions.append({
            "sensor_id": row["sensor_id"],
            "sensor_type": sensor_type,
            "nom": EQUIPMENT_LABELS[sensor_type],
            "prediction_time": now.isoformat(),
            "target_time": target_time.isoformat(),
            "risk_probability": probability,
            "risk_label": label,
            "recommended_action": action,
            "model_version": None,
            "source": "fallback",
        })

    predictions.sort(key=lambda p: p["risk_probability"], reverse=True)
    return predictions


def _prediction_level(probability: float) -> tuple[str, str]:
    """Palier de risque et recommandation (memes bornes que ml/predict_multi.py)."""
    if probability < 30.0:
        return "Faible", "Aucune action requise, surveillance normale."
    if probability < 60.0:
        return "Modéré", "Surveiller de près, prévoir une vérification dans les 2 heures."
    if probability < 85.0:
        return "Élevé", "Intervention recommandée : vérifier les roulements et la lubrification."
    return "Critique", "ARRÊT IMMÉDIAT : remplacer les roulements, risque de casse imminent."


@app.get("/api/statut_equipements")
@cached(ttl=CACHE_TTL_SECONDS)
def api_statut_equipements():
    """Statut des 4 equipements sur la derniere heure (alertes critiques/warnings).

    Statut : CRITICAL si au moins 1 alerte critique, WARNING si au moins 1
    warning, OK sinon. Les equipements sans alerte recente remontent a 0/OK.
    """
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT sensor_type, "
                "COUNT(*) FILTER (WHERE severity = 'CRITICAL') AS critiques, "
                "COUNT(*) FILTER (WHERE severity = 'WARNING') AS warnings "
                "FROM cannery.alerts_log "
                "WHERE event_time > NOW() - INTERVAL '1 hour' "
                "GROUP BY sensor_type"
            )
            counts = {
                r["sensor_type"]: (int(r["critiques"]), int(r["warnings"]))
                for r in cur.fetchall()
            }

        equipements = []
        for sensor_type, nom in EQUIPMENT_LABELS.items():
            critiques, warnings = counts.get(sensor_type, (0, 0))
            if critiques:
                statut = "CRITICAL"
            elif warnings:
                statut = "WARNING"
            else:
                statut = "OK"
            equipements.append({
                "sensor_type": sensor_type,
                "nom": nom,
                "statut": statut,
                "critiques": critiques,
                "warnings": warnings,
            })

        return jsonify({
            "equipements": equipements,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


# Endpoint /api/simuler_panne supprime : le mode démo manuel est retiré.
# Les pannes sont désormais détectées automatiquement par les modèles ML.


@app.post("/api/acquitter")
def api_acquitter():
    """Marque une alerte comme acquittee (technicien intervene).

    Body JSON: {"alert_id": "<uuid>"}
    Met a jour la colonne acquitted de cannery.alerts_log si elle existe.
    L'acquittement est aussi ger cote client via localStorage.
    """
    data = request.get_json(silent=True) or {}
    alert_id = data.get("alert_id")
    if not alert_id:
        return jsonify({"error": "alert_id requis"}), 400

    try:
        with closing(get_connection()) as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE cannery.alerts_log SET acquitted = TRUE WHERE alert_id = %s",
                (alert_id,),
            )
            conn.commit()
    except Exception:
        # Colonne acquitted peut ne pas exister : on ignore, le client
        # gere l'etat via localStorage uniquement.
        pass

    return jsonify({"status": "ok", "alert_id": alert_id})


@app.get("/api/historique_predictions")
@cached(ttl=CACHE_TTL_SECONDS)
def api_historique_predictions():
    """Historique des predictions sur 24h pour un equipement.

    Query param: ?sensor_type=autoclave (ou cold_chain, production_line, machine_vibration)
    Retourne la serie temporelle + tendance.
    """
    sensor_type = request.args.get("sensor_type")
    if not sensor_type or sensor_type not in EQUIPMENT_LABELS:
        return jsonify({"error": "sensor_type invalide"}), 400

    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT prediction_time, risk_probability, risk_label
                FROM cannery.ml_predictions
                WHERE sensor_type = %s
                  AND prediction_time > NOW() - INTERVAL '24 hours'
                ORDER BY prediction_time ASC
                """,
                (sensor_type,),
            )
            rows = cur.fetchall()

        history = []
        for r in rows:
            history.append({
                "t": iso(r["prediction_time"]),
                "risk": float(r["risk_probability"]),
                "label": r["risk_label"],
            })

        # Limite le drill down aux 10 derniers points pour garder
        # le sparkline lisible et compact (pas d'accumulation visuelle).
        if len(history) > 10:
            history = history[-10:]

        # Calcul de la tendance
        trend = "stable"
        delta_24h = 0.0
        icon = "\u2192"  # flèche droite neutre
        if len(history) >= 2:
            first = history[0]["risk"]
            last = history[-1]["risk"]
            delta_24h = round(last - first, 1)
            if delta_24h > 10:
                trend = "degradation"
                icon = "\u2197"  # flèche haut-droite
            elif delta_24h < -10:
                trend = "amelioration"
                icon = "\u2198"  # flèche bas-droite

        return jsonify({
            "sensor_type": sensor_type,
            "sensor_id": EQUIPMENT_SENSOR_ID.get(sensor_type),
            "nom": EQUIPMENT_LABELS.get(sensor_type, sensor_type),
            "history": history,
            "trend": trend,
            "delta_24h": delta_24h,
            "icon": icon,
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/top_risques")
@cached(ttl=CACHE_TTL_SECONDS)
def api_top_risques():
    """Top 5 des capteurs les plus a risque (derniere heure)."""
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                WITH latest AS (
                  SELECT DISTINCT ON (sensor_id) sensor_id, sensor_type, risk_probability,
                         risk_label, target_time, recommended_action
                  FROM cannery.ml_predictions
                  WHERE prediction_time > NOW() - INTERVAL '1 hour'
                    AND risk_probability > 0
                  ORDER BY sensor_id, prediction_time DESC
                )
                SELECT sensor_id, sensor_type, risk_probability, risk_label,
                       target_time, recommended_action
                FROM latest
                ORDER BY risk_probability DESC
                LIMIT 5
                """
            )
            rows = cur.fetchall()

        top = []
        seen = {}
        try:
            with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    """
                    WITH latest AS (
                      SELECT DISTINCT ON (sensor_id) sensor_id, sensor_type, risk_probability,
                             risk_label, target_time, recommended_action
                      FROM cannery.ml_predictions
                      ORDER BY sensor_id, prediction_time DESC
                    )
                    SELECT sensor_id, sensor_type, risk_probability, risk_label,
                           target_time, recommended_action
                    FROM latest
                    ORDER BY risk_probability DESC
                    LIMIT 5
                    """
                )
                rows = cur.fetchall()
            for r in rows:
                st = r["sensor_type"]
                risk = float(r["risk_probability"] or 0.0)
                seen[st] = {
                    "sensor_id": r["sensor_id"],
                    "sensor_type": st,
                    "nom": EQUIPMENT_LABELS.get(st, st),
                    "risk_probability": risk,
                    "risk_label": r["risk_label"]
                    or ("OK" if risk < 30 else ("Modéré" if risk < 60 else ("Élevé" if risk < 85 else "Critique"))),
                    "target_time": iso(r["target_time"]),
                    "recommended_action": r["recommended_action"],
                }
        except Exception:
            rows = []

        # Garantie : les 4 equipements apparaissent toujours, meme a 0% de risque
        # ou si ml_predictions est vide. Risque approxime depuis les tables temps reel.
        fallback_risk = {
            "cold_chain": lambda m: max(0.0, min(100.0, (m.get("excursion_seconds") or 0) / 600.0 * 100.0)),
            "autoclave": lambda m: max(0.0, min(100.0, abs((m.get("pressure_avg") or 2.5) - 2.5) / 2.5 * 100.0)),
            "production_line": lambda m: max(0.0, min(100.0, (1.0 - (m.get("oee") or 1.0)) * 100.0)),
            "machine_vibration": lambda m: max(0.0, min(100.0, (m.get("vibration_max") or 0.0) / 2.0 * 100.0)),
        }

        for st, nom in EQUIPMENT_LABELS.items():
            if st in seen:
                continue
            risque = 0.0
            try:
                with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
                    table = {
                        "cold_chain": "cannery.realtime_cold_chain",
                        "autoclave": "cannery.realtime_autoclave",
                        "production_line": "cannery.realtime_oee",
                        "machine_vibration": "cannery.realtime_vibration",
                    }[st]
                    cur.execute(
                        f"SELECT * FROM {table} "
                        f"WHERE window_end = (SELECT MAX(window_end) FROM {table}) "
                        "LIMIT 1",
                    )
                    m = cur.fetchone()
                    if m:
                        risque = fallback_risk[st](dict(m))
            except Exception:
                pass
            seen[st] = {
                "sensor_id": f"FALLBACK-{st.upper()}",
                "sensor_type": st,
                "nom": nom,
                "risk_probability": round(risque, 1),
                "risk_label": "Faible"
                if risque < 30
                else ("Modéré" if risque < 60 else ("Élevé" if risque < 85 else "Critique")),
                "target_time": iso(datetime.now(timezone.utc)),
                "recommended_action": "Données temps réel — prédiction ML indisponible.",
            }

        top = sorted(seen.values(), key=lambda x: x["risk_probability"], reverse=True)[:5]
        for i, r in enumerate(top, start=1):
            r["rank"] = i
        return jsonify({"top": top})
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.get("/api/machine/<sensor_type>")
@cached(ttl=CACHE_TTL_SECONDS)
def api_machine_detail(sensor_type):
    """Données détaillées d'une machine pour le Jumeau Numérique.

    Path param: sensor_type (cold_chain, autoclave, production_line, machine_vibration)
    Retourne : dernières mesures, risque de panne, 5 dernières alertes, statut.
    """
    if sensor_type not in EQUIPMENT_LABELS:
        return jsonify({"error": "sensor_type invalide"}), 400

    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            # Dernières mesures de la machine (derniere fenetre de chaque table)
            table_map = {
                "cold_chain": "cannery.realtime_cold_chain",
                "autoclave": "cannery.realtime_autoclave",
                "production_line": "cannery.realtime_oee",
                "machine_vibration": "cannery.realtime_vibration",
            }
            table = table_map[sensor_type]
            cur.execute(
                f"SELECT * FROM {table} "
                f"WHERE window_end = (SELECT MAX(window_end) FROM {table}) "
                "LIMIT 1",
            )
            row = cur.fetchone()
            mesures = {}
            if row:
                for key, value in dict(row).items():
                    mesures[key] = iso(value)

            # Risque de panne actuel (derniere prediction)
            cur.execute(
                "SELECT risk_probability, risk_label, target_time, recommended_action "
                "FROM cannery.ml_predictions "
                "WHERE sensor_type = %s "
                "ORDER BY prediction_time DESC LIMIT 1",
                (sensor_type,),
            )
            pred = cur.fetchone()

            # 5 dernieres alertes
            cur.execute(
                "SELECT event_time, severity, rule_code, description "
                "FROM cannery.alerts_log "
                "WHERE sensor_type = %s "
                "ORDER BY event_time DESC LIMIT 5",
                (sensor_type,),
            )
            alertes = [dict(r) for r in cur.fetchall()]

        # Statut
        risk = float(pred["risk_probability"]) if pred else 0.0
        if risk >= 85:
            statut = "CRITICAL"
        elif risk >= 60:
            statut = "WARNING"
        else:
            statut = "OK"

        return jsonify({
            "sensor_type": sensor_type,
            "nom": EQUIPMENT_LABELS[sensor_type],
            "mesures": mesures,
            "risque": risk,
            "risque_label": pred["risk_label"] if pred else "Faible",
            "target_time": iso(pred["target_time"]) if pred else None,
            "recommended_action": pred["recommended_action"] if pred else None,
            "statut": statut,
            "alertes": alertes,
        })
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503


@app.post("/api/maintenance_effectuee")
def api_maintenance_effectuee():
    """Marque une maintenance effectuee sur un capteur (risque remis a 0).

    Body JSON: {"sensor_id": "AC-AUTOCLAVE-01"}
    """
    data = request.get_json(silent=True) or {}
    sensor_id = data.get("sensor_id")
    if not sensor_id:
        return jsonify({"error": "sensor_id requis"}), 400

    # Recuperer le sensor_type associe pour verifier l'existence.
    try:
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT sensor_type FROM cannery.ml_predictions "
                "WHERE sensor_id = %s ORDER BY prediction_time DESC LIMIT 1",
                (sensor_id,),
            )
            row = cur.fetchone()
            if not row:
                return jsonify({"error": "Capteur introuvable"}), 404
            sensor_type = row["sensor_type"]

            now = datetime.now(timezone.utc)
            alert_id = uuid.uuid4().hex
            description = f"Maintenance effectuee sur {sensor_id} par Admin. Risque remis a 0%."

            # Mise a jour des predictions (risque 0%, label Resolu).
            cur.execute(
                """
                UPDATE cannery.ml_predictions
                SET risk_probability = 0.0,
                    risk_label = 'Faible',
                    recommended_action = 'Maintenance effectuee. Surveillance normale.',
                    prediction_time = %s
                WHERE sensor_id = %s
                """,
                (now, sensor_id),
            )

            # Alerte INFO dans le journal.
            cur.execute(
                """
                INSERT INTO cannery.alerts_log
                    (alert_id, rule_code, severity, sensor_type, sensor_id,
                     event_time, observed_value, threshold_value, unit, description, context_json, ingested_at)
                VALUES (%s, 'MAINTENANCE_EFFECTUEE', 'INFO', %s, %s,
                        %s, NULL, NULL, NULL, %s, '{}', %s)
                """,
                (alert_id, sensor_type, sensor_id, now, description, now),
            )
            conn.commit()
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"PostgreSQL indisponible : {exc}"}), 503

    return jsonify({
        "status": "ok",
        "message": f"Maintenance enregistre pour {sensor_id}",
        "sensor_id": sensor_id,
        "sensor_type": sensor_type,
    })


# --------------------------------------------------------------------------- #
# Rapport PDF (demos / soutenances)
# --------------------------------------------------------------------------- #

# Couleurs du dashboard (theme SmartPulse).
PDF_COLOR_PRIMARY = colors.HexColor("#0055FF")    # bleu principal
PDF_COLOR_CORAL = colors.HexColor("#EF4444")      # corail / danger
PDF_COLOR_YELLOW = colors.HexColor("#E8B400")     # jaune / warning
PDF_COLOR_GREEN = colors.HexColor("#58C434")      # vert / OK
PDF_COLOR_LIGHT = colors.HexColor("#F5F8FF")      # fond clair
PDF_COLOR_BORDER = colors.HexColor("#CBD8EE")     # bordure


def _style_h1() -> ParagraphStyle:
    return ParagraphStyle(
        "h1", fontName="Helvetica-Bold", fontSize=20, textColor=PDF_COLOR_PRIMARY,
        spaceAfter=6,
    )


def _style_h2() -> ParagraphStyle:
    return ParagraphStyle(
        "h2", fontName="Helvetica-Bold", fontSize=13, textColor=PDF_COLOR_PRIMARY,
        spaceBefore=12, spaceAfter=4,
    )


def _style_body() -> ParagraphStyle:
    return ParagraphStyle(
        "body", fontName="Helvetica", fontSize=9.5, textColor=colors.HexColor("#17243A"),
        leading=13, spaceAfter=4,
    )


def _style_cell() -> ParagraphStyle:
    return ParagraphStyle(
        "cell", fontName="Helvetica", fontSize=8.5, textColor=colors.HexColor("#17243A"),
        leading=11,
    )


def _style_cell_bold() -> ParagraphStyle:
    return ParagraphStyle(
        "cell_bold", fontName="Helvetica-Bold", fontSize=8.5, textColor=colors.HexColor("#17243A"),
        leading=11,
    )


@app.get("/api/rapport_pdf")
def api_rapport_pdf():
    """Genere un rapport PDF avec les KPI, alertes et predictions du pipeline.

    Renvoie le PDF en telechargement (Content-Type: application/pdf).
    """
    try:
        # Donnees KPI
        with closing(get_connection()) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            kpi = _fetch_kpi(cur)
            alertes = _fetch_alertes(cur)
            predictions = _fetch_predictions(cur)

        # Nom du fichier avec horodatage
        now = datetime.now(timezone.utc)
        filename = f"rapport_smartcannery_{now.strftime('%Y%m%d_%H%M%S')}.pdf"

        # Construction du document PDF
        buf = _build_pdf(kpi, alertes, predictions, now)

        resp = make_response(buf.getvalue())
        resp.headers["Content-Type"] = "application/pdf"
        resp.headers["Content-Disposition"] = f'attachment; filename="{filename}"'
        resp.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        return resp
    except Exception as exc:  # pragma: no cover
        return jsonify({"error": f"Generation PDF impossible : {exc}"}), 503


def _fetch_kpi(cur) -> dict:
    """Recupere les 4 KPI principaux."""
    cur.execute("SELECT oee FROM cannery.realtime_oee ORDER BY window_end DESC LIMIT 2")
    trs_rows = [
        float(r["oee"]) for r in cur.fetchall() if r["oee"] is not None
    ]
    trs = trs_rows[0] if trs_rows else None

    temperature = scalar(
        cur, "SELECT temperature_avg FROM cannery.realtime_cold_chain ORDER BY window_end DESC LIMIT 1"
    )

    alertes = scalar(
        cur, "SELECT COUNT(*) FROM cannery.alerts_log "
        "WHERE severity='CRITICAL' AND event_time > NOW() - INTERVAL '24 hours'"
    )

    boites = scalar(
        cur, "SELECT COALESCE(SUM(units_produced), 0) FROM cannery.realtime_oee "
        "WHERE window_end >= date_trunc('day', now())"
    )

    vibration = scalar(
        cur, "SELECT MAX(vibration_max) FROM ("
        "  SELECT DISTINCT ON (sensor_id) sensor_id, vibration_max "
        "  FROM cannery.realtime_vibration ORDER BY sensor_id, window_end DESC"
        ") t"
    )

    return {
        "trs_percent": round(trs * 100, 1) if trs is not None else 0,
        "alertes_critiques": int(alertes) if alertes is not None else 0,
        "boites_produites": int(boites) if boites is not None else 0,
        "vibration_max": round(vibration, 2) if vibration is not None else 0,
        "temperature": round(temperature, 1) if temperature is not None else 0,
    }


def _fetch_alertes(cur) -> list[dict]:
    """Recupere les 10 dernieres alertes."""
    cur.execute(
        "SELECT event_time, severity, rule_code, description "
        "FROM cannery.alerts_log ORDER BY event_time DESC LIMIT 10"
    )
    return [
        {
            "event_time": iso(r["event_time"]),
            "severity": r["severity"],
            "rule_code": r["rule_code"],
            "description": r["description"],
        }
        for r in cur.fetchall()
    ]


def _fetch_predictions(cur) -> list[dict]:
    """Recupere les predictions de panne des 4 equipements."""
    cur.execute(
        "SELECT sensor_id, sensor_type, target_time, risk_probability, "
        "risk_label, recommended_action "
        "FROM cannery.ml_predictions "
        "WHERE prediction_time > NOW() - INTERVAL '5 minutes' "
        "ORDER BY risk_probability DESC"
    )
    rows = cur.fetchall()
    if rows:
        return [
            {
                "nom": EQUIPMENT_LABELS.get(r["sensor_type"], r["sensor_type"]),
                "sensor_type": r["sensor_type"],
                "risk_probability": float(r["risk_probability"]),
                "risk_label": r["risk_label"],
                "target_time": iso(r["target_time"]),
                "recommended_action": r["recommended_action"],
            }
            for r in rows
        ]
    # Fallback heuristique si pas de predictions recentes
    return _fallback_predictions(cur)


def _build_pdf(kpi: dict, alertes: list[dict], predictions: list[dict], now: datetime):
    """Construit le document PDF et renvoie un BytesIO."""
    from io import BytesIO
    buf = BytesIO()
    doc = SimpleDocTemplate(
        buf, pagesize=A4,
        leftMargin=15 * mm, rightMargin=15 * mm,
        topMargin=12 * mm, bottomMargin=12 * mm,
        title="Rapport Quotidien - Smart Cannery Pipeline",
        author="Smart Cannery Pipeline",
    )

    story = []

    # ---- Header ----
    story.append(Paragraph("Cannery SmartPulse", _style_h1()))
    story.append(Paragraph(
        "Rapport Quotidien - Donnees du pipeline temps reel",
        ParagraphStyle("sub", fontName="Helvetica", fontSize=11,
                       textColor=colors.HexColor("#5A6B86"), spaceAfter=2),
    ))
    story.append(Paragraph(
        f"GENERE LE {now.strftime('%d/%m/%Y')} a {now.strftime('%H:%M:%S')} UTC",
        ParagraphStyle("date", fontName="Helvetica-Oblique", fontSize=9,
                       textColor=colors.HexColor("#5A6B86"), spaceAfter=10),
    ))

    # Ligne de separation
    story.append(Table([[""]], colWidths=[180 * mm], rowHeights=[1],
                       style=TableStyle([("BACKGROUND", (0, 0), (-1, -1), PDF_COLOR_PRIMARY)])))
    story.append(Spacer(1, 8))

    # ---- Section KPI ----
    story.append(Paragraph("Indicateurs KPI", _style_h2()))
    kpi_data = [
        [
            Paragraph("TRS", _style_cell_bold()),
            Paragraph("Alertes critiques 24h", _style_cell_bold()),
            Paragraph("Boites produites aujourd'hui", _style_cell_bold()),
            Paragraph("Vibration max (mm/s)", _style_cell_bold()),
        ],
        [
            Paragraph(f"{kpi['trs_percent']}%", _style_cell()),
            Paragraph(str(kpi["alertes_critiques"]), _style_cell()),
            Paragraph(f"{kpi['boites_produites']:,}", _style_cell()),
            Paragraph(f"{kpi['vibration_max']}", _style_cell()),
        ],
    ]
    kpi_table = Table(kpi_data, colWidths=[45 * mm, 45 * mm, 45 * mm, 45 * mm])
    kpi_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PDF_COLOR_LIGHT),
        ("TEXTCOLOR", (0, 0), (-1, 0), PDF_COLOR_PRIMARY),
        ("BACKGROUND", (0, 1), (-1, 1), colors.white),
        ("GRID", (0, 0), (-1, -1), 0.5, PDF_COLOR_BORDER),
        ("ALIGN", (0, 0), (-1, -1), "CENTER"),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 6),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
    ]))
    story.append(kpi_table)
    story.append(Spacer(1, 8))

    # ---- Section Alertes ----
    story.append(Paragraph("10 dernieres alertes", _style_h2()))
    alert_data = [
        [Paragraph("Heure", _style_cell_bold()), Paragraph("Severite", _style_cell_bold()),
         Paragraph("Regle", _style_cell_bold()), Paragraph("Description", _style_cell_bold())]
    ]
    for a in alertes:
        alert_data.append([
            Paragraph(a["event_time"][11:16] if a["event_time"] else "--:--", _style_cell()),
            Paragraph(a["severity"], _style_cell()),
            Paragraph(a["rule_code"] or "-", _style_cell()),
            Paragraph(truncate_text_pdf(a["description"], 60), _style_cell()),
        ])
    alert_table = Table(alert_data, colWidths=[25 * mm, 22 * mm, 40 * mm, 93 * mm])
    alert_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PDF_COLOR_LIGHT),
        ("TEXTCOLOR", (0, 0), (-1, 0), PDF_COLOR_PRIMARY),
        ("GRID", (0, 0), (-1, -1), 0.5, PDF_COLOR_BORDER),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F2F5FB")]),
    ]))
    story.append(alert_table)
    story.append(Spacer(1, 8))

    # ---- Section Predictions ----
    story.append(Paragraph("Predictions de panne (30 min)", _style_h2()))
    pred_data = [
        [Paragraph("Equipement", _style_cell_bold()), Paragraph("Risque", _style_cell_bold()),
         Paragraph("Heure estimee", _style_cell_bold()), Paragraph("Recommandation", _style_cell_bold())]
    ]
    risk_color = {
        "Faible": PDF_COLOR_GREEN,
        "Modere": PDF_COLOR_YELLOW,
        "Modéré": PDF_COLOR_YELLOW,
        "Eleve": PDF_COLOR_CORAL,
        "Élevé": PDF_COLOR_CORAL,
        "Critique": PDF_COLOR_CORAL,
    }
    for p in predictions:
        lbl = p["risk_label"]
        pred_data.append([
            Paragraph(p["nom"], _style_cell()),
            Paragraph(f"{lbl} ({p['risk_probability']}%)", _style_cell()),
            Paragraph(
                p["target_time"][11:16] if p["target_time"] else "--:--", _style_cell()),
            Paragraph(truncate_text_pdf(p["recommended_action"], 55), _style_cell()),
        ])
    pred_table = Table(pred_data, colWidths=[35 * mm, 25 * mm, 28 * mm, 92 * mm])
    pred_table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), PDF_COLOR_LIGHT),
        ("TEXTCOLOR", (0, 0), (-1, 0), PDF_COLOR_PRIMARY),
        ("GRID", (0, 0), (-1, -1), 0.5, PDF_COLOR_BORDER),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F2F5FB")]),
    ]))
    story.append(pred_table)
    story.append(Spacer(1, 12))

    # ---- Footer ----
    story.append(Table([[""]], colWidths=[180 * mm], rowHeights=[1],
                       style=TableStyle([("BACKGROUND", (0, 0), (-1, -1), PDF_COLOR_BORDER)])))
    story.append(Spacer(1, 6))
    story.append(Paragraph(
        "Genere automatiquement par Smart Cannery Pipeline - Confidentiel",
        ParagraphStyle("footer", fontName="Helvetica-Oblique", fontSize=8,
                       textColor=colors.HexColor("#5A6B86"), alignment=1),
    ))

    doc.build(story)
    buf.seek(0)
    return buf


def truncate_text_pdf(text: str, max_chars: int) -> str:
    """Tronque un texte pour l'affichage dans une cellule PDF."""
    if not text:
        return "-"
    if len(text) <= max_chars:
        return text
    return text[:max_chars - 1] + "…"


# --------------------------------------------------------------------------- #
# Authentification - routes
# --------------------------------------------------------------------------- #

@app.get("/login")
def login():
    """Sert la page de connexion statique."""
    return send_from_directory(app.static_folder, "login.html")


@app.post("/api/login")
def api_login():
    """Verifie les identifiants et ouvre une session utilisateur."""
    data = request.get_json(silent=True) or {}
    email = (data.get("email") or "").strip().lower()
    password = data.get("password") or ""

    user = USERS.get(email)
    if not user or user["password"] != password:
        return jsonify({"error": "Email ou mot de passe incorrect"}), 401

    session.permanent = True
    session["user"] = {"email": email, "role": user["role"], "name": user.get("name", "")}
    return jsonify({"status": "ok", "redirect": url_for("index")})


@app.get("/api/logout")
def api_logout():
    """Supprime la session utilisateur (deconnexion)."""
    session.pop("user", None)
    return jsonify({"status": "ok", "redirect": url_for("login")})


@app.get("/api/me")
def api_me():
    """Retourne l'utilisateur connecte (email, role) ou 401 si absent."""
    user = session.get("user")
    if not user:
        return jsonify({"error": "non authentifie"}), 401
    return jsonify(user)


# --------------------------------------------------------------------------- #
# Page statique
# --------------------------------------------------------------------------- #

@app.get("/")
def index():
    return send_from_directory(app.static_folder, "dashboard.html")


@app.get("/favicon.ico")
def favicon():
    """Evite l'erreur 404 quand le navigateur demande une icône."""
    return make_response("", 204)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5050, debug=False)
