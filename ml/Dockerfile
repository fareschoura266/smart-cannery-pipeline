# =============================================================================
# Image MLflow custom — Smart Cannery Pipeline
# =============================================================================
# L'image officielle `mlflow/mlflow` n'existe PAS sur Docker Hub.
# Cette image est basee sur Python 3.11 et installe MLflow + ses dependances.
#
# IMPORTANT : SQLAlchemy doit etre >= 2.0 pour que MLflow 2.10 fonctionne.
# Sans cette contrainte, pip installe SQLAlchemy 1.4 (par defaut) et MLflow
# echoue au demarrage avec :
#     ImportError: cannot import name 'FallbackAsyncAdaptedQueuePool'
# =============================================================================

FROM python:3.11-slim

# Dependances systeme pour psycopg2 et curl (healthcheck)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Installation de MLflow et de ses dependances
RUN pip install --no-cache-dir \
    "sqlalchemy==2.0.25" \
    mlflow==2.10.0 \
    psycopg2-binary==2.9.9 \
    scikit-learn==1.4.0 \
    pandas==2.2.0 \
    numpy==1.26.0 \
    boto3==1.34.0 \
    botocore==1.34.0

# Utilisateur non-root
RUN useradd --create-home --uid 10002 mlflow
USER mlflow

WORKDIR /home/mlflow

# Point d'entree par defaut
ENTRYPOINT ["mlflow"]
CMD ["--help"]