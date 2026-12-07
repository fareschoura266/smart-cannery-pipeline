# Dockerfile pour le service Airflow
# On utilise Python 3.11 pour matcher ml-training (MLflow, pickles, etc.)
FROM apache/airflow:2.7.0-python3.11

USER root

# Pas de postgresql-client (depot PGDG casse dans bullseye).
# On installe seulement le client Docker CLI (binaire statique) pour `docker exec`.
# NOTE : Docker 24 (API 1.43) est trop ancien pour les daemons
# Docker Desktop recents (API min 1.44). On utilise Docker 27.
RUN curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-27.5.1.tgz \
    | tar xz --strip-components=1 -C /usr/local/bin docker/docker \
    && chmod +x /usr/local/bin/docker

USER airflow

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

ENV AIRFLOW__CORE__LOAD_EXAMPLES=False