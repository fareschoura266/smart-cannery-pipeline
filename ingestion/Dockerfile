# =============================================================================
# Image du pont d'ingestion MQTT -> Kafka - Smart Cannery Pipeline
# =============================================================================
# Construction depuis la racine du depot :
#
#   docker build -f ingestion/Dockerfile -t cannery-bridge:latest .
#
# L'image est executee par le service `bridge` de docker-compose.yml, qui
# fournit MQTT_HOST, MQTT_PORT et KAFKA_BOOTSTRAP_SERVERS.
#
# Le pont est entierement configure par variables d'environnement : aucune
# valeur n'est codee en dur dans l'image, ce qui permet de pousser le meme
# binaire en developpement, en recette et en production.
# =============================================================================

FROM python:3.13-slim

# `PYTHONUNBUFFERED` est indispensable : sans lui, la journalisation atterrit
# dans un tampon et `docker compose logs -f bridge` n'affiche rien en direct.
# `PYTHONDONTWRITEBYTECODE` evite d'ecrire des .pyc dans le calfeut applicatif.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Calque dedie aux dependances : tant que requirements.txt ne change pas,
# Docker reutilise ce calque et ne reinstalle rien.
COPY ingestion/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY ingestion/ /app/

# Utilisateur non privilegie : le pont n'a besoin d'aucun droit particulier.
# C'est aussi une barriere de confinement utile si l'image est un jour
# executee dans un contexte d'ingress non confine.
RUN useradd --create-home --uid 10002 bridge \
    && chown -R bridge:bridge /app
USER bridge

# Le pont n'est utile que si les deux brokers sont joignables. Verifier Kafka
# et MQTT dans le meme controle evite que l'orchestrateur route du trafic vers
# un pont a moitie inoperant. Le script est volontairement sur une ligne pour
# ne pas dependre de `sh -c` et de sa syntaxe specifique.
HEALTHCHECK --interval=30s --timeout=10s --start-period=20s --retries=3 \
    CMD python -c "import os,socket; \
socket.create_connection((os.getenv('MQTT_HOST','mosquitto'), int(os.getenv('MQTT_PORT','1883'))), 3).close(); \
_k=os.getenv('KAFKA_BOOTSTRAP_SERVERS','kafka:29092').split(',')[0].split(':'); \
socket.create_connection((_k[0], int(_k[1])), 3).close()" || exit 1

CMD ["python", "-u", "mqtt_to_kafka.py"]
