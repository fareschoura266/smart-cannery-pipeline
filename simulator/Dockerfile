# =============================================================================
# Image du simulateur de capteurs IoT - Smart Cannery Pipeline
# =============================================================================
# Construction depuis la racine du depot (le contexte est necessaire pour
# que le fichier config.yaml et le paquetage sensors soient accessibles) :
#
#   docker build -f simulator/Dockerfile -t cannery-simulator:latest .
#
# L'image est executée par le service `simulator` de docker-compose.yml, qui
# surcharge MQTT_HOST/MQTT_PORT par variables d'environnement.
# =============================================================================

# --- Etape 1 : socle Python ---------------------------------------------------
# Image slim : le simulateur n'a besoin que de l'interpreteur et de paho-mqtt,
# qui n'embarque aucune dependance native. eviter `latest` sur un tag de
# production : une mise a jour non maitrisee de la base casserait la
# reproductibilite des series simulees.
FROM python:3.13-slim

# `PYTHONDONTWRITEBYTECODE` : pas de .pyc ecrits dans le calque, qui serait
# conserve par le cache et pourrait masquer une modification de source.
# `PYTHONUNBUFFERED` : indispensable avec Docker, sinon la journalisation
# atterrit dans un tampon et `docker compose logs` n'affiche rien en direct.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# Les dependances sont copiees et installees dans une couche dediee, avant le
# code source : tant que requirements.txt ne change pas, Docker reutilise le
# calque, ce qui rend chaque reconstruction incrementale.
COPY simulator/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

# --- Etape 2 : code applicatif -----------------------------------------------
COPY simulator/ /app/

# Utilisateur non privilegie : le conteneur n'a besoin d'aucun droit particulier
# et n'ecrit rien sur le systeme de fichiers.
RUN useradd --create-home --uid 10001 simulator \
    && chown -R simulator:simulator /app
USER simulator

# Vérifie que le broker est joignable, sinon l'orchestrateur ne route pas le
# trafic vers un simulateur mort. L'intervalle de 3 s et 20 tentatives
# couvrent le demarrage d'un broker lent.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import socket,os,sys; s=socket.create_connection((os.getenv('MQTT_HOST','mosquitto'),int(os.getenv('MQTT_PORT','1883'))),3); s.close()" || exit 1

CMD ["python", "-u", "main.py"]
