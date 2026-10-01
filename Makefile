# =============================================================================
# Smart Cannery Pipeline — commandes d'orchestration (Semaine 1)
# =============================================================================
# Toutes les cibles sont documentees par `make help`.
#
# Prerequis : Docker Desktop (Compose v2) + GNU Make.
#
# Portabilite : ce Makefile n'utilise NI grep, NI awk, NI boucle shell. Chaque
# cible est une commande unique, ce qui le rend utilisable sous Linux, macOS,
# WSL, et sous Windows ou `sh` n'est pas disponible. Les quelques cibles qui
# doivent lancer plusieurs processus (mqtt-e2e) le font via un script Python
# dedie plutot qu'en shell.
# =============================================================================

# --- Variables ---------------------------------------------------------------
COMPOSE            := docker compose
PYTHON             ?= python
SIM_CONFIG         ?= config.yaml
SIM_INTERVAL       ?= 2
KAFKA_SERVICE      := kafka
MOSQUITTO_SERVICE  := mosquitto

# Topics applicatifs, regroupes ici pour eviter toute redite.
TOPIC_COLD_CHAIN   := cannery.cold_chain
TOPIC_AUTOCLAVE    := cannery.autoclave
TOPIC_PRODUCTION   := cannery.production_line
TOPIC_VIBRATION    := cannery.machine_vibration
TOPIC_DLQ          := cannery.dlq
ALL_TOPICS         := $(TOPIC_COLD_CHAIN) $(TOPIC_AUTOCLAVE) $(TOPIC_PRODUCTION) $(TOPIC_VIBRATION) $(TOPIC_DLQ)

# `kafka-topics`, `kafka-console-consumer` et `kafka-get-offsets` sont deja
# dans le PATH de l'image Confluent : on y accede par `docker compose exec`,
# sans installer d'outillage Kafka sur la machine hote.
KAFKA_CLI          := $(COMPOSE) exec -T $(KAFKA_SERVICE)

# Options communes a toute consommation console : sans `--from-beginning`, la
# console n'affiche que ce qui arrive apres son demarrage, ce qui masque
# completement l'etat d'un flux deja en cours. `print.key` restitue la cle de
# partition, `print.timestamp` l'horodatage de reception par le broker : les
# deux sont indispensables pour controler que le partitionnement par capteur
# est bien effectif et pour mesurer la latence d'ingestion.
KAFKA_CONSOLE_OPTS := --from-beginning --property print.key=true --property print.timestamp=true

.DEFAULT_GOAL := help
.PHONY: help infra-up infra-down infra-restart infra-status infra-logs wait-infrastructure \
        topics topics-list topics-describe topics-delete \
        sim-run sim-dry sim-docker-build sim-docker-up sim-docker-down sim-docker-logs \
        bridge-run bridge-dry bridge-docker-build bridge-docker-up bridge-docker-down bridge-docker-logs \
        kafka-consume kafka-consume-cold-chain kafka-consume-autoclave \
        kafka-consume-production-line kafka-consume-machine-vibration \
        kafka-consume-dlq kafka-groups kafka-offsets kafka-count \
        mqtt-sub mqtt-e2e smoke e2e test clean clean-all

# =============================================================================
# AIDE
# =============================================================================
# Liste statique plutot qu'extraite par grep/awk : elle s'affiche partout, y
# compris sur un poste Windows sans outils Unix. Le risque de desynchronisation
# avec les cibles estAssume a la compilation.
help:
	@echo ""
	@echo "  Smart Cannery Pipeline - Semaine 1 : Fondations et donnees"
	@echo "  [Simulateur] -> [MQTT / Mosquitto] -> [Bridge] -> [Kafka]"
	@echo ""
	@echo "  FLUX DE BOUT EN BOUT, en local (3 terminaux) :"
	@echo "    make infra-up                 1. Zookeeper + Kafka + Mosquitto + topics"
	@echo "    make sim-run                  2. Simulateur de capteurs"
	@echo "    make bridge-run               3. Pont d'ingestion"
	@echo "    make kafka-consume            4. Consommation Kafka (verification)"
	@echo ""
	@echo "  FLUX COMPLET, en une commande et en conteneurs :"
	@echo "    make e2e"
	@echo ""
	@echo "  INFRASTRUCTURE"
	@echo "    infra-up                Demarre Zookeeper, Kafka, Mosquitto et cree les topics"
	@echo "    infra-down              Arrete l'infrastructure (conserve les donnees Kafka)"
	@echo "    infra-restart           Redemarre l'infrastructure"
	@echo "    infra-status            Affiche l'etat des conteneurs"
	@echo "    infra-logs              Suit les journaux de l'infrastructure"
	@echo ""
	@echo "  TOPICS KAFKA"
	@echo "    topics                  (Re)cree les topics avec le bon nombre de partitions"
	@echo "    topics-list             Liste les topics Kafka"
	@echo "    topics-describe         Decrit partitions, replication factor et retention"
	@echo "    topics-delete           Supprime les topics du pipeline (donnees perdues)"
	@echo ""
	@echo "  SIMULATEUR DE CAPTEURS"
	@echo "    sim-run                 Lance le simulateur en local (Ctrl+C pour arreter)"
	@echo "    sim-dry                 Genere des messages sur stdout, sans broker"
	@echo "    sim-docker-build        Construit l'image du simulateur"
	@echo "    sim-docker-up           Lance le simulateur en conteneur"
	@echo "    sim-docker-down         Arrete le simulateur en conteneur"
	@echo "    sim-docker-logs         Suit les journaux du simulateur"
	@echo ""
	@echo "  PONT D'INGESTION MQTT -> KAFKA"
	@echo "    bridge-run              Lance le pont en local (Ctrl+C pour arreter)"
	@echo "    bridge-dry              Valide les messages sans Kafka"
	@echo "    bridge-docker-build     Construit l'image du pont"
	@echo "    bridge-docker-up        Lance le pont en conteneur"
	@echo "    bridge-docker-down      Arrete le pont en conteneur"
	@echo "    bridge-docker-logs      Suit les journaux du pont"
	@echo ""
	@echo "  CONSOMMATION KAFKA (controle)"
	@echo "    kafka-consume           Consomme tous les topics en direct"
	@echo "    kafka-consume-cold-chain    Consomme cannery.cold_chain"
	@echo "    kafka-consume-autoclave     Consomme cannery.autoclave"
	@echo "    kafka-consume-production-line  Consomme cannery.production_line"
	@echo "    kafka-consume-machine-vibration  Consomme cannery.machine_vibration"
	@echo "    kafka-consume-dlq       Consomme la file morte des messages rejetes"
	@echo "    kafka-groups            Groupes de consommateurs et retards (lag)"
	@echo "    kafka-offsets           Dernier offset de chaque partition"
	@echo "    kafka-count             Nombre de messages par topic"
	@echo ""
	@echo "  MQTT ET TESTS"
	@echo "    mqtt-sub                Affiche les messages MQTT en direct"
	@echo "    mqtt-e2e                Verifie le flux simulateur -> MQTT -> pont"
	@echo "    smoke                   Verifie que l'infrastructure est saine"
	@echo "    e2e                     Valide le flux complet, en conteneurs"
	@echo "    test                    Suite de tests automatises (Semaine 2)"
	@echo "    clean                   Arrete les applicatifs, garde l'infrastructure"
	@echo "    clean-all               Arrete tout et supprime les volumes Kafka et Zookeeper"
	@echo ""

# =============================================================================
# INFRASTRUCTURE
# =============================================================================
infra-up: ## Demarre Zookeeper, Kafka, Mosquitto et cree les topics
	$(COMPOSE) up -d --wait
	$(MAKE) --no-print-directory infra-status

# Les profils `sim` et `bridge` sont explicitement listes sur chaque `down`.
# Un `docker compose down` nu ne stoppe que les services des profils actifs :
# les conteneurs du simulateur et du pont survivent, attaches a un reseau qui
# vient d'etre supprime. Le redemarrage echoue alors sur une erreur trompeuse
#     network <id> not found
# alors que la cause reelle est un conteneur obsolete, pas une panne du
# reseau. Retirer les deux profils rend `infra-down` suivi de `infra-up`
# fiable, quel que soit l'ordre dans lequel les applicatifs ont ete demarres.
DOWN               := $(COMPOSE) --profile sim --profile bridge down --remove-orphans

infra-down: ## Arrete l'infrastructure (conserve les donnees Kafka)
	$(DOWN)

infra-restart: ## Redemarre l'infrastructure
	$(COMPOSE) restart

infra-status: ## Affiche l'etat des conteneurs
	$(COMPOSE) ps

infra-logs: ## Suit les journaux de l'infrastructure
	$(COMPOSE) logs -f

wait-infrastructure: ## Attend que Kafka et Mosquitto repondent (a utiliser apres un redemarrage)
	@echo "Attente de Kafka sur localhost:9092..."
	@$(COMPOSE) exec -T $(KAFKA_SERVICE) bash -c "until kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; do sleep 2; done; echo 'Kafka pret'"

# =============================================================================
# TOPICS KAFKA
# =============================================================================
# `kafka-topics --create --if-not-exists` est idempotent : relancer la cible ne
# modifie pas un topic existant, ce qui rend `infra-up` reproductible.
topics: ## (Re)cree les topics Kafka avec le bon nombre de partitions
	$(COMPOSE) run --rm kafka-init

topics-list: ## Liste les topics Kafka
	$(KAFKA_CLI) kafka-topics --bootstrap-server localhost:9092 --list

topics-describe: ## Decrit partitions, replication factor et retention
	$(KAFKA_CLI) kafka-topics --bootstrap-server localhost:9092 --describe --exclude-internal

topics-delete: ## Supprime les topics du pipeline (donnees perdues)
	$(KAFKA_CLI) kafka-topics --bootstrap-server localhost:9092 --delete --topic $(ALL_TOPICS)

# =============================================================================
# SIMULATEUR
# =============================================================================
sim-run: ## Lance le simulateur en local (Ctrl+C pour arreter)
	cd simulator && $(PYTHON) main.py --config $(SIM_CONFIG) --interval $(SIM_INTERVAL)

sim-dry: ## Genere des messages sur stdout, sans broker (controle rapide)
	cd simulator && $(PYTHON) main.py --interval 1 --duration 5 --dry-run

sim-docker-build: ## Construit l'image du simulateur
	$(COMPOSE) --profile sim build simulator

sim-docker-up: ## Lance le simulateur en conteneur
	$(COMPOSE) --profile sim up -d simulator

sim-docker-down: ## Arrete le simulateur en conteneur
	$(COMPOSE) --profile sim stop simulator

sim-docker-logs: ## Suit les journaux du simulateur en conteneur
	$(COMPOSE) --profile sim logs -f simulator

# =============================================================================
# PONT D'INGESTION
# =============================================================================
bridge-run: ## Lance le pont d'ingestion en local (Ctrl+C pour arreter)
	cd ingestion && $(PYTHON) mqtt_to_kafka.py

bridge-dry: ## Valide les messages sans Kafka (controle du contrat de donnees)
	cd ingestion && $(PYTHON) mqtt_to_kafka.py --dry-run

bridge-docker-build: ## Construit l'image du pont
	$(COMPOSE) --profile bridge build bridge

bridge-docker-up: ## Lance le pont d'ingestion en conteneur
	$(COMPOSE) --profile bridge up -d bridge

bridge-docker-down: ## Arrete le pont en conteneur
	$(COMPOSE) --profile bridge stop bridge

bridge-docker-logs: ## Suit les journaux du pont en conteneur
	$(COMPOSE) --profile bridge logs -f bridge

# =============================================================================
# CONSOMMATION KAFKA
# =============================================================================
kafka-consume: ## Consomme tous les topics du pipeline en direct
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(ALL_TOPICS) $(KAFKA_CONSOLE_OPTS) --consumer-property group.id=cannery-console-01

kafka-consume-cold-chain: ## Consomme cannery.cold_chain
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC_COLD_CHAIN) $(KAFKA_CONSOLE_OPTS)

kafka-consume-autoclave: ## Consomme cannery.autoclave
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC_AUTOCLAVE) $(KAFKA_CONSOLE_OPTS)

kafka-consume-production-line: ## Consomme cannery.production_line
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC_PRODUCTION) $(KAFKA_CONSOLE_OPTS)

kafka-consume-machine-vibration: ## Consomme cannery.machine_vibration
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC_VIBRATION) $(KAFKA_CONSOLE_OPTS)

# La file morte est consommee avec les en-tetes : c'est le seul endroit ou le
# motif de rejet est consultable, et c'est ce qui rend la file morte utile.
kafka-consume-dlq: ## Consomme la file morte des messages rejetes
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC_DLQ) --from-beginning --property print.key=true --property print.headers=true

kafka-groups: ## Groupes de consommateurs et retards de lecture (lag)
	$(KAFKA_CLI) kafka-consumer-groups --bootstrap-server localhost:9092 --describe

# Les quatre commandes sont ecrites en toutes lettres plutot que dans une
# boucle shell : aucune dependance a `sh`, et chaque topic reste identifiable
# dans la sortie. La somme des valeurs affichees donne le nombre de messages
# par topic (LogEndOffset - LogStartOffset, soit 0 ici en flux non compacte).
kafka-count: ## Nombre de messages par topic
	@echo "  $(TOPIC_COLD_CHAIN) :"
	@$(KAFKA_CLI) kafka-get-offsets --bootstrap-server localhost:9092 --topic $(TOPIC_COLD_CHAIN)
	@echo "  $(TOPIC_AUTOCLAVE) :"
	@$(KAFKA_CLI) kafka-get-offsets --bootstrap-server localhost:9092 --topic $(TOPIC_AUTOCLAVE)
	@echo "  $(TOPIC_PRODUCTION) :"
	@$(KAFKA_CLI) kafka-get-offsets --bootstrap-server localhost:9092 --topic $(TOPIC_PRODUCTION)
	@echo "  $(TOPIC_VIBRATION) :"
	@$(KAFKA_CLI) kafka-get-offsets --bootstrap-server localhost:9092 --topic $(TOPIC_VIBRATION)
	@echo "  $(TOPIC_DLQ) :"
	@$(KAFKA_CLI) kafka-get-offsets --bootstrap-server localhost:9092 --topic $(TOPIC_DLQ)

kafka-offsets: ## Affiche l'offset de chaque partition
	$(MAKE) --no-print-directory kafka-count

# =============================================================================
# MQTT
# =============================================================================
# `mosquitto_sub` est execute DANS le conteneur Mosquitto : inutile d'installer
# un client MQTT sur la machine hote. `-v` affiche le topic avant la charge
# utile, ce qui est indispensable pour distinguer les quatre flux.
mqtt-sub: ## Affiche les messages MQTT en direct (tous les topics cannery)
	$(COMPOSE) exec -T $(MOSQUITTO_SERVICE) mosquitto_sub -h localhost -p 1883 -t 'cannery/#' -v

mqtt-e2e: ## Verifie le flux simulateur -> MQTT -> pont, sans Kafka
	$(PYTHON) scripts/mqtt_e2e.py

# =============================================================================
# TESTS DE BOUT EN BOUT
# =============================================================================
# Scenario d'acceptation de la Semaine 1, rejouable en une commande.
smoke: infra-up ## Verifie que l'infrastructure est demarree et saine
	$(MAKE) --no-print-directory topics-list

e2e: infra-up ## Valide le flux complet [Simulateur] -> [MQTT] -> [Bridge] -> [Kafka]
	@echo ""
	@echo "[e2e] 1/4  Pont d'ingestion..."
	@$(COMPOSE) --profile bridge up -d bridge
	@echo "[e2e] 2/4  Simulateur de capteurs..."
	@$(COMPOSE) --profile sim up -d simulator
	@echo "[e2e] 3/4  Stabilisation du flux (45 s)..."
	@$(PYTHON) -c "import time; time.sleep(45)"
	@echo "[e2e] 4/4  Resultats :"
	@$(MAKE) --no-print-directory kafka-count
	@echo ""
	@echo "[e2e] Arret du simulateur et du pont. L'infrastructure reste up."
	@$(COMPOSE) --profile sim stop simulator
	@$(COMPOSE) --profile bridge stop bridge
	@echo "[e2e] Verifiez le contenu avec 'make kafka-consume-cold-chain'."

# =============================================================================
# TESTS ET NETTOYAGE
# =============================================================================
test: ## Lance la suite de tests automatises (Semaine 2)
	$(PYTHON) -m pytest tests/ -v

clean: ## Arrete les applicatifs (l'infrastructure reste demarree)
	-$(COMPOSE) --profile sim stop simulator
	-$(COMPOSE) --profile bridge stop bridge

clean-all: ## Arrete tout et supprime les volumes Kafka et Zookeeper (reinitialisation complete)
	$(DOWN)
	$(COMPOSE) down -v
