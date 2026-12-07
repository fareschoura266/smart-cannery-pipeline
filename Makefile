# =============================================================================
# Smart Cannery Pipeline — commandes d'orchestration (Semaines 1 et 2)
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
SPARK_IMAGE        := cannery-spark:3.5.3

# Topics applicatifs, regroupes ici pour eviter toute redite.
TOPIC_COLD_CHAIN   := cannery.cold_chain
TOPIC_AUTOCLAVE    := cannery.autoclave
TOPIC_PRODUCTION   := cannery.production_line
TOPIC_VIBRATION    := cannery.machine_vibration
TOPIC_DLQ          := cannery.dlq
TOPIC_ALERTS       := cannery.alerts
ALL_TOPICS         := $(TOPIC_COLD_CHAIN) $(TOPIC_AUTOCLAVE) $(TOPIC_PRODUCTION) $(TOPIC_VIBRATION) $(TOPIC_DLQ) $(TOPIC_ALERTS)

# Profil Compose de la semaine 2. Il n'est pas actif par defaut : le cluster
# Spark demande plusieurs gigaoctets, et le demarrer a chaque `docker compose up`
# de la semaine 1 serait disproportionne.
STREAMING_PROFILE  := --profile streaming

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
        kafka-consume-dlq kafka-consume-alerts \
        kafka-groups kafka-offsets kafka-count \
        mqtt-sub mqtt-e2e smoke e2e test clean clean-all \
        streaming-up streaming-down streaming-build streaming-status \
        streaming-logs postgres-logs minio-logs spark-logs \
        spark-submit spark-submit-cold-chain spark-submit-autoclave spark-submit-oee \
        spark-submit-stop spark-submit-logs streaming-full \
        postgres-query postgres-count-alerts postgres-count-oee \
        pgadmin pgadmin-logs \
        minio-list buckets spark-cluster-state \
        test-spark test-spark-selfcheck test-contract test-text \
        test-makefile test-ci \
        monitor

# =============================================================================
# AIDE
# =============================================================================
# Liste statique plutot qu'extraite par grep/awk : elle s'affiche partout, y
# compris sur un poste Windows sans outils Unix. Le risque de desynchronisation
# avec les cibles est assume a la compilation.
help:
	@echo ""
	@echo "  Smart Cannery Pipeline"
	@echo ""
	@echo "  SEMAINES 1-2 : [Simulateur] -> [Mosquitto] -> [Bridge] -> [Kafka]"
	@echo "                             -> [Spark] -> [MinIO + PostgreSQL]"
	@echo ""
	@echo "  --- SEMAINES 1-2 : FLUX COMPLET, en conteneurs ---"
	@echo "    make e2e"
	@echo ""
	@echo "  --- SEMAINES 1-2 : FLUX COMPLET, en local (4 terminaux) ---"
	@echo "    make infra-up                 1. Zookeeper + Kafka + Mosquitto + topics"
	@echo "    make sim-run                  2. Simulateur de capteurs"
	@echo "    make bridge-run               3. Pont d'ingestion"
	@echo "    make streaming-up             4. Spark + MinIO + PostgreSQL"
	@echo "    make kafka-consume            5. Verification"
	@echo ""
	@echo "  --- SEMAINES 1-2 : FLUX TEMPS REEL ---"
	@echo "    make streaming-full          Tout demarrer (infra + jobs)"
	@echo ""
	@echo "  INFRASTRUCTURE"
	@echo "    infra-up                Demarre Zookeeper, Kafka, Mosquitto et cree les topics"
	@echo "    infra-down              Arrete l'infrastructure (conserve les donnees Kafka)"
	@echo "    infra-restart           Redemarre l'infrastructure"
	@echo "    infra-status            Affiche l'etat des conteneurs"
	@echo "    infra-logs              Suit les journaux de l'infrastructure"
	@echo ""
	@echo "  INFRASTRUCTURE TEMPS REEL (profil 'streaming')"
	@echo "    streaming-up            Demarre PostgreSQL, MinIO, Spark Master et Worker"
	@echo "    streaming-down          Arrete cette infrastructure (conserve les donnees)"
	@echo "    streaming-build         Construit l'image PySpark 3.5.3"
	@echo "    streaming-status        Affiche l'etat des services temps reel"
	@echo "    streaming-logs          Suit leurs journaux"
	@echo "    spark-cluster-state     Affiche l'etat du cluster (workers, coeurs, memoire)"
	@echo ""
	@echo "  JOBS SPARK STRUCTURED STREAMING"
	@echo "    spark-submit            Demarre les trois jobs"
	@echo "    spark-submit-cold-chain Job chaine du froid  -> MinIO + PostgreSQL + alertes"
	@echo "    spark-submit-autoclave  Job autoclave        -> MinIO + PostgreSQL + alertes"
	@echo "    spark-submit-oee        Job TRS / OEE        -> PostgreSQL"
	@echo "    spark-submit-stop       Arrete les trois jobs"
	@echo "    spark-submit-logs       Suit leurs journaux"
	@echo ""
	@echo "  DONNEES TEMPS REEL"
	@echo "    postgres-query          Ouvre psql sur la base cannery"
	@echo "    pgadmin                  Ouvre pgAdmin dans le navigateur (http://127.0.0.1:5080)"
	@echo "    postgres-count-alerts   Nombre d'alertes enregistrees"
	@echo "    postgres-count-oee      Nombre de fenetres de TRS calculees"
	@echo "    postgres-logs           Suit les journaux PostgreSQL"
	@echo "    minio-list              Liste le contenu des buckets"
	@echo "    buckets                 Liste les buckets du data lake"
	@echo "    minio-logs              Suit les journaux MinIO"
	@echo ""
	@echo "  TESTS"
	@echo "    test                    Regles metier + formules TRS (rapide, sans Docker)"
	@echo "    test-spark              Pipeline Spark complet sur donnees statiques"
	@echo "    test-spark-selfcheck    Coherence des schemas et importabilite des jobs"
	@echo "    test-contract           Coherence dictionnaire / code"
	@echo "    test-text               Integrite des caracteres des sources"
	@echo "    test-makefile           Coherence des cibles du Makefile"
	@echo "    test-ci                 Structure du workflow CI"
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

# `print.headers` restitue l'en-tete `rejected-reason` que le pont joint a chaque
# message de file morte (dictionnaire v1.0.0, §6.2). C'est cet en-tete, et non
# le contenu, qui identifie la cause du rejet.
kafka-consume-alerts: ## Consomme les alertes temps reel produites par la semaine 2
	$(KAFKA_CLI) kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC_ALERTS) --from-beginning --property print.key=true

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
# `test` ne lance que les tests **sans PySpark** : les regles metier et les
# formules de TRS. C'est deliberement rapide et sans dependance, pour que le
# developpeur lance `test` a chaque modification. Les tests qui exigent le
# moteur Spark sont separes dans `test-spark`, qui doit s'executer dans l'image.
test: ## Lance les tests sans PySpark : regles d'alertes et formules de TRS
	$(PYTHON) -m pytest tests/ -v

test-contract: ## Verifie que le dictionnaire de donnees et le code coincident
	$(PYTHON) scripts/check_contract_consistency.py

test-text: ## Detecte les caracteres etrus et les mots colles dans les sources
	$(PYTHON) scripts/check_text_integrity.py streaming tests warehouse docs scripts simulator ingestion mqtt Makefile docker-compose.yml .github

test-makefile: ## Verifie la coherence des cibles du Makefile
	$(PYTHON) scripts/check_makefile_targets.py

test-ci: ## Verifie la structure du workflow CI
	$(PYTHON) scripts/check_ci_structure.py

# Les deux scripts suivants s'executent DANS l'image Spark : ils ont besoin de
# PySpark, que l'image de developpement ne contient pas. Le `docker run` monte
# le depot en lecture seule, ce qui garantit que l'image teste est exactement
# celle qui sera deployee.
test-spark-selfcheck: ## Coherence des schemas Spark et importabilite des jobs (dans l'image)
	docker run --rm $(SPARK_IMAGE) python -m streaming.tools.selfcheck

test-spark: ## Pipeline Spark complet sur donnees statiques (dans l'image)
	docker run --rm $(SPARK_IMAGE) python -m streaming.tools.pipeline_selftest

# =============================================================================
# INFRASTRUCTURE TEMPS REEL — Spark, MinIO, PostgreSQL
# =============================================================================
streaming-build: ## Construit l'image PySpark 3.5.3 (Spark verifie par SHA-512)
	docker build -f streaming/Dockerfile -t $(SPARK_IMAGE) .

streaming-up: ## Demarre PostgreSQL, MinIO, Spark Master et Spark Worker
	@$(COMPOSE) $(STREAMING_PROFILE) up -d --wait postgres minio minio-init spark-master spark-worker

streaming-down: ## Arrete l'infrastructure temps reel (conserve les donnees)
	@$(COMPOSE) $(STREAMING_PROFILE) down

streaming-status: ## Affiche l'etat des services temps reel
	@$(COMPOSE) $(STREAMING_PROFILE) ps

streaming-logs: ## Suit les journaux de l'infrastructure temps reel
	@$(COMPOSE) $(STREAMING_PROFILE) logs -f --tail=100 postgres minio spark-master spark-worker

postgres-logs: ## Suit les journaux PostgreSQL
	@$(COMPOSE) $(STREAMING_PROFILE) logs -f --tail=100 postgres

minio-logs: ## Suit les journaux MinIO
	@$(COMPOSE) $(STREAMING_PROFILE) logs -f --tail=100 minio

spark-logs: ## Suit les journaux du Master et du Worker Spark
	@$(COMPOSE) $(STREAMING_PROFILE) logs -f --tail=100 spark-master spark-worker

# --- Verification du cluster Spark -------------------------------------------
# `nc -z localhost 7077` ne prouve **rien** ici : le Master lie sa socket RPC a
# l'hote qu'on lui passe en `--host`, pas a `localhost`. Seule l'API JSON du
# Master repond a la bonne question — « y a-t-il un worker enregistre ? » — et un
# Master sans worker est sain alors qu'aucun job ne peut s'executer.
spark-cluster-state: ## Affiche l'etat du cluster Spark (workers, coeurs, memoire)
	docker run --rm --network cannery-net $(SPARK_IMAGE) python -c "import json,urllib.request; d=json.load(urllib.request.urlopen('http://spark-master:8080/json/',timeout=15)); w=d.get('workers',[]); print('Master  :', d.get('url')); print('Workers :', len(w)); [print('  -', x['id'][:14], x['state'], 'cores='+str(x.get('cores')), 'mem='+str(x.get('memory'))+'Mo') for x in w]; print('Total   :', sum(x.get('cores',0) for x in w), 'coeurs,', sum(int(x.get('memory',0)) for x in w), 'Mo'); print('STATUT  :', 'OPERATIONNEL' if w else 'AUCUN WORKER - aucun job ne peut tourner')"

# --- Donnees ------------------------------------------------------------------
# `psql` est execute DANS le conteneur : inutile d'installer un client sur la
# machine hote. Le conteneur etant en lecture seule sur ses donnees, les
# requetes de lecture ne peuvent pas modifier le schema par inadvertance.
postgres-query: ## Ouvre psql sur la base cannery (Ctrl+D pour quitter)
	@$(COMPOSE) $(STREAMING_PROFILE) exec postgres psql -U cannery -d cannery

postgres-count-alerts: ## Nombre d'alertes enregistrees, par gravite
	@$(COMPOSE) $(STREAMING_PROFILE) exec -T postgres psql -U cannery -d cannery -c "SELECT severity, count(*) AS alertes FROM cannery.alerts_log GROUP BY severity ORDER BY severity;"

postgres-count-oee: ## Nombre de fenetres de TRS calculees, par classement
	@$(COMPOSE) $(STREAMING_PROFILE) exec -T postgres psql -U cannery -d cannery -c "SELECT classification, count(*) AS fenetres, round(avg(oee)::numeric, 4) AS trs_moyen FROM cannery.realtime_oee GROUP BY classification ORDER BY classification;"

monitor: ## Affiche les compteurs de toutes les tables temps reel
	@$(COMPOSE) $(STREAMING_PROFILE) exec -T postgres psql -U cannery -d cannery -c "\
	SELECT 'cold_chain' AS t, COUNT(*) FROM cannery.realtime_cold_chain \
	UNION ALL SELECT 'autoclave', COUNT(*) FROM cannery.realtime_autoclave \
	UNION ALL SELECT 'oee', COUNT(*) FROM cannery.realtime_oee \
	UNION ALL SELECT 'vibration', COUNT(*) FROM cannery.realtime_vibration \
	UNION ALL SELECT 'alerts', COUNT(*) FROM cannery.alerts_log;"

# --- pgAdmin ------------------------------------------------------------------
# L'outil est demarre dans son propre conteneur, sur le **meme** reseau que
# PostgreSQL (`cannery-net`). C'est la condition de toute la chose : le DNS
# interne de Docker ne resout `cannery-postgres` que pour un conteneur attache a
# ce reseau, et un conteneur sur un autre pont n'a aucun moyen de le joindre —
# `host.docker.internal` n'existe que sur Docker Desktop et ne fait que contourner
# le probleme.
pgadmin: ## Demarre pgAdmin et ouvre le navigateur sur http://127.0.0.1:5080
	@$(COMPOSE) $(STREAMING_PROFILE) up -d --wait pgadmin
	@echo ""
	@echo "  Connexion : admin@cannery.example / CanneryPg2026"
	@echo "  Serveur a ajouter dans pgAdmin :"
	@echo "    Host      : cannery-postgres"
	@echo "    Port      : 5432"
	@echo "    Database  : cannery"
	@echo "    Username  : cannery"
	@echo "    Password  : cannery"
	@$(MAKE) --no-print-directory pgadmin-logs

pgadmin-logs: ## Suit les journaux de pgAdmin
	@$(COMPOSE) $(STREAMING_PROFILE) logs -f --tail=40 pgadmin

minio-list: ## Liste le contenu des buckets du data lake
	@$(COMPOSE) $(STREAMING_PROFILE) run --rm --entrypoint /bin/sh minio-init -c "mc alias set c http://minio:9000 canneryadmin cannerysecret123 >/dev/null 2>&1 && mc ls --recursive c/lakehouse"

buckets: ## Liste les buckets du data lake
	@$(COMPOSE) $(STREAMING_PROFILE) run --rm --entrypoint /bin/sh minio-init -c "mc alias set c http://minio:9000 canneryadmin cannerysecret123 >/dev/null 2>&1 && mc ls c/"

# =============================================================================
# JOBS SPARK STRUCTURED STREAMING
# =============================================================================
# Les jobs sont des services Compose a part entiere, et non des commandes
# `docker compose run` : chacun tourne en permanence, lit son topic, et possede
# son checkpoint. Les arreter puis les relancer reprend exactement ou ils en
# etaient — c'est la raison d'etre du checkpoint S3A.
spark-submit-cold-chain: ## Demarre le job chaine du froid (MinIO + PostgreSQL + alertes)
	@$(COMPOSE) $(STREAMING_PROFILE) up -d --wait spark-submit-cold-chain
	@$(MAKE) --no-print-directory spark-submit-logs

spark-submit-autoclave: ## Demarre le job autoclave (MinIO + PostgreSQL + alertes)
	@$(COMPOSE) $(STREAMING_PROFILE) up -d --wait spark-submit-autoclave
	@$(MAKE) --no-print-directory spark-submit-logs

spark-submit-oee: ## Demarre le job TRS / OEE (PostgreSQL)
	@$(COMPOSE) $(STREAMING_PROFILE) up -d --wait spark-submit-oee
	@$(MAKE) --no-print-directory spark-submit-logs

spark-submit: ## Demarre les trois jobs de streaming
	@$(COMPOSE) $(STREAMING_PROFILE) up -d --wait spark-submit-cold-chain spark-submit-autoclave spark-submit-oee
	@echo ""
	@echo "  Trois jobs demarres. Les agregats apparaitront dans PostgreSQL"
	@echo "  apres la premiere fenetre closee (5 minutes par defaut)."
	@$(MAKE) --no-print-directory spark-submit-logs

spark-submit-stop: ## Arrete les trois jobs (les checkpoints sont conserves)
	-$(COMPOSE) $(STREAMING_PROFILE) stop spark-submit-cold-chain spark-submit-autoclave spark-submit-oee

spark-submit-logs: ## Suit les journaux des trois jobs
	@$(COMPOSE) $(STREAMING_PROFILE) logs -f --tail=80 spark-submit-cold-chain spark-submit-autoclave spark-submit-oee

# --- Scenario complet --------------------------------------------------------
# Enchaine les etapes dans l'ordre : un job demarre avant Kafka n'a rien a
# consommer, et un job demarre avant PostgreSQL echoue sur sa premiere ecriture
# — avec un `restart: unless-stopped`, il bouclerait en attendant.
streaming-full: streaming-up ## Demarre toute la chaine temps reel (infra + 3 jobs)
	@$(MAKE) --no-print-directory spark-submit
	@echo ""
	@echo "  Verifiez les agregats avec 'make postgres-count-oee'."
	@echo "  Verifiez les alertes avec 'make kafka-consume-alerts'."

clean: ## Arrete les applicatifs (l'infrastructure reste demarree)
	-$(COMPOSE) --profile sim stop simulator
	-$(COMPOSE) --profile bridge stop bridge
	-$(COMPOSE) $(STREAMING_PROFILE) stop spark-submit-cold-chain spark-submit-autoclave spark-submit-oee

clean-all: ## Arrete tout et supprime les volumes (reinitialisation complete)
	$(DOWN)
	$(COMPOSE) $(STREAMING_PROFILE) down -v
