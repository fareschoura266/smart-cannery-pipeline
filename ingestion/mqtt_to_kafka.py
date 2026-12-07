#!/usr/bin/env python3
"""Pont d'ingestion MQTT -> Kafka - Smart Cannery Pipeline (Semaine 1).

    Mosquitto (cannery/#)  ->  validation  ->  Kafka (cannery.*)

Principe directeur : **le pont est transparent**. Il reemet la charge utile
MQTT recue, octet pour octet, dans la valeur du record Kafka. Il n'ajoute, ne
renomme et ne reordonne aucun champ metier : la provenance voyage dans les
en-tetes Kafka, jamais dans le corps du message. Cette separation garantit que
le dictionnaire de donnees reste la source de vérité unique, valable pour le
producteur comme pour tous les consommateurs en aval.

Trois exigences structurent l'implementation :

1. **Never lose a message, never crash on a bad one.** Une donnee corrompue est
    rejetee vers une file morte (`cannery.dlq`) avec un motif explicite, l'ingestion
    se poursuit. Un message valide ne doit jamais etre perdu pour une raison
    evitable.

2. **Decouplage des debit aval.** Le rappel MQTT ne bloque jamais sur Kafka : un
    producteur lent ne doit pas faire expirer le keepalive de la connexion au
    broker. Une file d'attente bornee et un thread d'envoi dedie decouplent les
    deux_systemes et transforment une backpressure en une latence controllee.

3. **Reconnexion sans intervention.** Cote MQTT, `connect_async` + `loop_start`
    laissent paho gerer la reconnexion avec back-off. Cote Kafka, l'idempotence
    et la file interne de librdkafka absorbent les coupures broker : le pont
    survit a un redemarrage de Mosquitto comme de Kafka.

Configuration : exclusivement par variables d'environnement (12-factor), ce
qui rend le meme binaire utilisable en local, en conteneur et en Kubernetes.

Usage :

    MQTT_HOST=localhost KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python mqtt_to_kafka.py
    python mqtt_to_kafka.py --dry-run          # valide sans Kafka
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import queue
import signal
import sys
import threading
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Sequence

import paho.mqtt.client as mqtt
from confluent_kafka import KafkaError, Producer

LOGGER = logging.getLogger("bridge")

BRIDGE_ID = "mqtt-to-kafka/1.0.0"

#: Champs d'enveloppe obligatoires (dictionnaire de donnees, §3).
REQUIRED_ENVELOPE_FIELDS: tuple[str, ...] = (
    "schema_version",
    "message_id",
    "timestamp",
    "sensor_type",
    "sensor_id",
    "location",
    "payload",
    "quality",
)

#: Familles de capteurs reconnues. Une autre valeur est un defaut de
#: donnees, pas une evolution du schema : le message part en file morte
#: plutot que d'etre accepte silencieusement par un topic inattendu.
KNOWN_SENSOR_TYPES = frozenset(
    {"cold_chain", "autoclave", "production_line", "machine_vibration"}
)

#: Delai maximal d'attente de la premiere connexion MQTT, en secondes.
FIRST_CONNECT_TIMEOUT = 30.0

# Suffix unique pour le client_id (hostname + PID) — evite les conflits
# si plusieurs instances du pont demarrent sans MQTT_CLIENT_ID defini.
import socket, os
_UNIQUE_CLIENT_SUFFIX = f"{socket.gethostname()}-{os.getpid()}"


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
def _env_str(name: str, default: str) -> str:
    return os.getenv(name, default)


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"variable d'environnement {name} : '{raw}' n'est pas un entier") from exc


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"variable d'environnement {name} : '{raw}' n'est pas un nombre") from exc


@dataclass(frozen=True)
class BridgeConfig:
    """Configuration du pont, entierement issue de l'environnement.

    Les valeurs par defaut correspondent a l'execution en local avec
    `docker compose up` (ports publies sur l'hote). En conteneurisation,
    `docker-compose.yml` surcharge `MQTT_HOST` et `KAFKA_BOOTSTRAP_SERVERS`
    avec les noms de service du reseau `cannery-net`.
    """

    # --- MQTT ---
    mqtt_host: str = field(default_factory=lambda: _env_str("MQTT_HOST", "localhost"))
    mqtt_port: int = field(default_factory=lambda: _env_int("MQTT_PORT", 1883))
    mqtt_client_id: str = field(default_factory=lambda: _env_str("MQTT_CLIENT_ID", f"cannery-bridge-{_UNIQUE_CLIENT_SUFFIX}"))
    mqtt_topic_filter: str = field(default_factory=lambda: _env_str("MQTT_TOPIC_FILTER", "cannery/#"))
    mqtt_qos: int = field(default_factory=lambda: _env_int("MQTT_QOS", 1))
    mqtt_keepalive: int = field(default_factory=lambda: _env_int("MQTT_KEEPALIVE", 60))
    mqtt_username: str | None = field(default_factory=lambda: os.getenv("MQTT_USERNAME") or None)
    mqtt_password: str | None = field(default_factory=lambda: os.getenv("MQTT_PASSWORD") or None)
    mqtt_reconnect_min_delay: int = field(default_factory=lambda: _env_int("MQTT_RECONNECT_MIN_DELAY", 1))
    mqtt_reconnect_max_delay: int = field(default_factory=lambda: _env_int("MQTT_RECONNECT_MAX_DELAY", 60))

    # --- Kafka ---
    kafka_bootstrap_servers: str = field(
        default_factory=lambda: _env_str("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    kafka_client_id: str = field(default_factory=lambda: _env_str("KAFKA_CLIENT_ID", f"cannery-bridge-{_UNIQUE_CLIENT_SUFFIX}"))
    kafka_topic_prefix: str = field(default_factory=lambda: _env_str("KAFKA_TOPIC_PREFIX", "cannery"))
    kafka_dlq_topic: str = field(default_factory=lambda: _env_str("KAFKA_DLQ_TOPIC", "cannery.dlq"))
    kafka_acks: str = field(default_factory=lambda: _env_str("KAFKA_ACKS", "all"))
    kafka_compression: str = field(default_factory=lambda: _env_str("KAFKA_COMPRESSION", "lz4"))
    kafka_linger_ms: int = field(default_factory=lambda: _env_int("KAFKA_LINGER_MS", 20))
    kafka_outbox_size: int = field(default_factory=lambda: _env_int("KAFKA_OUTBOX_SIZE", 100000))
    kafka_outbox_timeout: float = field(default_factory=lambda: _env_float("KAFKA_OUTBOX_TIMEOUT", 30.0))

    # --- Pilotage ---
    stats_interval: float = field(default_factory=lambda: _env_float("BRIDGE_STATS_INTERVAL", 30.0))
    log_level: str = field(default_factory=lambda: _env_str("BRIDGE_LOG_LEVEL", "INFO"))

    def kafka_topic_for(self, mqtt_topic: str) -> str:
        """Deduit le topic Kafka correspondant d'un topic MQTT.

        Regle du dictionnaire de donnees (§5.2) :
        ``cannery/<sensor_type>`` devient ``cannery.<sensor_type>``.

        :raises ValueError: si le topic ne suit pas le prefixe attendu, ou si
            il comporte un niveau vide (`cannery/`), qui n'a aucune
            correspondance et produirait un topic Kafka sans nom exploitable.
        """
        parts = mqtt_topic.split("/")
        if len(parts) < 2 or parts[0] != self.kafka_topic_prefix or not all(parts[1:]):
            raise ValueError(
                f"topic MQTT '{mqtt_topic}' hors prefixe '{self.kafka_topic_prefix}/' : "
                "aucune correspondance Kafka definie"
            )
        return ".".join([self.kafka_topic_prefix, *parts[1:]])


# ---------------------------------------------------------------------------
# Statistiques
# ---------------------------------------------------------------------------
class Stats:
    """Compteurs d'activite du pont, partages entre les threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counters: dict[str, int] = {
            "received": 0, "forwarded": 0, "delivered": 0,
            "delivery_failed": 0, "rejected": 0, "dropped": 0,
            "sender_restarts": 0,
        }
        self._started_at = time.monotonic()

    def increment(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counters[name] = self._counters.get(name, 0) + amount

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counters)

    def uptime_seconds(self) -> float:
        return time.monotonic() - self._started_at


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------
def validate_envelope(document: Any) -> list[str]:
    """Verifie la structure d'un message et renvoie la liste des anomalies.

    La validation est volontairement **structurelle et non semantique** : elle
    verifie que le message respecte le contrat de forme du dictionnaire de
    donnees, sans se prononcer sur la plausibilite metrologique des valeurs.
    Les regles metier (monotonie des compteurs, coherence de phase d'autoclave)
    relevent de la Semaine 2 et ne doivent pas bloquer l'ingestion brute.

    :return: une liste vide si le message est valide, sinon un libelle par
        anomalie detectee.
    """
    if not isinstance(document, dict):
        return [f"la racine du document JSON est un {type(document).__name__}, pas un objet"]

    errors: list[str] = []
    missing = [field for field in REQUIRED_ENVELOPE_FIELDS if field not in document]
    if missing:
        errors.append(f"champs d'enveloppe manquants : {', '.join(missing)}")

    if not isinstance(document.get("payload"), dict):
        errors.append("le champ 'payload' est absent ou n'est pas un objet")

    quality = document.get("quality")
    if not isinstance(quality, dict):
        errors.append("le champ 'quality' est absent ou n'est pas un objet")
    else:
        if quality.get("status") not in ("OK", "WARNING", "CRITICAL"):
            errors.append(f"statut de quality invalide : {quality.get('status')!r}")
        if not isinstance(quality.get("anomaly"), bool):
            errors.append("le champ 'quality.anomaly' doit etre un booleen")

    sensor_type = document.get("sensor_type")
    if sensor_type not in KNOWN_SENSOR_TYPES:
        errors.append(
            f"sensor_type inconnu : {sensor_type!r} "
            f"(connus : {', '.join(sorted(KNOWN_SENSOR_TYPES))})"
        )

    sensor_id = document.get("sensor_id")
    if not isinstance(sensor_id, str) or not sensor_id:
        # Le sensor_id est la cle de partition Kafka : sans elle, l'ordre des
        # messages par equipement n'est plus garanti.
        errors.append("le champ 'sensor_id' est absent ou vide")

    return errors


# ---------------------------------------------------------------------------
# Producteur Kafka
# ---------------------------------------------------------------------------
@dataclass
class OutboxItem:
    """Message en attente d'envoi vers Kafka."""

    topic: str
    key: bytes | None
    value: bytes
    headers: list[tuple[str, str]]
    source_topic: str


class KafkaPublisher:
    """File d'attente bornee et thread d'envoi vers Kafka.

    Le rappel MQTT n'ecrit jamais directement dans le producteur librdkafka :

    1. il depose le message dans `self._outbox` (file bornee, non bloquante
        avec delai maximal) ;
    2. le thread `_run` draine cette file et appelle `produce()`.

    Ce decouplage transforme une eventuelle saturation de Kafka en une
    **latence** bornee, jamais en une perte. C'est la difference entre un pont
    qui resiste a un incident de quelques secondes et un pont qui perd des
    telemetries — inacceptable sur un flux dont la valeur est la tracabilite.
    """

    def __init__(self, config: BridgeConfig, stats: Stats) -> None:
        self._config = config
        self._stats = stats
        self._outbox: queue.Queue[OutboxItem] = queue.Queue(maxsize=config.kafka_outbox_size)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

        self._producer = Producer(
            {
                "bootstrap.servers": config.kafka_bootstrap_servers,
                "client.id": config.kafka_client_id,
                "acks": config.kafka_acks,
                # L'idempotence garantit qu'une reprise apres incident ne
                # produit pas de doublon cote broker. Elle impose `acks=all`
                # et au plus 5 requetes en vol par connexion, que librdkafka
                # applique automatiquement.
                "enable.idempotence": True,
                "compression.type": config.kafka_compression,
                # Regroupement : 20 ms de latence ajoutee pour un gain de debit
                # considerable sur un flux de petit volume comme celui-ci.
                "linger.ms": config.kafka_linger_ms,
                "batch.size": 65536,
                "queue.buffering.max.messages": 200000,
                "queue.buffering.max.kbytes": 1048576,
                "delivery.timeout.ms": 120000,
                "request.timeout.ms": 30000,
                "socket.keepalive.enable": True,
                "reconnect.backoff.ms": 100,
                "reconnect.backoff.max.ms": 10000,
                "log.connection.close": False,
                # Notification d'etat du broker : invaluable pour distinguer
                # "Kafka indisponible" d'un probleme de donnees dans les logs.
                "error_cb": self._on_broker_error,
            }
        )

    # -- Raccourcis de configuration -----------------------------------------
    def _on_broker_error(self, error) -> None:
        """Rappelle par librdkafka lors d'un incident de connexion broker."""
        if error.code() == KafkaError._ALL_BROKERS_DOWN:
            LOGGER.error("Kafka injoignable sur %s : nouvel essai en cours",
                         self._config.kafka_bootstrap_servers)
        else:
            LOGGER.error("Incident Kafka : %s", error)

    def _on_delivery(self, error, message) -> None:
        """Rappelle par librdkafka a chaque accuse de reception du broker."""
        if error is None:
            self._stats.increment("delivered")
            LOGGER.debug(
                "Record livre : topic=%s partition=%d offset=%d",
                message.topic(), message.partition(), message.offset(),
            )
        else:
            self._stats.increment("delivery_failed")
            # ⚠️ `error` peut ne pas avoir d'attribut `topic` selon le type d'erreur.
            # On utilise `message.topic()` qui est toujours disponible.
            LOGGER.warning(
                "Echec de livraison sur %s : %s",
                message.topic() if message else "?", error.str()
            )

    # -- Cycle de vie ---------------------------------------------------------
    def start(self) -> None:
        """Demarre le thread d'envoi et son gardien."""
        self._thread = threading.Thread(target=self._run, name="kafka-sender", daemon=True)
        self._thread.start()
        self._thread_guard = threading.Thread(target=self._guard_sender, name="kafka-sender-guard", daemon=True)
        self._thread_guard.start()
        LOGGER.info(
            "Producteur Kafka demarre (thread + gardien) : brokers=%s, prefixe topic=%s, file=%d messages",
            self._config.kafka_bootstrap_servers, self._config.kafka_topic_prefix,
            self._config.kafka_outbox_size,
        )

    def _run(self) -> None:
        """Boucle du thread d'envoi, PROTÉGÉE par try/except global."""
        try:
            self._run_inner()
        except Exception as exc:
            LOGGER.critical(
                "Thread sender Kafka CRASH : %s\n%s",
                exc, traceback.format_exc()
            )
            raise  # Re-raise pour que le thread meure et soit redémarré par le gardien

    def _run_inner(self) -> None:
        """Logique interne du thread d'envoi (extraite pour try/except global)."""
        while not self._stop_event.is_set() or not self._outbox.empty():
            try:
                item = self._outbox.get(timeout=0.2)
            except queue.Empty:
                # `poll` sert les rappels de livraison : sans cet appel, aucune
                # accuse de reception n'est traitee et le compteur `delivered`
                # resterait a zero.
                self._producer.poll(0)
                continue

            try:
                if self._send(item):
                    self._stats.increment("forwarded")
                else:
                    self._stats.increment("dropped")
                    LOGGER.error("Message abandonne sur %s (file interne Kafka saturee)",
                                 item.topic)
            finally:
                self._outbox.task_done()

        # Attente de la fin des livraisons en cours avant de quitter : c'est ce
        # qui garantit qu'un arret du pont ne perd pas les messages deja
        # acceptes par Kafka.
        remaining = self._producer.flush(self._config.kafka_outbox_timeout)
        if remaining:
            LOGGER.error("%d messages non livres lors de l'arret du pont", remaining)

    def _guard_sender(self) -> None:
        """Surveille le thread sender et le redémarre s'il meurt."""
        delay = 1.0
        while not self._stop_event.is_set():
            time.sleep(2.0)
            if self._thread is not None and not self._thread.is_alive():
                self._stats.increment("sender_restarts")
                LOGGER.error("Thread sender Kafka MORT — relance dans %.0fs", delay)
                time.sleep(delay)
                if self._stop_event.is_set():
                    break
                self._thread = threading.Thread(target=self._run, name="kafka-sender", daemon=True)
                self._thread.start()
                LOGGER.info("Thread sender Kafka redemarre")
                delay = min(delay * 2, 60.0)
            else:
                delay = 1.0

    def publish(self, topic: str, key: bytes | None, value: bytes,
                headers: list[tuple[str, str]], source_topic: str) -> bool:
        """Depose un message dans la file d'envoi.

        :return: `True` si le message a ete accepte, `False` si la file est
            saturee (le message est alors **perdu** et compte comme tel, ce qui
            doit rester visible dans les statistiques).
        """
        item = OutboxItem(topic=topic, key=key, value=value, headers=headers,
                          source_topic=source_topic)
        try:
            self._outbox.put_nowait(item)
            return True
        except queue.Full:
            # Le seuil d'alarme : la file est pleine, donc Kafka ne suit plus.
            # On prefere.dropper un message et le rendre visible plutot que de
            # bloquer le thread réseau MQTT, dont la desactivation provoquerait
            # la perte de bien plus nombreux messages.
            self._stats.increment("dropped")
            LOGGER.error(
                "File d'envoi Kafka saturee (%d messages) : message de %s abandonne. "
                "Augmenter KAFKA_OUTBOX_SIZE ou reduire la charge amont.",
                self._config.kafka_outbox_size, source_topic,
            )
            return False

    def _send(self, item: OutboxItem) -> bool:
        """Depose un message dans la file interne de librdkafka.

        `produce` leve `BufferError` lorsque la file interne du client est
        saturee. Ce n'est pas une erreur : on purge les accusés de livraison
        pour liberer de la place et on retente, jusqu'a expiration du delai
        passe en configuration.
        """
        deadline = time.monotonic() + self._config.kafka_outbox_timeout
        while not self._stop_event.is_set():
            try:
                self._producer.produce(
                    topic=item.topic,
                    key=item.key,
                    value=item.value,
                    headers=item.headers,
                    on_delivery=self._on_delivery,
                )
                return True
            except BufferError:
                if time.monotonic() >= deadline:
                    return False
                # La purge rend la main a librdkafka, qui traite ses accusés
                # de livraison et libere de la place dans la file.
                self._producer.poll(0.1)
            except Exception as exc:
                LOGGER.error("Erreur produce() sur %s : %s\n%s",
                            item.topic, exc, traceback.format_exc())
                raise
        return False

    def stop(self, timeout: float = 15.0) -> None:
        """Arrete le thread d'envoi apres avoir vide la file."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    # -- Proprietes d'etat ----------------------------------------------------
    @property
    def outbox_size(self) -> int:
        return self._outbox.qsize()

    @property
    def outbox_capacity(self) -> int:
        return self._config.kafka_outbox_size

    @property
    def sender_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()


# ---------------------------------------------------------------------------
# Pont MQTT
# ---------------------------------------------------------------------------
class MqttToKafkaBridge:
    """Souscrit a MQTT, valide, et reachemine vers Kafka."""

    def __init__(self, config: BridgeConfig, stats: Stats) -> None:
        self._config = config
        self._stats = stats
        self._connected = threading.Event()
        self._stop = threading.Event()
        self._publisher = KafkaPublisher(config, stats)

    def request_stop(self) -> None:
        """Demande l'arret du pont depuis un gestionnaire de signal."""
        self._stop.set()

    # -- Validation et routage ------------------------------------------------
    def _route_to_dlq(self, source_topic: str, value: bytes, reason: str) -> None:
        """Achemine un message rejete vers la file morte, sans jamais bloquer."""
        LOGGER.warning("Message rejete depuis '%s' -> %s : %s",
                       source_topic, self._config.kafka_dlq_topic, reason)
        self._stats.increment("rejected")
        # La file morte est alimentee en `best effort` : un second defaut
        # d'ingestion ne doit pas pouvoir bloquer l'ingestion principale.
        self._publisher.publish(
            topic=self._config.kafka_dlq_topic,
            key=source_topic.encode("utf-8"),
            value=value,
            headers=[
                ("mqtt-topic", source_topic),
                ("bridge", BRIDGE_ID),
                ("bridge-timestamp", _utc_now_iso()),
                ("rejected-reason", reason),
            ],
            source_topic=source_topic,
        )

    def on_message(self, client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
        """Rappel paho : traite un message recu sur `cannery/#`."""
        self._stats.increment("received")
        source_topic = message.topic
        payload = message.payload

        if not payload:
            self._route_to_dlq(source_topic, b"", "payload vide")
            return

        # --- Validation structurelle -----------------------------------------
        try:
            text = payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            self._route_to_dlq(source_topic, payload, f"payload non decodable en UTF-8 : {exc}")
            return

        try:
            document = json.loads(text)
        except json.JSONDecodeError as exc:
            self._route_to_dlq(source_topic, payload, f"JSON invalide : {exc}")
            return

        errors = validate_envelope(document)
        if errors:
            self._route_to_dlq(source_topic, payload, "; ".join(errors))
            return

        # --- Resolution du topic Kafka ---------------------------------------
        try:
            kafka_topic = self._config.kafka_topic_for(source_topic)
        except ValueError as exc:
            self._route_to_dlq(source_topic, payload, str(exc))
            return

        # --- Reemission ------------------------------------------------------
        # `payload` et non `text` : la valeur Kafka est donc strictement
        # identique a ce que le capteur a publie, octet pour octet.
        self._publisher.publish(
            topic=kafka_topic,
            key=str(document["sensor_id"]).encode("utf-8"),
            value=payload,
            headers=[
                ("mqtt-topic", source_topic),
                ("mqtt-qos", str(message.qos)),
                ("bridge", BRIDGE_ID),
                ("bridge-timestamp", _utc_now_iso()),
            ],
            source_topic=source_topic,
        )

    # -- Cycle de vie ---------------------------------------------------------
    def _create_client(self) -> mqtt.Client:
        """Construit le client paho et ses rappels."""
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=self._config.mqtt_client_id,
            clean_session=True,
            protocol=mqtt.MQTTv311,
            reconnect_on_failure=True,
        )
        if self._config.mqtt_username:
            client.username_pw_set(self._config.mqtt_username, self._config.mqtt_password)
        client.reconnect_delay_set(
            min_delay=self._config.mqtt_reconnect_min_delay,
            max_delay=self._config.mqtt_reconnect_max_delay,
        )
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self.on_message
        return client

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        """Abonne aux topics a chaque connexion : indispensable apres reconnexion.

        La session etant propre, toute reconnexion repart d'un etat vierge : la
        souscription doit imperativement etre refaite ici, sinon le pont
        resterait connecte mais ne recevrait plus rien, silencieusement.
        """
        if reason_code != 0:
            LOGGER.error("Connexion MQTT refusee par le broker : %s", reason_code)
            return
        self._connected.set()
        client.subscribe(self._config.mqtt_topic_filter, qos=self._config.mqtt_qos)
        LOGGER.info(
            "Connecte a %s:%d - abonnement '%s' (QoS %d)",
            self._config.mqtt_host, self._config.mqtt_port,
            self._config.mqtt_topic_filter, self._config.mqtt_qos,
        )

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties) -> None:
        """Signale la coupure et laisse paho reconnecter."""
        self._connected.clear()
        if reason_code != 0:
            LOGGER.warning(
                "Deconnexion MQTT (%s) depuis %s - reconnexion automatique en cours...",
                reason_code, self._config.mqtt_host,
            )

    def run_forever(self, dry_run: bool = False) -> None:
        """Boucle principale, jusqu'a l'arret du processus.

        :param dry_run: valide les messages et les ecrit sur stdout au lieu de
            les produire vers Kafka. Sert a controler le contrat de donnees sans
            dependre de la disponibilite du cluster.
        """
        if dry_run:
            # Le producteur n'est demarre qu'en mode reel : en mode `dry_run`,
            # aucun acces a Kafka n'est tente.
            self._publisher = _NullPublisher()
        else:
            self._publisher.start()

        client = self._create_client()

        try:
            client.connect_async(
                self._config.mqtt_host, self._config.mqtt_port,
                keepalive=self._config.mqtt_keepalive,
            )
            client.loop_start()
        except OSError as exc:
            # Connexion initiale impossible : paho continue de reessayer en
            # arriere-plan, le pont demarre malgre tout.
            LOGGER.error("Connexion MQTT impossible (%s) : reconnexion automatique en cours", exc)
            try:
                client.loop_start()
            except RuntimeError:
                pass

        deadline = time.monotonic() + FIRST_CONNECT_TIMEOUT
        while time.monotonic() < deadline and not self._connected.is_set():
            if client.is_connected():
                break
            time.sleep(0.5)
        if not self._connected.is_set():
            LOGGER.warning(
                "Broker MQTT (%s:%d) injoignable apres %ds — le pont demarre malgre tout",
                self._config.mqtt_host, self._config.mqtt_port, FIRST_CONNECT_TIMEOUT,
            )

        # --- Boucle de supervision -------------------------------------------
        # Surveille l'arret demande par signal sans lever d'exception depuis le
        # gestionnaire : lever KeyboardInterrupt interromprait le bloc `finally`
        # lui-meme, et la sequence de fermeture (deconnexion, vidage des files
        # Kafka) serait interrompue, donc des messages deja acceptes seraient
        # perdus. Un drapeau explicite rend la fermeture deterministe.
        next_stats = time.monotonic() + self._config.stats_interval
        try:
            while not self._stop.is_set():
                time.sleep(0.5)
                if time.monotonic() >= next_stats:
                    self._log_stats()
                    next_stats = time.monotonic() + self._config.stats_interval
        except KeyboardInterrupt:
            LOGGER.info("Interruption clavier")
        finally:
            LOGGER.info("Arret du pont : deconnexion et vidage des files...")
            try:
                client.disconnect()
                client.loop_stop()
            except Exception:  # pragma: no cover - arret deja engage
                LOGGER.debug("Erreur lors de la fermeture du client MQTT", exc_info=True)
            self._publisher.stop()
            self._log_stats()

    def _log_stats(self) -> None:
        """Publie les compteurs consolides."""
        snapshot = self._stats.snapshot()
        uptime = self._stats.uptime_seconds()
        sender_status = "OK" if self._publisher.sender_alive else "MORT"
        queue_info = f"file={self._publisher.outbox_size}/{self._publisher.outbox_capacity}"
        LOGGER.info(
            "Statistiques (%.0f s) : recus=%d | reemis=%d | livres=%d | "
            "echecs=%d | rejetes=%d | abandonnes=%d | sender=%s | %s | restarts=%d",
            uptime, snapshot["received"], snapshot["forwarded"],
            snapshot["delivered"], snapshot["delivery_failed"],
            snapshot["rejected"], snapshot["dropped"],
            sender_status, queue_info, snapshot.get("sender_restarts", 0),
        )


class _NullPublisher:
    """Destinataire de substitution du mode `dry_run`.

    Ecrit chaque message valide sur stdout. Le contrat d'interface est
    volontairement identique a celui de `KafkaPublisher` afin que le pont n'ait
    aucune branche conditionnelle sur le mode d'execution.
    """

    def start(self) -> None:
        """Aucun demarrage : aucun acces a Kafka n'est requis."""

    def publish(self, topic: str, key: bytes | None, value: bytes,
                headers: list[tuple[str, str]], source_topic: str) -> bool:
        print(
            f"[dry-run] {source_topic} -> {topic} "
            f"key={key.decode('utf-8') if key else None} value={value.decode('utf-8', 'replace')}",
            flush=True,
        )
        return True

    def stop(self, timeout: float = 15.0) -> None:
        """Aucun thread a arreter."""


def _utc_now_iso() -> str:
    """Horodatage ISO 8601 UTC milliseconde (en-tete `bridge-timestamp`).

    Duplique ici plutot qu'importe du simulateur : le pont doit rester
    deployable en image autonome, sans dependance au paquetage du simulateur.
    """
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


# ---------------------------------------------------------------------------
# Point d'entree
# ---------------------------------------------------------------------------
def configure_logging(level: str) -> None:
    """Configure la journalisation console."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)-24s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse les arguments de la ligne de commande.

    Tous les reglages reels passent par l'environnement ; seuls ces deux
    interrupteurs de mise au point sont exposes en ligne de commande.
    """
    parser = argparse.ArgumentParser(
        prog="mqtt-to-kafka",
        description="Pont d'ingestion MQTT -> Kafka - Smart Cannery Pipeline.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="valide et affiche les messages sur stdout sans produire vers Kafka",
    )
    parser.add_argument(
        "--log-level", default=None,
        help="niveau de journalisation (DEBUG, INFO, WARNING, ERROR)",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Point d'entree du pont. Renvoie le code de sortie du processus."""
    args = parse_args(argv)

    try:
        config = BridgeConfig()
    except ValueError as exc:
        print(f"ERREUR de configuration : {exc}", file=sys.stderr)
        return 2

    configure_logging(args.log_level or config.log_level)

    LOGGER.info("=" * 78)
    LOGGER.info("Pont d'ingestion MQTT -> Kafka - Smart Cannery Pipeline")
    LOGGER.info("MQTT     : %s:%d  (filtre '%s', QoS %d)",
                config.mqtt_host, config.mqtt_port,
                config.mqtt_topic_filter, config.mqtt_qos)
    LOGGER.info("Kafka    : %s  (prefixe '%s' -> topics '%s.<type>', file morte '%s')",
                config.kafka_bootstrap_servers, config.kafka_topic_prefix,
                config.kafka_topic_prefix, config.kafka_dlq_topic)
    if args.dry_run:
        LOGGER.info("Mode --dry-run : validation seule, aucun acces a Kafka")

    stats = Stats()
    bridge = MqttToKafkaBridge(config, stats)

    def request_stop(signum, frame) -> None:
        LOGGER.info("Signal %s recu : arret du pont...", signum)
        bridge.request_stop()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    try:
        bridge.run_forever(dry_run=args.dry_run)
    except KeyboardInterrupt:
        bridge.request_stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())