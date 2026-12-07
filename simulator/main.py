#!/usr/bin/env python3
"""Simulateur de capteurs IoT - Smart Cannery Pipeline (Semaine 1).

Orchestre l'emission continue et simultanee des telemetries des quatre
familles de capteurs vers le broker MQTT :

    4 modules capteurs independants  ->  1 client MQTT  ->  Mosquitto

Choix d'architecture :

* **Un thread d'emission par capteur.** Les capteurs sont independants par
  construction (aucun etat partage), l'emission simultanee est donc obtenue
  gratuitement, et l'arret d'un capteur degrade ne peut pas interrompre les
  autres. Un ordonnanceur unique aurait impose un verrou et un point de
  contention exactement la ou il n'y a rien a serialiser.
* **Graine aleatoire dediee et derivable.** Chaque capteur possede son propre
  `random.Random`, derive de la graine globale et de son `sensor_id`. Deux
  executions avec la meme graine produisent donc exactement la meme serie de
  telemetries : c'est la condition d'un rejeu de scenario reproductible, et le
  socle des tests automatises de la Semaine 2.
* **Reconnexion sans arret.** Le client MQTT est lance en mode asynchrone avec
  `loop_start()` : la reconnexion est ensuite pilotee par la bibliotheque,
  avec back-off exponentiel. Le simulateur survit a un redemarrage du broker
  sans intervention humaine.
* **Jitter d'emission.** Un decalage aleatoire est applique a chaque capteur
  pour eviter que les quatre publications ne tombent a l'identique sur le
  broker (pic de charge inutile).

Usage :

    python main.py                          # lecture de config.yaml
    python main.py --dry-run --duration 5   # ecrit sur stdout, sans reseau
    python main.py --config config.yaml --interval 5 --seed 42
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any, Mapping, Sequence

import paho.mqtt.client as mqtt
import yaml

from sensors import SENSOR_REGISTRY, Sensor, build_sensor

LOGGER = logging.getLogger("simulator")

#: Delai maximal d'attente de la premiere connexion au broker, en secondes.
#: Au-dela, le simulateur demarre quand meme : mieux vaut emettre des le
#: retour du broker que refuser de demarrer parce qu'il n'est pas encore pret.
FIRST_CONNECT_TIMEOUT = 30.0

#: Intervalle de rafraichissement des statistiques consolidees, en secondes.
STATS_INTERVAL = 30.0

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent / "config.yaml"


# ---------------------------------------------------------------------------
# Chargement de la configuration
# ---------------------------------------------------------------------------
def load_config(path: Path) -> dict[str, Any]:
    """Charge et valide la configuration YAML du simulateur.

    :raises FileNotFoundError: si le fichier est absent.
    :raises ValueError: si une section ou une cle obligatoire est manquante.
    """
    if not path.is_file():
        raise FileNotFoundError(f"fichier de configuration introuvable : {path}")

    with path.open("r", encoding="utf-8") as handle:
        config = yaml.safe_load(handle)

    if not isinstance(config, dict):
        raise ValueError(f"{path} : le document YAML racine doit etre un dictionnaire")

    for section in ("mqtt", "simulation", "sensors"):
        _require(config, section, str(path))
    if not isinstance(config["sensors"], dict):
        raise ValueError(f"{path} : la section 'sensors' doit etre un dictionnaire")

    return config


def _require(mapping: Mapping[str, Any], key: str, context: str) -> Any:
    """Retourne une cle obligatoire, ou leve une erreur nommant le contexte."""
    if key not in mapping:
        raise ValueError(f"{context} : cle obligatoire manquante '{key}'")
    return mapping[key]


def _get_int(mapping: Mapping[str, Any], key: str, default: int) -> int:
    """Lit un entier facultatif en tolérant les chaines (variables d'env)."""
    value = mapping.get(key, default)
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"'{key}' doit etre un entier, recu : {value!r}") from exc


def _get_float(mapping: Mapping[str, Any], key: str, default: float) -> float:
    """Lit un flottant facultatif en tolérant les chaines (variables d'env)."""
    value = mapping.get(key, default)
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"'{key}' doit etre un nombre, recu : {value!r}") from exc


def apply_env_overrides(config: dict[str, Any]) -> dict[str, Any]:
    """Surcharge la configuration par les variables d'environnement.

    Indispensable pour la conteneurisation : le fichier `config.yaml` declare
    `localhost`, qui n'est pas joignable depuis un conteneur du reseau Docker.
    Les variables d'environnement suivent la hierarchie 12-factor et
    prechargent ici la meme structure que le YAML, sans dupliquer la logique de
    lecture dans le reste du programme.
    """
    mqtt_config = config["mqtt"]

    if host := os.getenv("MQTT_HOST"):
        mqtt_config["broker_host"] = host
    if port := os.getenv("MQTT_PORT"):
        mqtt_config["broker_port"] = int(port)
    if client_id := os.getenv("MQTT_CLIENT_ID"):
        mqtt_config["client_id"] = client_id
    if qos := os.getenv("MQTT_QOS"):
        mqtt_config["qos"] = int(qos)
    if username := os.getenv("MQTT_USERNAME"):
        mqtt_config["username"] = username
    if password := os.getenv("MQTT_PASSWORD"):
        mqtt_config["password"] = password

    simulation = config["simulation"]
    if value := os.getenv("SIM_INTERVAL"):
        simulation["interval_seconds"] = float(value)
    if value := os.getenv("SIM_DURATION"):
        simulation["duration_seconds"] = float(value)
    if value := os.getenv("SIM_JITTER"):
        simulation["jitter_ratio"] = float(value)
    if value := os.getenv("SIM_SEED"):
        simulation["random_seed"] = int(value)
    if value := os.getenv("SIM_LOG_LEVEL"):
        simulation["log_level"] = value

    return config


# ---------------------------------------------------------------------------
# Construction des capteurs
# ---------------------------------------------------------------------------
def build_all_sensors(config: dict[str, Any], interval_seconds: float) -> list[Sensor]:
    """Instancie tous les capteurs declares et actifs dans la configuration.

    :raises ValueError: si aucune instance n'est declaree ou si la
        configuration d'une instance est incomplete.
    """
    sensors: list[Sensor] = []
    seen_ids: set[str] = set()

    for sensor_type, definition in config["sensors"].items():
        if sensor_type not in SENSOR_REGISTRY:
            raise ValueError(
                f"famille de capteur inconnue dans la configuration : '{sensor_type}' "
                f"(familles valides : {', '.join(sorted(SENSOR_REGISTRY))})"
            )
        if not definition.get("enabled", True):
            LOGGER.info("Capteur %s : desactive par la configuration", sensor_type)
            continue

        topic = definition.get("topic")
        instances = definition.get("instances") or []
        if not instances:
            raise ValueError(
                f"le capteur '{sensor_type}' est active mais ne declare aucune instance"
            )

        for instance in instances:
            sensor_id = _require(instance, "sensor_id", f"capteur {sensor_type}")
            if sensor_id in seen_ids:
                # Un sensor_id duplique fusionnerait deux equipements
                # physiques dans une meme cle de partition Kafka : l'ordre des
                # messages de chacun deviendrait ininterpretables.
                raise ValueError(
                    f"sensor_id '{sensor_id}' declare plusieurs fois : "
                    "les identifiants d'equipement doivent etre uniques"
                )
            seen_ids.add(sensor_id)

            # Graine derivee du sensor_id : reproductible, et propre a chaque
            # equipement, donc aucune correlation parasite entre series.
            rng = random.Random(f"{config['simulation'].get('random_seed')}:{sensor_id}")

            sensors.append(
                build_sensor(
                    sensor_type=sensor_type,
                    sensor_id=sensor_id,
                    location=instance.get("location", sensor_id),
                    topic=topic,
                    params=instance.get("params") or {},
                    rng=rng,
                    interval_seconds=interval_seconds,
                )
            )
            LOGGER.info(
                "Capteur configure : %-16s id=%-16s topic=%s",
                sensor_type, sensor_id, sensors[-1].topic,
            )

    if not sensors:
        raise ValueError("aucun capteur actif : rien a simuler")

    return sensors


# ---------------------------------------------------------------------------
# Transport MQTT
# ---------------------------------------------------------------------------
def create_mqtt_client(config: dict[str, Any]) -> mqtt.Client:
    """Cree le client paho configure pour la reconnexion automatique.

    `reconnect_on_failure=True` (comportement par defaut de paho 2.x) et
    `loop_start()` fant que la reconnexion apres une coupure est prise en
    charge par la bibliotheque, avec un back-off exponentiel borne par
    `reconnect_delay_set`. Le simulateur n'a donc aucun code de reconnexion a
    ecrire.
    """
    import socket, os
    mqtt_config = config["mqtt"]

    # Client_id unique : priorite a la variable d'environnement / config.yaml,
    # sinon generation auto (hostname + PID) pour eviter les conflits si
    # plusieurs instances demarrent en parallele.
    base_client_id = mqtt_config.get("client_id", "cannery-simulator")
    unique_suffix = f"{socket.gethostname()}-{os.getpid()}"
    client_id = f"{base_client_id}-{unique_suffix}"

    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=client_id,
        clean_session=bool(mqtt_config.get("clean_session", True)),
        protocol=mqtt.MQTTv311,
        reconnect_on_failure=True,
    )

    if username := mqtt_config.get("username"):
        client.username_pw_set(username, mqtt_config.get("password") or None)

    client.reconnect_delay_set(
        min_delay=_get_int(mqtt_config, "reconnect_min_delay", 1),
        max_delay=_get_int(mqtt_config, "reconnect_max_delay", 60),
    )
    # `max_inflight_messages_set` borne le nombre de messages QoS>0 en vol
    # vers le broker : au-dela, la file interne du client est plafonnee plutot
    # que de croitre indefiniment si le broker ne repond plus.
    client.max_inflight_messages_set(_get_int(mqtt_config, "max_inflight_messages", 20))

    connected = threading.Event()
    host = str(mqtt_config["broker_host"])
    port = _get_int(mqtt_config, "broker_port", 1883)

    def on_connect(client, userdata, flags, reason_code, properties) -> None:
        if reason_code == 0:
            LOGGER.info("Connecte au broker MQTT %s:%s", host, port)
            connected.set()
        else:
            # Un refus d'authentification ne se reessaie pas indefiniment : la
            # boucle de supervision du script principal decide du comportement.
            LOGGER.error("Connexion MQTT refusee par le broker : %s", reason_code)

    def on_disconnect(client, userdata, disconnect_flags, reason_code, properties) -> None:
        connected.clear()
        if reason_code != 0:
            LOGGER.warning(
                "Deconnexion MQTT (%s) : tentative de reconnexion en cours...", reason_code
            )

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect

    return client


def publish_message(
    client: mqtt.Client,
    topic: str,
    message: Mapping[str, Any],
    qos: int,
    retain: bool,
    timeout: float,
) -> bool:
    """Serialise puis publie un message ; renvoie `True` s'il est parti.

    La serialisation est compacte et en UTF-8 : c'est le format attendu par le
    pont d'ingestion, qui rejette vers la file morte tout payload qui n'est pas
    decodable en UTF-8.

    Les codes de retour paho sont traites explicitement plutot que laisses a
    `wait_for_publish` : en cas de coupure, `publish()` renvoie
    `MQTT_ERR_NO_CONN` et le message serait perdu silencieusement. On patiente
    donc le temps que la reconnexion automatique aboutisse, et on abandonne
    seulement a l'expiration du delai, en le signalant.
    """
    payload = json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    deadline = time.monotonic() + timeout

    while True:
        info = client.publish(topic=topic, payload=payload, qos=qos, retain=retain)
        code = info.rc

        if code == mqtt.MQTT_ERR_SUCCESS:
            info.wait_for_publish(timeout=timeout)
            if info.is_published():
                return True
            # PUBACK non recu dans les temps : le message sera rejoue par le
            # broker ou par le client, la semantique QoS 1 le garantit.
            return False

        if code == mqtt.MQTT_ERR_QUEUE_SIZE:
            # File interne du client sature : on laisse le temps au thread
            # reseau de paho de vider sa file plutot que de perdre le message.
            LOGGER.warning("File d'envoi MQTT saturante sur %s : temporisation", topic)
            time.sleep(1.0)
        elif code == mqtt.MQTT_ERR_NO_CONN:
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.5)
        else:
            LOGGER.error("Publication MQTT echouee sur %s : code paho %s", topic, code)
            return False

        if time.monotonic() >= deadline:
            return False


def emitter_loop(
    sensor: Sensor,
    client: mqtt.Client | None,
    stop_event: threading.Event,
    interval_seconds: float,
    jitter_ratio: float,
    qos: int,
    retain: bool,
    publish_timeout: float,
    counter: "_Counter",
) -> None:
    """Boucle d'emission d'un capteur, jusqu'a l'arret du simulateur.

    L'ordonnancement utilise une **horloge de cumul** (`next_tick += interval`)
    et non un simple `sleep(interval)` entre deux emissions : le temps passe a
    publier et a serialiser s'ajoute donc au decalage au lieu de s'y cumuler,
    ce qui empeche une derive lente de la cadence nominale.
    """
    log = logging.getLogger(f"simulator.emitter.{sensor.sensor_id}")
    rng = random.Random(f"jitter:{sensor.sensor_id}")
    next_tick = time.monotonic()

    while not stop_event.is_set():
        # Jitter symetrique : decale la publication dans la fenetre +/- du
        # decalage configure, pour repartir la charge sur le broker.
        delay = next_tick + rng.uniform(-1.0, 1.0) * jitter_ratio * interval_seconds
        remaining = delay - time.monotonic()
        if remaining > 0 and stop_event.wait(remaining):
            break

        try:
            message = sensor.sample()
        except Exception:  # pragma: no cover - garde-fou de production
            # Un capteur defaillant ne doit pas emporter le processus : on
            # journalise l'anomalie et l'emission reprend au prochain tick.
            log.exception("Echec de generation d'un echantillon, emission ignoree")
            counter.increment("errors")
            next_tick += interval_seconds
            continue

        payload = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
        published = True
        if client is None:
            # Mode simulation hors reseau (`--dry-run`).
            print(payload, flush=True)
        else:
            published = publish_message(
                client, sensor.topic, message, qos, retain, publish_timeout
            )

        if published:
            counter.increment("published")
            if message["quality"]["anomaly"]:
                counter.increment("anomalies")
                log.info(
                    "Anomalie %s (%s) sur %s",
                    message["quality"]["anomaly_code"],
                    message["quality"]["status"],
                    sensor.sensor_id,
                )
        else:
            counter.increment("failures")
            log.warning("Message non publie sur %s (broker indisponible)", sensor.topic)

        next_tick += interval_seconds
        # Garde-fou : si le processus a ete suspendu plus longtemps que
        # l'intervalle, on resynchronise sur l'heure courante au lieu de
        # publications rapprochees.
        if next_tick < time.monotonic() - interval_seconds:
            next_tick = time.monotonic() + interval_seconds

    log.info("Emission arretee pour %s", sensor.sensor_id)


class _Counter:
    """Compteur de statistiques partage entre les threads d'emission.

    `itertools.count` n'est pas atomique pour une lecture-modification-ecriture
    ; le verrou ci-dessous l'est. Le cout est negligeable devant le temps
    passe a serialiser et a publier.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[str, int] = {}

    def increment(self, key: str) -> None:
        with self._lock:
            self._values[key] = self._values.get(key, 0) + 1

    def get(self, key: str) -> int:
        with self._lock:
            return self._values.get(key, 0)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._values)


# ---------------------------------------------------------------------------
# Point d'entree
# ---------------------------------------------------------------------------
def configure_logging(level: str) -> None:
    """Configure la journalisation console."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-8s | %(name)-34s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S%z",
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse les arguments de la ligne de commande."""
    parser = argparse.ArgumentParser(
        prog="simulator",
        description="Simulateur de capteurs IoT pour conserverie industrielle.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--config", type=Path, default=DEFAULT_CONFIG_PATH,
        help="chemin du fichier de configuration YAML",
    )
    parser.add_argument(
        "--interval", type=float, default=None,
        help="intervalle d'emission en secondes (surcharge config.yaml)",
    )
    parser.add_argument(
        "--duration", type=float, default=None,
        help="duree totale de fonctionnement en secondes (0 = illimite)",
    )
    parser.add_argument(
        "--seed", type=int, default=None,
        help="graine aleatoire (reproductibilite des series)",
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="ecrit les messages sur stdout sans ouvrir de connexion MQTT",
    )
    parser.add_argument(
        "--log-level", default=None,
        help="niveau de journalisation (DEBUG, INFO, WARNING, ERROR)",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Point d'entree du simulateur. Renvoie le code de sortie du processus."""
    args = parse_args(argv)

    try:
        config = apply_env_overrides(load_config(args.config))
    except (FileNotFoundError, ValueError) as exc:
        print(f"ERREUR de configuration : {exc}", file=sys.stderr)
        return 2

    simulation = config["simulation"]
    mqtt_config = config["mqtt"]

    configure_logging(args.log_level or simulation.get("log_level", "INFO"))

    interval = args.interval if args.interval is not None else _get_float(
        simulation, "interval_seconds", 2.0
    )
    duration = args.duration if args.duration is not None else _get_float(
        simulation, "duration_seconds", 0.0
    )
    if args.seed is not None:
        simulation["random_seed"] = args.seed
    if interval <= 0:
        print("ERREUR : l'intervalle d'emission doit etre strictement positif", file=sys.stderr)
        return 2

    LOGGER.info("=" * 78)
    LOGGER.info("Simulateur de capteurs - Smart Cannery Pipeline")
    LOGGER.info("Configuration      : %s", args.config)
    LOGGER.info("Intervalle         : %.2f s | duree : %s",
                interval, f"{duration:.0f} s" if duration > 0 else "illimitee")
    LOGGER.info("Familles de capteurs : %d", len(SENSOR_REGISTRY))

    try:
        sensors = build_all_sensors(config, interval)
    except ValueError as exc:
        print(f"ERREUR de configuration : {exc}", file=sys.stderr)
        return 2

    stop_event = threading.Event()
    total_counter = _Counter()

    def request_stop(signum, frame) -> None:
        LOGGER.info("Signal %s recu : arret des emissions en cours...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    client: mqtt.Client | None = None
    if args.dry_run:
        LOGGER.info("Mode --dry-run : emissions sur stdout, aucun broker contacte")
    else:
        client = create_mqtt_client(config)
        host = mqtt_config["broker_host"]
        port = _get_int(mqtt_config, "broker_port", 1883)
        LOGGER.info("Connexion a %s:%s ...", host, port)
        try:
            # Connexion asynchrone : si le broker n'est pas demarre, paho
            # reessaie en arriere-plan plutot que de faire echouer le
            # simulateur. L'attente ci-dessous ne sert qu'a afficher un etat
            # de depart clair dans les logs.
            client.connect_async(host, port, keepalive=_get_int(mqtt_config, "keepalive", 60))
            client.loop_start()
        except OSError as exc:
            LOGGER.error("Connexion MQTT impossible (%s) : reconnexion automatique en cours", exc)
            try:
                client.loop_start()
            except RuntimeError:
                pass
        else:
            deadline = time.monotonic() + FIRST_CONNECT_TIMEOUT
            while time.monotonic() < deadline and not stop_event.is_set():
                if client.is_connected():
                    break
                stop_event.wait(0.5)
            if not client.is_connected():
                LOGGER.warning(
                    "Broker MQTT (%s:%s) injoignable apres %ds : le simulateur demarre "
                    "malgre tout et emettra des la reconnexion",
                    host, port, FIRST_CONNECT_TIMEOUT,
                )

    # Un thread d'emission par capteur, decalage temporel evitant la course
    # au demarrage.
    threads: list[threading.Thread] = []
    stagger = min(0.2, interval / max(len(sensors), 1))
    for sensor in sensors:
        if stop_event.is_set():
            break
        thread = threading.Thread(
            target=emitter_loop,
            name=f"emit-{sensor.sensor_id}",
            args=(
                sensor,
                client,
                stop_event,
                interval,
                _get_float(simulation, "jitter_ratio", 0.15),
                _get_int(mqtt_config, "qos", 1),
                bool(mqtt_config.get("retain", False)),
                _get_float(mqtt_config, "publish_timeout", 5.0),
                total_counter,
            ),
            daemon=True,
        )
        thread.start()
        threads.append(thread)
        # Escalade des demarrages : evite que N capteurs publient dans la
        # meme milliseconde. `stop_event.wait` rend l'attente interruptible.
        stop_event.wait(stagger)

    LOGGER.info("Simulateur demarre : %d capteurs en emission", len(threads))

    # Boucle de supervision : arrete le simulateur apres `duration`, et publie
    # les statistiques consolidees. C'est aussi le point de veille qui garantit
    # qu'un thread d'emission ne peut pas bloquer la sortie du processus.
    started_at = time.monotonic()
    next_stats = started_at + STATS_INTERVAL
    try:
        while not stop_event.is_set():
            if duration > 0 and time.monotonic() - started_at >= duration:
                LOGGER.info("Duree de fonctionnement atteinte (%ds)", duration)
                break
            if time.monotonic() >= next_stats:
                stats = total_counter.snapshot()
                LOGGER.info(
                    "Statistiques : %d publies | %d anomalies | %d echecs | %d erreurs",
                    stats.get("published", 0), stats.get("anomalies", 0),
                    stats.get("failures", 0), stats.get("errors", 0),
                )
                next_stats = time.monotonic() + STATS_INTERVAL
            stop_event.wait(0.5)
    except KeyboardInterrupt:  # pragma: no cover - securite interactive
        LOGGER.info("Interruption clavier")
    finally:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=10.0)

        if client is not None:
            try:
                client.disconnect()
                client.loop_stop()
            except Exception:  # pragma: no cover - arret deja engage
                LOGGER.debug("Erreur lors de la fermeture du client MQTT", exc_info=True)

        elapsed = time.monotonic() - started_at
        LOGGER.info(
            "Simulateur arrete apres %.1f s. Messages publies : %d (anomalies : %d)",
            elapsed, total_counter.get("published"), total_counter.get("anomalies"),
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
