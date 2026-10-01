"""Registre des familles de capteurs du simulateur.

Point d'extension unique du simulateur : ajouter une cinquieme famille de
capteur consiste a ecrire son module, a l'importer ici et a ajouter une
entree dans `config.yaml`. Ni `main.py` ni le transport MQTT n'ont a changer.

L'import explicite des quatre classes (plutot qu'un balayage automatique du
paquetage par `pkgutil`) est volontaire : il rend les dependances visibles, et
l'erreur de saisie d'un nom de famille dans `config.yaml` est detectee au
demarrage par `build_sensor()` avec un message nommant les familles valides.
"""

from __future__ import annotations

import random
from typing import Callable, Mapping, Type

from .autoclave import AutoclaveSensor, saturation_pressure_bar
from .base import (
    SCHEMA_VERSION,
    STATUS_CRITICAL,
    STATUS_OK,
    STATUS_WARNING,
    MeanRevertingWalk,
    Sensor,
    SensorConfig,
    clamp,
    utc_now_iso,
    worst_status,
)
from .cold_chain import ColdChainSensor
from .machine_vibration import MachineVibrationSensor
from .production_line import ProductionLineSensor

#: Familles de capteurs supportees, indexees par `sensor_type`.
SENSOR_REGISTRY: dict[str, Type[Sensor]] = {
    ColdChainSensor.sensor_type: ColdChainSensor,
    AutoclaveSensor.sensor_type: AutoclaveSensor,
    ProductionLineSensor.sensor_type: ProductionLineSensor,
    MachineVibrationSensor.sensor_type: MachineVibrationSensor,
}

#: Topics MQTT de reference, tels que publies par le dictionnaire de donnees
#: (§5.2). Le simulateur s'en sert pour verifier la coherence du topic declare
#: dans `config.yaml` avec le topic canonique du capteur.
CANONICAL_TOPICS: dict[str, str] = {
    sensor_type: f"cannery/{sensor_type}" for sensor_type in SENSOR_REGISTRY
}

__all__ = [
    "CANONICAL_TOPICS",
    "SENSOR_REGISTRY",
    "SCHEMA_VERSION",
    "STATUS_CRITICAL",
    "STATUS_OK",
    "STATUS_WARNING",
    "AutoclaveSensor",
    "ColdChainSensor",
    "MachineVibrationSensor",
    "MeanRevertingWalk",
    "ProductionLineSensor",
    "Sensor",
    "SensorConfig",
    "build_sensor",
    "clamp",
    "saturation_pressure_bar",
    "utc_now_iso",
    "worst_status",
]


def build_sensor(
    sensor_type: str,
    sensor_id: str,
    location: str,
    topic: str | None,
    params: Mapping[str, object],
    rng: random.Random,
    interval_seconds: float,
) -> Sensor:
    """Instancie un capteur a partir de sa description YAML.

    :param sensor_type: famille de capteur ; doit etre une cle de
        `SENSOR_REGISTRY`.
    :param sensor_id: identifiant physique de l'equipement.
    :param location: localisation physique lisible.
    :param topic: topic MQTT ; `None` pour utiliser le topic canonique
        `cannery/<sensor_type>`.
    :param params: parametres physiques de l'instance.
    :param rng: generateur aleatoire dedie a l'instance.
    :param interval_seconds: periode d'emission.
    :raises ValueError: si la famille de capteur est inconnue ou si le topic
        fourni n'est pas coherent avec la famille.
    """
    sensor_class: Callable[..., Sensor] | None = SENSOR_REGISTRY.get(sensor_type)
    if sensor_class is None:
        raise ValueError(
            f"famille de capteur inconnue : '{sensor_type}' "
            f"(familles valides : {', '.join(sorted(SENSOR_REGISTRY))})"
        )

    expected_topic = CANONICAL_TOPICS[sensor_type]
    resolved_topic = topic or expected_topic
    if resolved_topic != expected_topic:
        # Un topic non canonique fonctionnerait techniquement, mais il casse le
        # contrat de donnees : le pont MQTT -> Kafka et tous les consommateurs
        # de la Semaine 2 s'appuient sur la regle `cannery/<type>` ->
        # `cannery.<type>`. Mieux vaut un arret immediat et explicite.
        raise ValueError(
            f"topic '{resolved_topic}' incoherent pour '{sensor_type}' : "
            f"le dictionnaire de donnees impose '{expected_topic}'"
        )

    config = SensorConfig(
        sensor_type=sensor_type,
        topic=resolved_topic,
        sensor_id=sensor_id,
        location=location,
        params=dict(params),
    )
    return sensor_class(config, rng, interval_seconds)
