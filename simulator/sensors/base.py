"""Fondations communes des modules capteurs du simulateur.

Ce module factorise tout ce qui est partage par les quatre familles de capteurs :

* la construction de l'enveloppe de message (dictionnaire de donnees, §3) ;
* l'horodatage ISO 8601 UTC ;
* le generateur de processus a moyenne stationnaire, seul modele de derive
  continue exploitable pour une grandeur physique reglee en boucle ;
* le contrat d'interface `Sensor`, que le script principal manipule sans
  jamais connaitre la physique specifique d'un capteur.

Aucun capteur n'ecrit directement sur MQTT : il ne fait que produire des
messages. La separation production / transport permet de rejouer les memes
mesures a l'identique, ce qui est la base de la reproductibilite des tests.
"""

from __future__ import annotations

import abc
import logging
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping

#: Version du dictionnaire de donnees decrivant les messages produits.
#: Doit rester synchronise avec `docs/data_dictionary.md`.
SCHEMA_VERSION = "1.0.0"

# --- Statuts qualite (dictionnaire de donnees, §3) ---------------------------
STATUS_OK = "OK"
STATUS_WARNING = "WARNING"
STATUS_CRITICAL = "CRITICAL"

#: Rang de gravite, utilise pour combiner plusieurs severites en une seule.
_STATUS_RANK: dict[str, int] = {STATUS_OK: 0, STATUS_WARNING: 1, STATUS_CRITICAL: 2}


def worst_status(*statuses: str) -> str:
    """Retourne le statut le plus severe parmi ceux fournis.

    Un capteur evalue souvent plusieurs grandees independantes (par exemple
    temperature et humidite). La regle "le pire l'emporte" evite qu'une
    anomalie critique soit masquee par une grandeur saine.

    >>> worst_status(STATUS_OK, STATUS_CRITICAL, STATUS_WARNING)
    'CRITICAL'
    """
    return max(statuses, key=lambda status: _STATUS_RANK[status])


def clamp(value: float, minimum: float, maximum: float) -> float:
    """Borne une grandeur dans sa plage physique admissible."""
    return min(max(value, minimum), maximum)


def utc_now_iso() -> str:
    """Retourne l'instant courant en ISO 8601 UTC, precision milliseconde.

    Format produit : ``2026-09-30T15:23:26.123Z``.

    Le suffixe ``Z`` est obtenu par remplacement de l'offset ``+00:00`` : c'est
    la representation la plus lisible et la mieux acceptee par les moteurs de
    streaming (Spark, Trino, ksqlDB, TimescaleDB). La precision milliseconde
    suffit pour une granularite d'echantillonnage de l'ordre de la seconde et
    evite d'exposer des chiffres sans signification metrologique.
    """
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


class MeanRevertingWalk:
    """Processus d'Ornstein-Uhlenbeck discret : derive continue avec rappel.

    Modele d'evolution d'une grandeur physique asservie en boucle :

    .. math::
        x_{n+1} = x_n + \\theta\\,(\\mu - x_n) + \\sigma\\,\\varepsilon_n
                     + d_n

    * :math:`\\theta` (reversion) tire la grandeur vers sa consigne : c'est la
      boucle de regulation (groupe froid, regulateur de vitesse...).
    * :math:`\\sigma` (bruit) represente le bruit de mesure et les
      sollicitations courte duree.
    * :math:`d_n` (derive externe) represente une sollicitation exterieure
      superimposed : ouverture de porte, defaillance d'un equipement...

    Une simple marche aleatoire (`x += bruit`) ne convient pas : elle s'egare
    sans fin et produirait des valeurs physiquement impossibles au bout de
    quelques centaines d'echantillons. La moyenne stationnaire garantit au
    contraire que la grandeur reste centree sur sa consigne en regime
    normal, tout en laissant les evenements la deplacer temporairement.
    """

    def __init__(
        self,
        setpoint: float,
        noise_std: float,
        reversion: float,
        min_value: float,
        max_value: float,
        rng: random.Random,
    ) -> None:
        self._setpoint = setpoint
        self._noise_std = noise_std
        self._reversion = reversion
        self._min = min_value
        self._max = max_value
        self._rng = rng
        self._value = setpoint

    @property
    def value(self) -> float:
        """Derniere valeur de la grandeur."""
        return self._value

    @property
    def setpoint(self) -> float:
        """Consigne de regulation."""
        return self._setpoint

    def set_setpoint(self, setpoint: float) -> None:
        """Deplace la consigne de regulation.

        Distingue deux mecanismes physiquement differents :

        * une **derive** (`step(drift=...)`) est une sollicitation exterieure
          ponctuelle dont l'effet s'accumule avec le temps — typiquement la
          montee de temperature consecutive a l'ouverture d'une porte ;
        * un **deplacement de consigne** est un changement de l'etat
          d'equilibre lui-meme — typiquement l'absence du regulateur sur une
          machine qui degrade sa roue.

        Confondre les deux conduit a des resultats aberrants : une derive
        appliquee en boucle a une grandeur tres peu repressive finit toujours
        par atteindre la borne physique, meme pour une sollicitation minime.
        """
        self._setpoint = setpoint

    def step(self, drift: float = 0.0) -> float:
        """Avance la grandeur d'un echantillon et retourne la nouvelle valeur.

        :param drift: derive externe appliquee a cet echantillon, en unite de
            la grandeur par echantillon. Positive pour une sollicitation
            réchauffante (porte ouverte), negative pour refroidissante.
        """
        self._value += (
            self._reversion * (self._setpoint - self._value)
            + drift
            + self._rng.gauss(0.0, self._noise_std)
        )
        self._value = clamp(self._value, self._min, self._max)
        return self._value


@dataclass(frozen=True)
class SensorConfig:
    """Configuration d'une instance de capteur, lue depuis `config.yaml`.

    :param sensor_type: famille de capteur ; doit correspondre a une cle
        enregistree dans le registre de `sensors/__init__.py`.
    :param topic: topic MQTT de destination.
    :param sensor_id: identifiant physique de l'equipement, cle de partition
        Kafka. Unique dans le site.
    :param location: localisation physique lisible par un exploitant.
    :param params: parametres physiques propres a la famille de capteur
        (consignes, seuils, probabilites d'evenement).
    """

    sensor_type: str
    topic: str
    sensor_id: str
    location: str
    params: Mapping[str, Any] = field(default_factory=dict)


class Sensor(abc.ABC):
    """Contrat commun de toute source de telemetrie simulee.

    Cycle de vie appele par le script principal :

    1. construction avec une `SensorConfig` et une graine aleatoire ;
    2. `sample()` repete jusqu'a l'arret du simulateur, sans etat externe
       partage : chaque capteur est independant, donc parallelisable sans
       verrou ni section critique.
    """

    #: Nom de la famille de capteur ; surcharge par chaque implementation.
    sensor_type: str = "unknown"

    def __init__(
        self,
        config: SensorConfig,
        rng: random.Random,
        interval_seconds: float,
    ) -> None:
        """
        :param config: parametres de l'instance.
        :param rng: generateur aleatoire *proprietaire* de l'instance. Partager
            un seul `random.Random` entre capteurs creerait une correlation
            parasite entre leurs series temporelles.
        :param interval_seconds: periode d'emission. Injectee plutot que lue
            depuis la configuration afin que les modeles dependent du temps
            (cadence de production, duree de cycle) restent exacts quel que soit
            l'intervalle choisi par l'exploitant.
        """
        self._config = config
        self._rng = rng
        self._interval_seconds = interval_seconds
        self._interval_hours = interval_seconds / 3600.0
        self._log = logging.getLogger(f"simulator.sensor.{config.sensor_id}")

    # -- Identite -------------------------------------------------------------
    @property
    def config(self) -> SensorConfig:
        """Configuration d'origine de l'instance."""
        return self._config

    @property
    def sensor_id(self) -> str:
        """Identifiant physique de l'equipement."""
        return self._config.sensor_id

    @property
    def topic(self) -> str:
        """Topic MQTT de destination."""
        return self._config.topic

    @property
    def interval_seconds(self) -> float:
        """Periode d'emission, en secondes."""
        return self._interval_seconds

    @property
    def rng(self) -> random.Random:
        """Generateur aleatoire de l'instance."""
        return self._rng

    # -- Production -----------------------------------------------------------
    @abc.abstractmethod
    def _measure(self) -> tuple[dict[str, Any], str, str | None]:
        """Produit un echantillon et evalue sa qualite.

        :return: un triplet ``(payload, status, anomaly_code)`` ou
            ``anomaly_code`` vaut ``None`` en regime nominal.
        """

    def sample(self) -> dict[str, Any]:
        """Retourne un message complet, enveloppe comprise, pret a publier.

        L'ordre d'insertion des cles est preserve par `json.dumps` : le
        message produit est donc relisible, aligne sur l'ordre du dictionnaire
        de donnees, ce qui facilite la comparaison visuelle et les tests
        d'instantane.
        """
        payload, status, anomaly_code = self._measure()
        return {
            "schema_version": SCHEMA_VERSION,
            "message_id": str(uuid.uuid4()),
            "timestamp": utc_now_iso(),
            "sensor_type": self.sensor_type,
            "sensor_id": self._config.sensor_id,
            "location": self._config.location,
            "payload": payload,
            "quality": {
                "status": status,
                "anomaly": anomaly_code is not None,
                "anomaly_code": anomaly_code,
            },
        }

    # -- Outils ---------------------------------------------------------------
    def param(self, name: str) -> Any:
        """Lit un parametre de configuration en echouant explicitement.

        Le silence sur un parametre manquant produirait un `None` difficile a
        diagnostiquer au milieu d'une simulation ; on prefere un arret immediat
        et un message nommant la cle et le capteur.
        """
        try:
            return self._config.params[name]
        except KeyError as exc:  # pragma: no cover - erreur de configuration
            raise KeyError(
f"parametre manquant '{name}' pour le capteur "
                f"'{self.sensor_id}' ({self.sensor_type})"
            ) from exc
