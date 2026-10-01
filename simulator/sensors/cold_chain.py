"""Capteur Chambre froide (conservation) - famille `cold_chain`.

Modelise la conservation en temperature negative. La grandeur principale
(température) suit une marche a moyenne stationnaire autour de la consigne :
c'est le comportement reel d'une chambre froide, ou le groupe froid corrige en
boucle et ou la temperature ne derive pas indefiniment.

Trois sollicitations d'exploitation sont injectees probabilistiquement :

* ouverture de porte : montee de temperature et d'humidite, retour a la
  consigne a la fermeture ;
* cycle de degivrage : montee rapide et breve, **attendue et sans anomalie
  majeure** — elle est plafonnee a WARNING, un defrost n'est pas une panne ;
* defaillance du groupe froid : derive continue vers la hausse, maintenue
  jusqu'a la fin de session, seule la panne de longue duree reelle.
"""

from __future__ import annotations

import random
from typing import Any

from .base import (
    STATUS_CRITICAL,
    STATUS_OK,
    STATUS_WARNING,
    MeanRevertingWalk,
    Sensor,
    SensorConfig,
    worst_status,
)

# Codes d'anomalie (dictionnaire de donnees, §4.1).
CODE_TEMP_CRITICAL = "COLD_CHAIN_TEMP_CRITICAL"
CODE_TEMP_HIGH = "COLD_CHAIN_TEMP_HIGH"
CODE_HUMIDITY_HIGH = "COLD_CHAIN_HUMIDITY_HIGH"
CODE_DOOR_OPEN = "COLD_CHAIN_DOOR_OPEN"
CODE_DEFROST = "COLD_CHAIN_DEFROST_CYCLE"
CODE_COMPRESSOR_FAILURE = "COLD_CHAIN_COMPRESSOR_FAILURE"


class ColdChainSensor(Sensor):
    """Chambre froide : temperature et humidite relative."""

    sensor_type = "cold_chain"

    def __init__(self, config: SensorConfig, rng: random.Random, interval_seconds: float) -> None:
        super().__init__(config, rng, interval_seconds)

        self._temperature = MeanRevertingWalk(
            setpoint=float(self.param("temperature_setpoint")),
            noise_std=float(self.param("temperature_noise_std")),
            reversion=float(self.param("temperature_reversion")),
            min_value=float(self.param("min_temperature")),
            max_value=float(self.param("max_temperature")),
            rng=rng,
        )
        self._humidity = MeanRevertingWalk(
            setpoint=float(self.param("humidity_setpoint")),
            noise_std=float(self.param("humidity_noise_std")),
            reversion=float(self.param("humidity_reversion")),
            min_value=float(self.param("min_humidity")),
            max_value=float(self.param("max_humidity")),
            rng=rng,
        )

        # Evenements en cours, exprimes en echantillons restants.
        self._door_samples_left = 0
        self._defrost_samples_left = 0
        # La defaillance du groupe froid est un etat a duree limitee : une fois
        # le groupe hors service, il le reste jusqu'a l'intervention de l'equipe
        # de maintenance. Passé celle-ci, le groupe est relance et la chambre
        # redevient conforme. Sans cette remise en etat, une seule defaillance
        # rendrait CRITICAL la totalite de la session, noyant tous les autres
        # signaux et rendant la simulation inexploitable pour la Semaine 2.
        self._compressor_failed = False
        self._compressor_failure_left = 0

    # -- Declenchement des evenements -----------------------------------------
    def _update_events(self) -> None:
        """Fait avancer les evenements en cours et declenche les nouveaux.

        Les probabilites sont des probabilites *par echantillon*. A intervalle
        de 2 s, une probabilite de 0.01 correspond a une ouverture de porte
        toutes les ~3 minutes : un ordre de grandeur credible pour une
        chambre froide en exploitation.
        """
        if self._compressor_failed:
            # Panne active : l'equipe de maintenance intervient au bout de la
            # duree d'arret, le groupe est relance et la chambre repart en
            # regime nominal. L'evenement reste ainsi observable et repetable.
            self._compressor_failure_left -= 1
            if self._compressor_failure_left <= 0:
                self._compressor_failed = False
                self._log.info(
                    "%s : groupe froid relance, retour a la temperature consigne",
                    self.sensor_id,
                )
            return

        if self._door_samples_left > 0:
            self._door_samples_left -= 1
        if self._defrost_samples_left > 0:
            self._defrost_samples_left -= 1

        # Priorite au defivrage s'il est deja underway : le declenchement d'une
        # porte pendant un defrost n'aurait aucun sens physique.
        if self._door_samples_left > 0 or self._defrost_samples_left > 0:
            return

        if self._rng.random() < float(self.param("compressor_failure_probability")):
            self._compressor_failed = True
            self._compressor_failure_left = self._rng.randint(
                int(self.param("compressor_failure_min_samples")),
                int(self.param("compressor_failure_max_samples")),
            )
            self._log.error(
                "Panne du groupe froid detectee sur %s : derive de temperature "
                "pendant %d echantillons", self.sensor_id, self._compressor_failure_left,
            )
            return

        if self._rng.random() < float(self.param("defrost_probability")):
            self._defrost_samples_left = self._rng.randint(
                int(self.param("defrost_min_samples")),
                int(self.param("defrost_max_samples")),
            )
            self._log.info(
                "Cycle de degivrage demarre sur %s (%d echantillons)",
                self.sensor_id, self._defrost_samples_left,
            )
            return

        if self._rng.random() < float(self.param("door_probability")):
            self._door_samples_left = self._rng.randint(
                int(self.param("door_min_samples")),
                int(self.param("door_max_samples")),
            )
            self._log.info(
                "Ouverture de porte sur %s (%d echantillons)",
                self.sensor_id, self._door_samples_left,
            )

    # -- Grandeurs ------------------------------------------------------------
    def _drifts(self) -> tuple[float, float]:
        """Retourne les derives externes (temperature, humidite) de l'echantillon.

        Les valeurs sont choisies pour que le regime permanent atteignable soit
        coherent : la derive d'equilibre vaut `derive / reversion` au-dessus de
        la consigne. Avec `reversion = 0.02` et une derive de defaillance de
        0.55 °C, la temperature d'equilibre atteint +7 °C, largement au-dela de
        la borne physique : la chambre finit en defaillance franche, ce qui est
        le comportement attendu d'un groupe froid arrete.
        """
        if self._compressor_failed:
            return (
                float(self.param("compressor_failure_rise_per_sample")),
                float(self.param("compressor_failure_humidity_rise_per_sample")),
            )
        if self._defrost_samples_left > 0:
            return (
                float(self.param("defrost_rise_per_sample")),
                float(self.param("defrost_humidity_rise_per_sample")),
            )
        if self._door_samples_left > 0:
            return (
                float(self.param("door_rise_per_sample")),
                float(self.param("door_humidity_rise_per_sample")),
            )
        return 0.0, 0.0

    def _evaluate(self, temperature: float, humidity: float) -> tuple[str, str | None]:
        """Statut et code d'anomalie de l'echantillon.

        L'ordre de priorite suit la causalite : la **cause** prime toujours sur
        son **symptome**. Une porte ouverte qui fait monter la temperature a
        -17 °C est un evenement d'exploitation (`COLD_CHAIN_DOOR_OPEN`), pas une
        defaillance de la chaine du froid. Codee de cette facon, une regle
        d'alerte peut reagir a l'evenement et l'operateur est prevenu de ce qui
        se passe reellement.
        """
        temp_warning = float(self.param("temperature_warning_threshold"))
        temp_critical = float(self.param("temperature_critical_threshold"))
        humidity_warning = float(self.param("humidity_warning_threshold"))
        humidity_critical = float(self.param("humidity_critical_threshold"))

        # 1. Causes en cours.
        if self._compressor_failed:
            return STATUS_CRITICAL, CODE_COMPRESSOR_FAILURE
        if self._defrost_samples_left > 0:
            # Le defivrage fait legitimement monter la temperature hors
            # consigne : la plage de validite ne doit pas s'appliquer, sinon
            # chaque passage automatique du groupe froid declencherait une
            # fausse alerte de rupture de chaine du froid.
            return STATUS_WARNING, CODE_DEFROST
        if self._door_samples_left > 0:
            return STATUS_WARNING, CODE_DOOR_OPEN

        # 2. Symptoms, dans un regime d'exploitation normal.
        if temperature > temp_critical:
            return STATUS_CRITICAL, CODE_TEMP_CRITICAL
        if temperature > temp_warning:
            return STATUS_WARNING, CODE_TEMP_HIGH
        if humidity > humidity_critical:
            return STATUS_CRITICAL, CODE_HUMIDITY_HIGH
        if humidity > humidity_warning:
            return STATUS_WARNING, CODE_HUMIDITY_HIGH
        return STATUS_OK, None

    def _measure(self) -> tuple[dict[str, Any], str, str | None]:
        self._update_events()

        temperature_drift, humidity_drift = self._drifts()
        temperature = self._temperature.step(drift=temperature_drift)
        humidity = self._humidity.step(drift=humidity_drift)

        status, anomaly_code = self._evaluate(temperature, humidity)
        # Redondance defensive : garantit que la coherence entre le statut et
        # la presence d'un code d'anomalie tient meme si un seuil est ajoute
        # ulterieurement.
        if anomaly_code is not None:
            status = worst_status(status, STATUS_WARNING)

        payload = {
            "temperature": round(temperature, 2),
            "humidity": round(humidity, 2),
        }
        return payload, status, anomaly_code
