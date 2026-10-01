"""Capteur Autoclave (sterilisation) - famille `autoclave`.

La sterilisation est le point critique de controle (CCP) de la securite
alimentaire : un couple temps/temperature non tenu invalide le lot entier.
Ce capteur est donc le plus exigeant du simulateur en fidelite, et le seul
dont la dynamique est essentiellement **déterministe** : on ne tire pas une
temperature de sterilisation au hasard, on simule une machine a etats qui
monte en temperature, tient un palier, refroidit, puis evacue la vapeur.

La pression n'est pas un parametre libre : elle est **deduite de la
temperature** par la loi de saturation de l'eau (equation d'Antoine). Deux
consequences importantes :

* une lecture de pression coherente avec la lecture de temperature, ce qui
  est la realite physique d'une cuve a vapeur ;
* une chute de pression pendant le palier de sterilisation independamment
  detectable, puisque toute baisse de temperature la produirait aussi — on
  peut donc isoler une fuite d'une simple perte de regulation.
"""

from __future__ import annotations

import random
from typing import Any

from .base import STATUS_CRITICAL, STATUS_OK, STATUS_WARNING, Sensor, SensorConfig

# Codes d'anomalie (dictionnaire de donnees, §4.2).
CODE_LEAK = "AUTOCLAVE_LEAK_PRESSURE_DROP"
CODE_OVERTEMPERATURE = "AUTOCLAVE_OVERTEMPERATURE"
CODE_OVERPRESSURE = "AUTOCLAVE_OVERPRESSURE"
CODE_CYCLE_ABORTED = "AUTOCLAVE_CYCLE_ABORTED"
CODE_HOLD_UNDERRUN = "AUTOCLAVE_HOLD_UNDERRUN"

# Valeurs de la machine a etats (dictionnaire de donnees, §4.2).
PHASE_IDLE = "IDLE"
PHASE_HEATING = "HEATING"
PHASE_STERILIZING = "STERILIZING"
PHASE_COOLING = "COOLING"
PHASE_VENTING = "VENTING"
PHASE_FAULT = "FAULT"
PHASE_MAINTENANCE = "MAINTENANCE"

#: 1 bar = 750,062 mmHg (definition exacte, NIST 2002).
_MMHG_PER_BAR = 750.062

#: Jeux de coefficients de l'equation d'Antoine pour l'eau (P en mmHg, T en °C).
#: Deux jeux sont necessaires : le premier n'est valable que jusqu'a 100 °C,
#: le second couvre la plage de sterilisation jusqu'a 374 °C.
_ANTOINE_LOW = (8.07131, 1730.63, 233.426)  # 1 °C – 100 °C
_ANTOINE_HIGH = (8.14019, 1810.94, 244.485)  # 99 °C – 374 °C


def saturation_pressure_bar(temperature_c: float) -> float:
    """Pression de vapeur saturante de l'eau, en bar absolus.

    Utilise l'equation d'Antoine : ``log10(P_mmHg) = A - B / (C + T)``.

    A titre de verification, aux temperatures d'interet du simulateur :

    ==========================  ===================
    Temperature                 Pression saturante
    ==========================  ===================
    21 °C (ambiante)             0.025 bar
    60 °C                       0.197 bar
    100 °C                      1.014 bar
    121 °C (sterilisation)      2.044 bar
    ==========================  ===================
    """
    coefficients = _ANTOINE_LOW if temperature_c < 99.0 else _ANTOINE_HIGH
    a, b, c = coefficients
    pressure_mmhg = 10.0 ** (a - b / (c + temperature_c))
    return pressure_mmhg / _MMHG_PER_BAR


class AutoclaveSensor(Sensor):
    """Autoclave a vapeur : temperature, pression et etat du cycle."""

    sensor_type = "autoclave"

    def __init__(self, config: SensorConfig, rng: random.Random, interval_seconds: float) -> None:
        super().__init__(config, rng, interval_seconds)

        self._ambient = float(self.param("ambient_temperature"))
        self._target = float(self.param("target_temperature"))
        self._temperature = self._ambient
        # Composante d'air Piegee dans la cuve, constante et non condensable :
        # c'est elle qui porte la pression a ~1,0 bar lorsque la vapeur est
        # evacuee. Elle vaut la pression ambiante d'origine moins la faible
        # pression de vapeur residuelle.
        self._trapped_air = (
            float(self.param("atmospheric_pressure"))
            - saturation_pressure_bar(self._ambient)
        )

        self._phase = PHASE_IDLE
        self._phase_samples_left = self._rng.randint(
            int(self.param("idle_min_samples")), int(self.param("idle_max_samples"))
        )
        self._leak_samples_left = 0

    # -- Pression -------------------------------------------------------------
    def _pressure(self) -> float:
        """Pression absolue de la cuve deduite de sa temperature.

        Modele : ``P = P_air_echappee + (P_sat(T) - P_sat(T_ambiante))``.

        L'air non condensable reste dans la cuve a pression constante, et la
        vapeur ajoute sa propre pression de saturation. On obtient ainsi
        ~1,0 bar au repos et ~3,0 bar au palier de sterilisation, soit environ
        2,0 bar relatifs — les valeurs reelles d'un retort industriel.
        """
        delta = saturation_pressure_bar(self._temperature) - saturation_pressure_bar(
            self._ambient
        )
        return self._trapped_air + delta

    # -- Machine a etats ------------------------------------------------------
    def _enter(self, phase: str, samples: int | None = None) -> None:
        """Fait entrer la machine dans une nouvelle phase."""
        self._phase = phase
        if samples is None:
            samples = 0
        self._phase_samples_left = samples
        self._log.info(
            "%s : passage en phase %s%s",
            self.sensor_id,
            phase,
            f" ({samples} echantillons)" if samples else "",
        )

    def _trigger_fault(self, code: str) -> None:
        """Declenche un arret sur securite."""
        self._log.error("%s : ARRET SUR SECURITE (%s)", self.sensor_id, code)
        self._enter(PHASE_FAULT, self._rng.randint(
            int(self.param("fault_min_samples")), int(self.param("fault_max_samples"))
        ))

    def _start_hold(self) -> None:
        """Demarre le palier de sterilisation, en tirant sa duree."""
        samples = self._rng.randint(
            int(self.param("hold_min_samples")), int(self.param("hold_max_samples"))
        )
        self._enter(PHASE_STERILIZING, samples)

    def _advance_phase(self, pressure: float) -> None:
        """Fait evoluer la machine d'etat selon l'etat courant.

        L'invariant central du cycle est que l'on **ne quitte jamais** une
        phase pour une autre sans avoir verifie la grandeur de controle : on ne
        passe en palier que lorsque la temperature cible est atteinte, et on ne
        sort du palier qu'a son terme. Sans cela, la simulation produirait des
        cycles impossibles (montage en temperature instantanee, palier non tenu).
        """
        if self._phase_samples_left > 0:
            self._phase_samples_left -= 1

        if self._phase == PHASE_IDLE:
            if self._phase_samples_left <= 0 and self._rng.random() < float(
                self.param("cycle_start_probability")
            ):
                self._enter(PHASE_HEATING)
            return

        if self._phase == PHASE_HEATING:
            if self._temperature >= self._target - float(self.param("heating_tolerance")):
                self._start_hold()
            return

        if self._phase == PHASE_STERILIZING:
            # Fuite : la pression chute alors que la temperature est maintenue.
            if self._leak_samples_left > 0:
                self._leak_samples_left -= 1
                if self._leak_samples_left <= 0:
                    self._trigger_fault(CODE_LEAK)
            elif self._rng.random() < float(self.param("leak_probability")):
                self._leak_samples_left = self._rng.randint(
                    int(self.param("leak_min_samples")), int(self.param("leak_max_samples"))
                )
                self._log.warning(
                    "%s : chute de pression detectee en palier (%d echantillons)",
                    self.sensor_id, self._leak_samples_left,
                )
            if self._phase_samples_left <= 0 and self._leak_samples_left <= 0:
                self._enter(
                    PHASE_COOLING,
                    self._rng.randint(
                        int(self.param("cooling_min_samples")),
                        int(self.param("cooling_max_samples")),
                    ),
                )
            return

        if self._phase == PHASE_COOLING:
            if self._temperature <= float(self.param("venting_temperature")):
                self._enter(PHASE_VENTING, self._rng.randint(
                    int(self.param("venting_min_samples")),
                    int(self.param("venting_max_samples")),
                ))
            return

        if self._phase == PHASE_VENTING:
            if self._temperature <= float(self.param("release_temperature")):
                # Fin de cycle : le groupe est consigne pour verification, ce
                # qui alimente la disponibilite de l'equipement.
                self._enter(PHASE_MAINTENANCE, self._rng.randint(
                    int(self.param("maintenance_min_samples")),
                    int(self.param("maintenance_max_samples")),
                ))
            return

        if self._phase == PHASE_MAINTENANCE:
            if self._phase_samples_left <= 0:
                self._enter(PHASE_IDLE, self._rng.randint(
                    int(self.param("idle_min_samples")),
                    int(self.param("idle_max_samples")),
                ))
            return

        if self._phase == PHASE_FAULT:
            if self._phase_samples_left <= 0:
                self._log.info("%s : acquittement de l'arret, retour au repos", self.sensor_id)
                self._enter(PHASE_IDLE, self._rng.randint(
                    int(self.param("idle_min_samples")),
                    int(self.param("idle_max_samples")),
                ))
            return

    # -- Dynamique thermique --------------------------------------------------
    def _advance_temperature(self) -> None:
        """Fait evoluer la temperature de la cuve selon la phase courante.

        Chaque phase a sa propre loi : rampee lineaire en montee, relaxation
        vers la consigne en palier, refroidissement regule, puis retour
        exponentiel a l'ambiante pendant l'evacuation de la vapeur. Un bruit de
        mesure est ajoute partout : une sonde reelle n'est jamais parfaite.
        """
        noise = self._rng.gauss(0.0, float(self.param("temperature_noise_std")))

        if self._phase == PHASE_HEATING:
            # Approche modulee : le bruleur module sa puissance pour ne pas
            # overshooter la consigne. Sans ce pilotage, la rampe a
            # `heating_rate` par echantillon franchirait la cible de plusieurs
            # degres d'un seul coup (jusqu'a 6 °C a 6,2 °C par echantillon),
            # ce qui est numeriquement reproductible mais physiquement faux :
            # un regulateur de procede ne laisse pas la temperature depasser
            # de 5 °C la consigne.
            tolerance = float(self.param("heating_tolerance"))
            distance = (self._target - self._temperature) + tolerance
            rate = float(self.param("heating_rate"))
            step = rate if distance > rate else max(distance, 0.0)
            self._temperature += step + noise
        elif self._phase == PHASE_STERILIZING:
            # Relaxation vers la consigne : le regulateur de l'equipement
            # corrige en permanence l'ecart residuel.
            self._temperature += (
                (self._target - self._temperature) * float(self.param("hold_gain"))
                + noise
            )
        elif self._phase == PHASE_COOLING:
            self._temperature -= float(self.param("cooling_rate")) + noise
        else:
            # VENTING, IDLE, MAINTENANCE, FAULT : retour a l'ambiante.
            self._temperature += (
                (self._ambient - self._temperature) * float(self.param("venting_gain")) + noise
            )

        self._temperature = round(
            min(max(self._temperature, float(self.param("min_temperature"))),
                float(self.param("max_temperature"))),
            2,
        )

    # -- Evaluation de la qualite ---------------------------------------------
    def _evaluate(self, pressure: float) -> tuple[str, str | None]:
        """Statut et code d'anomalie de l'echantillon."""
        if self._leak_samples_left > 0:
            return STATUS_CRITICAL, CODE_LEAK
        if self._temperature > float(self.param("over_temperature_threshold")):
            return STATUS_CRITICAL, CODE_OVERTEMPERATURE
        if pressure > float(self.param("over_pressure_threshold")):
            return STATUS_CRITICAL, CODE_OVERPRESSURE
        if self._phase == PHASE_FAULT:
            return STATUS_CRITICAL, CODE_CYCLE_ABORTED
        if self._phase == PHASE_STERILIZING:
            # Palier non tenu : sans temperature ni pression suffisantes, la
            # valeur F0 exigeee n'est pas atteinte. C'est une non-conformite
            # qualite, pas une panne materielle.
            if (
                self._temperature < float(self.param("hold_min_temperature"))
                or pressure < float(self.param("hold_min_pressure"))
            ):
                return STATUS_WARNING, CODE_HOLD_UNDERRUN
        return STATUS_OK, None

    def _measure(self) -> tuple[dict[str, Any], str, str | None]:
        # 1. Evolution de la temperature.
        self._advance_temperature()

        # 2. Pression, eventuellement abaissee par une fuite en cours.
        pressure = self._pressure()
        if self._leak_samples_left > 0:
            pressure -= float(self.param("leak_pressure_drop_per_sample")) * self._leak_samples_left
        pressure = round(min(max(pressure, float(self.param("min_pressure"))),
                             float(self.param("max_pressure"))), 2)

        # 3. Transitions de phase (peuvent declencher une panne).
        self._advance_phase(pressure)

        # 4. Qualite, evaluee sur l'etat *resultant* de l'echantillon.
        status, anomaly_code = self._evaluate(pressure)

        payload = {
            "temperature": self._temperature,
            "pressure": pressure,
            "cycle_status": self._phase,
        }
        return payload, status, anomaly_code
