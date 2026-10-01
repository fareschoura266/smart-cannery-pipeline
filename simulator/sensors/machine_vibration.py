"""Capteur Vibration machine (maintenance predictive) - famille `machine_vibration`.

Ce capteur alimente un modele de maintenance predictive. Sa caracteristique
importante n'est pas la precision de chaque grandeur isolee, mais la
**correlation entre les trois grandeurs** : une defaillance de roulement ne
se manifeste pas par un seul signal, elle provoque une evolution coordonnee.

* l'amplitude vibration **croit** (degradation de l'etat de surface) ;
* la frequence dominante **migre** vers le pic caracteristique de defaut
  (BPFO/BPFI), par transfert d'energie spectrale depuis la frequence d'arbre ;
* la temperature du roulement **monte**, parce qu'un palier degrade dissipe
  plus et lubrifie moins.

Un jeu de donnees ou ces trois signaux seraient independants serait
inexploitable : le modele appris ne decouvrirait jamais la panne, puisque
aucune combinaison des signaux ne l'annoncercait. C'est la raison d'etre de
ce modele couples.

Le dimensionnement des seuils suit l'ISO 10816-3 pour la vitesse vibration
RMS, seule norme de reference exploitable par un exploitant industriel.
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
)

# Codes d'anomalie (dictionnaire de donnees, §4.4).
CODE_BEARING_DEGRADATION = "VIBRATION_BEARING_DEGRADATION"
CODE_BEARING_OVERHEAT = "VIBRATION_BEARING_OVERHEAT"
CODE_IMBALANCE = "VIBRATION_IMBALANCE"
CODE_MISALIGNMENT = "VIBRATION_MISALIGNMENT"

#: Seuils ISO 10816-3 (vitesse vibration RMS, mm/s).
ISO10816_ZONE_C = 2.8
ISO10816_ZONE_D = 4.5


class MachineVibrationSensor(Sensor):
    """Machine de conditionnement : amplitude, frequence et temperature."""

    sensor_type = "machine_vibration"

    def __init__(self, config: SensorConfig, rng: random.Random, interval_seconds: float) -> None:
        super().__init__(config, rng, interval_seconds)

        self._shaft_rpm = float(self.param("shaft_speed_rpm"))
        # Frequence de rotation de l'arbre : le pic dominant en regime sain.
        self._nominal_frequency = self._shaft_rpm / 60.0
        # Rapport de frequence d'un defaut de roulement type (BPFO). En
        # regime degrade, l'energie spectrale se concentre sur ce pic.
        self._bearing_defect_ratio = float(self.param("bearing_defect_frequency_ratio"))

        self._amplitude = MeanRevertingWalk(
            setpoint=float(self.param("baseline_amplitude")),
            # Bruit et rappel volontairement faibles : une mesure de vibration
            # est fortement auto-corrilee, c'est ce qui la rend predictible.
            noise_std=float(self.param("amplitude_noise_std")),
            reversion=float(self.param("amplitude_reversion")),
            min_value=0.0,
            max_value=float(self.param("max_amplitude")),
            rng=rng,
        )
        self._temperature = MeanRevertingWalk(
            setpoint=float(self.param("baseline_temperature")),
            noise_std=float(self.param("temperature_noise_std")),
            reversion=float(self.param("temperature_reversion")),
            min_value=float(self.param("min_temperature")),
            max_value=float(self.param("max_temperature")),
            rng=rng,
        )

        # Episode de degradation du roulement en cours.
        #
        # La degradation est modelisee comme un **episode borne**, et non comme
        # un etat absorbant : elle monte jusqu'a un maximum, s'y maintient
        # pendant un temps, puis le roulement est remplace et le regime
        # nominal est retabli. Un etat absorbant rendrait la machine
        # definitivement degradee apres le premier evenement, et les
        # echantillons suivants n'apporteraient plus aucune information : la
        # simulation deviendrait inexploitable.
        self._degradation = 0.0
        self._degradation_ramp_samples_left = 0
        self._degradation_hold_samples_left = 0
        self._degradation_peak = 0.0

        # Anomalies ponctuelles en cours, en echantillons restants.
        self._imbalance_left = 0
        self._misalignment_left = 0

    # -- Physique du defaut ---------------------------------------------------
    def _update_degradation(self) -> None:
        """Fait evoluer l'episode de degradation du roulement en cours.

        Trois temps : une montee lineaire jusqu'au pic, un maintien au niveau
        de pic (la machine fonctionne encore mais l'alerte doit deja etre partie),
        puis l'arret volontaire de l'episode apres remplacement du roulement.

        La phase de montee est plus rapide que la phase de maintien : c'est le
        comportement d'un defaut de roulement reel, ou l'evolution initiale est
        brutale mais ou l'equipement tient ensuite a un regime degrade
        constant tant que l'intervention n'a pas eu lieu.
        """
        if self._degradation_hold_samples_left > 0:
            self._degradation_hold_samples_left -= 1
            if self._degradation_hold_samples_left <= 0:
                self._log.info(
                    "%s : roulement remplace, retour au regime nominal", self.sensor_id
                )
                self._degradation = 0.0
                self._degradation_peak = 0.0
            return

        if self._degradation_ramp_samples_left > 0:
            self._degradation_ramp_samples_left -= 1
            ramp = 1.0 / float(self.param("degradation_ramp_samples"))
            self._degradation = min(1.0, self._degradation + ramp)
            if self._degradation_ramp_samples_left <= 0:
                # Palier de defaillance : la machine tourne au regime degrade.
                self._degradation = self._degradation_peak
                self._degradation_hold_samples_left = self._rng.randint(
                    int(self.param("degradation_hold_min_samples")),
                    int(self.param("degradation_hold_max_samples")),
                )
            return

        # Aucun episode en cours : on peut en declencher un nouveau.
        if self._rng.random() < float(self.param("bearing_failure_probability")):
            self._degradation_ramp_samples_left = int(self.param("degradation_ramp_samples"))
            self._degradation_peak = min(
                1.0, max(0.2, self._rng.gauss(0.8, 0.15))
            )
            self._log.warning(
                "%s : degradation de roulement detectee, maintenance predictive a prevoir",
                self.sensor_id,
            )

    def _update_transients(self) -> None:
        """Fait avancer les anomalies ponctuelles (desequilibre, alignement)."""
        if self._imbalance_left > 0:
            self._imbalance_left -= 1
        elif self._rng.random() < float(self.param("imbalance_probability")):
            self._imbalance_left = self._rng.randint(
                int(self.param("transient_min_samples")),
                int(self.param("transient_max_samples")),
            )
            self._log.info(
                "%s : desequilibre detecte (%d echantillons)",
                self.sensor_id, self._imbalance_left,
            )

        if self._misalignment_left > 0:
            self._misalignment_left -= 1
        elif self._rng.random() < float(self.param("misalignment_probability")):
            self._misalignment_left = self._rng.randint(
                int(self.param("transient_min_samples")),
                int(self.param("transient_max_samples")),
            )

    # -- Grandeurs ------------------------------------------------------------
    def _frequency(self) -> float:
        """Frequence dominante instantanee de la signature vibratoire.

        En regime sain, le pic est la frequence d'arbre. La degradation fait
        migrer le pic dominant vers la frequence de defaut de roulement : plus
        la degradation est avancee, plus le pic s'en approche. Un desalignement
        d'arbre ajoute un pic a 2x la frequence d'arbre, signature classique
        d'un desalignement.
        """
        if self._misalignment_left > 0:
            # Un desalignement se traduit par un pic marque a 2x l'arbre.
            return 2.0 * self._nominal_frequency

        if self._degradation <= 0.0:
            frequency = self._nominal_frequency
        else:
            # Interpolation entre la frequence d'arbre et la frequence de
            # defaut, avec une racine carree : la migration doit etre plus
            # marquee en fin de degradation qu'en debut, la detection
            # precoce reposant justement sur la phase de transition.
            target = self._nominal_frequency * self._bearing_defect_ratio
            weight = self._degradation ** 2
            frequency = self._nominal_frequency + (target - self._nominal_frequency) * weight

        # Derive de regime (glissement moteur, variation de charge).
        frequency += self._rng.gauss(
            0.0, float(self.param("frequency_noise_std")) * self._nominal_frequency
        )
        return frequency

    def _evaluate(
        self, amplitude: float, temperature: float
    ) -> tuple[str, str | None]:
        """Statut et code d'anomalie de l'echantillon.

        Priorite a la cause de novo : un desequilibre ponctuel est un
        desequilibre, meme s'il fait franchir un seuil ISO 10816-3.
        """
        if self._imbalance_left > 0:
            return STATUS_WARNING, CODE_IMBALANCE
        if self._misalignment_left > 0:
            return STATUS_WARNING, CODE_MISALIGNMENT
        if self._degradation > 0.0:
            # Un palier quichauffe degrade le lubrifiant bien avant que la
            # vibration ne soit spectaculaire : c'est le levier d'action le plus
            # precoce, d'ou un palier WARNING distinct du palier CRITICAL.
            if temperature > float(self.param("temperature_critical_threshold")):
                return STATUS_CRITICAL, CODE_BEARING_OVERHEAT
            if temperature > float(self.param("temperature_warning_threshold")):
                return STATUS_WARNING, CODE_BEARING_OVERHEAT
            return STATUS_WARNING, CODE_BEARING_DEGRADATION

        # Depassement des seuils du palier, evalues meme hors degradation en
        # cours. Le drapeau `_degradation` ne suffirait pas : a la fin d'un
        # episode, le roulement est remplace et le drapeau retombe a zero alors
        # que la temperature met plusieurs echantillons a redescendre. Publier
        # `OK` pour un palier encore chaud declarerait l'equipement sain avant
        # que le risque n'ait reellement disparu. Le risque physique, lui,
        # dure exactement aussi longtemps que la temperature.
        if temperature > float(self.param("temperature_critical_threshold")):
            return STATUS_CRITICAL, CODE_BEARING_OVERHEAT
        if temperature > float(self.param("temperature_warning_threshold")):
            return STATUS_WARNING, CODE_BEARING_OVERHEAT

        # Depassement ISO 10816-3 sans cause modelisee : l'amplitude ne peut
        # franchir ces seuils que si le roulement degrade, c'est donc la meme
        # anomalie, signalee directement par sa consequence metrologique.
        if amplitude > ISO10816_ZONE_D:
            return STATUS_CRITICAL, CODE_BEARING_DEGRADATION
        if amplitude > ISO10816_ZONE_C:
            return STATUS_WARNING, CODE_BEARING_DEGRADATION
        return STATUS_OK, None

    def _measure(self) -> tuple[dict[str, Any], str, str | None]:
        self._update_transients()
        self._update_degradation()

        # --- Amplitude -------------------------------------------------------
        # La degradation agit comme un DEPLACEMENT DE CONSIGNE, et non comme
        # une derive : l'etat d'equilibre de la machine s'est durablement
        # deplace, il ne subit pas une sollicitation passagere. C'est ce qui
        # evite la saturation immediate a la borne physique qu'une derive
        # cumulee provoquerait sur une grandeur peu repressive.
        self._amplitude.set_setpoint(
            float(self.param("baseline_amplitude"))
            + self._degradation * float(self.param("degradation_amplitude_gain"))
        )
        if self._imbalance_left > 0:
            self._amplitude.set_setpoint(self._amplitude.setpoint + float(
                self.param("imbalance_amplitude_gain")
            ))
        if self._misalignment_left > 0:
            self._amplitude.set_setpoint(self._amplitude.setpoint + float(
                self.param("misalignment_amplitude_gain")
            ))
        amplitude = self._amplitude.step()

        # --- Temperature du roulement ---------------------------------------
        self._temperature.set_setpoint(
            float(self.param("baseline_temperature"))
            + self._degradation * float(self.param("degradation_temperature_gain"))
        )
        if self._misalignment_left > 0:
            self._temperature.set_setpoint(self._temperature.setpoint + float(
                self.param("misalignment_temperature_gain")
            ))
        temperature = self._temperature.step()

        frequency = self._frequency()
        status, anomaly_code = self._evaluate(amplitude, temperature)

        payload = {
            "vibration_amplitude": round(amplitude, 2),
            "frequency": round(frequency, 2),
            "temperature": round(temperature, 2),
        }
        return payload, status, anomaly_code
