"""Capteur Ligne de production (mise en boite) - famille `production_line`.

Ce capteur ne publie pas des mesures mais des **compteurs**. La distinction
n'est pas cosmetique, elle est structurante pour tout le reste du pipeline :

* `units_processed` et `defective_units` sont **monotones croissants**. Toute
  non-monotonie est un defaut de donnees, jamais un fait industriel. La
  regle de qualite de la Semaine 2 s'appuiera sur cet invariant.
* Les compteurs n'avancent que lorsque la machine est `RUNNING`. Cet invariant
  suffit a reconstruire l'historique de production (et donc l'OEE) a partir du
  seul flux, sans aucune information complementaire.

La cadence est une cadence **moyenne** autour de laquelle la production
reelle oscille : le simulateur ajoute a chaque echantillon une expectation
reelle (cadence nominale modulee par un bruit de cadence borne) et n'impute sur
les compteurs que la part entiere de cette expectation, en reportant la
fraction residuelle a l'echantillon suivant. Ce report est indispensable, et
non un detail d'ecriture : sans lui, l'arrondi absorberait completement le
bruit de cadence et **figerait** les compteurs.
"""

from __future__ import annotations

import random
from collections import deque
from typing import Any

from .base import STATUS_CRITICAL, STATUS_OK, STATUS_WARNING, Sensor, SensorConfig

# Codes d'anomalie (dictionnaire de donnees, §4.3).
CODE_DEFECT_BURST = "PRODUCTION_DEFECT_BURST"
CODE_MACHINE_FAULT = "PRODUCTION_MACHINE_FAULT"
CODE_UNPLANNED_STOP = "PRODUCTION_UNPLANNED_STOP"

# Etats de la machine.
STATUS_RUNNING = "RUNNING"
STATUS_IDLE = "IDLE"
STATUS_CLEANING = "CLEANING"
STATUS_FAULT = "FAULT"
STATUS_MAINTENANCE = "MAINTENANCE"

#: Etats considered comme "productif" : c'est la seule condition sous laquelle
#: les compteurs de production avancent.
PRODUCING_STATES = frozenset({STATUS_RUNNING})


class ProductionLineSensor(Sensor):
    """Ligne de mise en boite : compteurs de production et etat machine."""

    sensor_type = "production_line"

    def __init__(self, config: SensorConfig, rng: random.Random, interval_seconds: float) -> None:
        super().__init__(config, rng, interval_seconds)

        # Compteurs demarrant a une valeur plausible : une ligne ne part pas
        # de zero au demarrage du simulateur, elle a deja produit.
        self._units_processed = int(self.param("initial_units_processed"))
        self._defective_units = int(self.param("initial_defective_units"))

        # Part fractionnaire de production "en cours de realisation". Voir
        # `_produce` : sans report fractionnel, le bruit de cadence serait
        # entierement absorbe par l'arrondi et le compteur `units_processed`
        # avancerait d'un pas parfaitement constant.
        self._production_carry = 0.0

        # Part fractionnaire de rebut "en cours de realization". Voir
        # `_count_defects` : sans elle, un taux de rebut de 1,2 % applique a
        # 2 boites par echantillon ne produirait *aucun* rejet (loi de Poisson
        # de moyenne 0,024), et le compteur resterait bloque a sa valeur
        # initiale pendant toute la session.
        self._defect_carry = 0.0

        # Fenetre glissante de controle du taux de rebut (controle statistique
        # type p-chart). Chaque element est le couple (unites, rebuts) d'un
        # echantillon. La fenetre est elaguee par nombre d'unites plutot que
        # par nombre d'echantillons, afin de couvrir la meme quantite de
        # production quel que soit l'intervalle d'echantillonnage choisi.
        self._rate_window: deque[tuple[int, int]] = deque()

        self._machine_status = STATUS_RUNNING
        self._status_samples_left = 0

        # Rafale de rebuts en cours (taux de rebut anormalement eleve).
        self._defect_burst_left = 0
        self._defect_burst_rate = float(self.param("defect_burst_rate"))

    # -- Machine a etats ------------------------------------------------------
    def _change_status(self, status: str, samples: int) -> None:
        """Fait basculer la machine dans un nouvel etat pour une duree donnee."""
        if status == STATUS_FAULT:
            self._log.error("%s : arret sur incident machine", self.sensor_id)
        self._machine_status = status
        self._status_samples_left = samples

    def _update_machine_state(self) -> None:
        """Fait avancer l'etat de la machine et declenche les transitions."""
        if self._status_samples_left > 0:
            self._status_samples_left -= 1

        if self._status_samples_left <= 0 and self._machine_status != STATUS_RUNNING:
            # Fin de l'arret : la ligne repart en production. Une reprise apres
            # panne est plus rapide qu'un arret planifie.
            self._change_status(STATUS_RUNNING, 0)
            return

        if self._status_samples_left > 0 or self._machine_status != STATUS_RUNNING:
            return

        # --- Ligne en production : transitions d'etat aleatoires -------------
        if self._rng.random() < float(self.param("fault_probability")):
            self._change_status(STATUS_FAULT, self._rng.randint(
                int(self.param("fault_min_samples")), int(self.param("fault_max_samples"))
            ))
        elif self._rng.random() < float(self.param("cleaning_probability")):
            # Rince-ligne CIP entre deux series : arret **prevu**, donc
            # maintenance de l'equipement et non incident.
            self._change_status(STATUS_CLEANING, self._rng.randint(
                int(self.param("cleaning_min_samples")), int(self.param("cleaning_max_samples"))
            ))
        elif self._rng.random() < float(self.param("unplanned_stop_probability")):
            self._change_status(STATUS_IDLE, self._rng.randint(
                int(self.param("idle_min_samples")), int(self.param("idle_max_samples"))
            ))

    # -- Production -----------------------------------------------------------
    def _resolve_defect_rate(self) -> float:
        """Determine le taux de rebut applicable a l'echantillon courant.

        Fait avancer la rafale en cours et en declenche une nouvelle si
        l'echantillon le demande. Ce tirage est volontairement isole de la
        production elle-meme : la progression d'une rafale ne doit pasdependre du fait qu'une boite ait chance d'etre produite sur
        l'echantillon.

        :return: taux de rebut sur l'intervalle [0, 1].
        """
        if self._defect_burst_left > 0:
            self._defect_burst_left -= 1
            return self._defect_burst_rate

        defect_rate = float(self.param("base_defect_rate"))
        if self._rng.random() < float(self.param("defect_burst_probability")):
            self._defect_burst_left = self._rng.randint(
                int(self.param("defect_burst_min_samples")),
                int(self.param("defect_burst_max_samples")),
            )
            self._defect_burst_rate = self._rng.uniform(
                defect_rate * 3.0, float(self.param("defect_burst_max_rate"))
            )
            self._log.warning(
                "%s : rafale de rebuts detectee (%d echantillons)",
                self.sensor_id, self._defect_burst_left,
            )
            return self._defect_burst_rate
        return defect_rate

    def _produce(self) -> int:
        """Produit (et compte) les boites du pas de temps courant.

        La production est d'abord calculee en **valeur reelle** — cadence
        nominale ramenee a l'intervalle d'echantillonnage, modulee par le
        bruit de cadence — puis convertie en entier par **report de fraction
        residuelle** : on n'impute que la part entiere de l'expectation et on
        conserve le reste pour l'echantillon suivant.

        Ce report n'est pas un detail d'ecriture, c'est une correction de
        modele. L'ecriture intuitive `int(round(nominal * variation))` est
        fausse sur deux points :

        1. **la variation est absorbee.** A cadence nominale entiere (3600
           boites/h a 2 s d'intervalle), le bruit de +/- 4 % produit une
           expectation comprise entre 1,92 et 2,08, que l'arrondi ramene
           systematiquement a 2. `units_processed` avancerait alors de 2 a
           chaque echantillon, sans aucune variabilite : la production
           semblerait synthetique, ce qui est exactement ce qu'un modele
           d'apprentissage doit pouvoir distinguer d'une vraie cadence.
        2. **les compteurs se figent.** Des que l'intervalle passe sous la
           seconde, l'expectation tombe sous 0,5 et l'arrondi renvoie 0 : plus
           rien n'est produit, indefiniment.

        Le report fractionnel supprime les deux defauts : la cadence moyenne
        sur la duree reste exactement celle configuree, et la production
        devient irreguliere d'un echantillon a l'autre, comme sur une vraie
        ligne. C'est la meme technique que `_count_defects`, appliquee au
        numérateur plutot qu'a l'evenement.

        :return: le nombre entier de boites impute sur cet echantillon.
        """
        # Le taux de rebut est resolu avant toute sortie precoce, afin que la
        # rafale progresse au meme rythme que la machine, meme a l'arret.
        defect_rate = self._resolve_defect_rate()

        if self._machine_status not in PRODUCING_STATES:
            return 0

        # Cadence nominale ramenee a l'intervalle d'echantillonnage reel.
        nominal = float(self.param("units_per_hour")) * self._interval_hours

        # Facteur de cadence : bruit borne pour eviter les valeurs aberrantes.
        # Un coefficient de variation de ~4 % est typique d'une ligne
        # correctement reglee.
        variation = self._rng.uniform(
            1.0 - float(self.param("cadence_variation")),
            1.0 + float(self.param("cadence_variation")),
        )

        self._production_carry += nominal * variation
        produced = int(self._production_carry)
        self._production_carry -= produced

        if produced == 0:
            return 0

        defects = self._count_defects(produced, defect_rate)

        self._units_processed += produced
        self._defective_units += defects
        self._record_window_sample(produced, defects)
        return produced

    def _count_defects(self, produced: int, defect_rate: float) -> int:
        """Attribue les rejets de l'echantillon, report fractionnaire inclus.

        Le nombre de rejets est une **esperance** (`produced x taux`), pas un
        tirage de Bernoulli boite par boite. On accumule donc l'esperance dans
        un compteur reel, et l'on n'en convertit en entier que la part entiere,
        en conservant le reste pour l'echantillon suivant.

        L'integrite est exacte (`E[rejets] = Boxes x taux`) et le compteur
        reste un entier strictement monotone, conformement au contrat de
        donnees. Une telle accumulation s'appelle *carry* ou *report de
        fraction residuelle* : c'est la seule facon de representer un evenement
        rare quand le volume unitaire est faible, ce qui est precisement le cas
        d'une ligne de mise en boite de quelques unites par echantillon.

        :param produced: nombre de boites produites sur l'echantillon.
        :param defect_rate: taux de rebut, ramene a l'intervalle [0, 1].
        :return: nombre entier de rejets a imputer sur l'echantillon.
        """
        if produced <= 0 or defect_rate <= 0.0:
            return 0
        # Le taux est borne a 1 : c'est ce qui garantit l'invariant
        # `defective_units <= units_processed`. Comme `self._defect_carry` est
        # toujours strictement inferieur a 1 en entree de methode, on a
        # toujours `retour <= produced`, et l'invariant tient par construction.
        rate = min(defect_rate, 1.0)
        self._defect_carry += produced * rate
        whole = int(self._defect_carry)
        self._defect_carry -= whole
        return whole

    def _record_window_sample(self, units: int, defects: int) -> None:
        """Ajoute l'echantillon a la fenetre et elague les plus anciens.

        L'elagage se fait au niveau des **unites**, pas des echantillons : la
        fenetre doit representer les `defect_rate_window_units` dernieres
        boites produites, quelle que soit la cadence d'echantillonnage. Une
        fenetre en nombre d'echantillons couvrirait 10 fois plus de production
        a intervalle court, et les seuils ne declencheraient plus au bon moment.

        La derniere echantillon est toujours conserve : une fenetre vide ferait
        remonter artificiellement le taux a zero au demarrage de la ligne.
        """
        self._rate_window.append((units, defects))
        window_units = int(self.param("defect_rate_window_units"))
        total = sum(produced for produced, _ in self._rate_window)
        while total > window_units and len(self._rate_window) > 1:
            evicted, _ = self._rate_window.popleft()
            total -= evicted

    def _window_defect_rate(self) -> float:
        """Taux de rebut sur la fenetre glissante, en pourcentage.

        C'est cette grandeur, et non le taux cumule depuis la mise en service,
        qui est comparee aux seuils. Le taux cumule est une moyenne quasi
        figee : sur le million et demi de boites deja produites par la ligne,
        une rafale de plusieurs dizaines de boites ne le deplace que de
        quelques milliemes de point, si bien qu'aucun seuil ne serait jamais
        franchi. Le taux de rebut industriel se surveille au contraire sur une
        fenetre courte, ce que le controle statistique appelle une carte de
        controle par attributs (p-chart).
        """
        units = sum(produced for produced, _ in self._rate_window)
        if units <= 0:
            return 0.0
        defects = sum(rejected for _, rejected in self._rate_window)
        return 100.0 * defects / units

    def _defect_rate(self) -> float:
        """Taux de rebut cumule depuis la mise en service, en pourcentage.

        Conserve tel quel dans les payloads en aval (rendement cumule, FPY sur
        la totalite du lot) ; c'est le taux *fenetre* ci-dessus qui pilote le
        verdict de qualite.
        """
        if self._units_processed <= 0:
            return 0.0
        return 100.0 * self._defective_units / self._units_processed

    # -- Evaluation de la qualite ---------------------------------------------
    def _evaluate(self) -> tuple[str, str | None]:
        """Statut et code d'anomalie de l'echantillon.

        Priorite a la cause : un arret sur incident prime sur le taux de
        rebut, qui n'est observable que si la ligne tourne.
        """
        if self._machine_status == STATUS_FAULT:
            return STATUS_CRITICAL, CODE_MACHINE_FAULT
        if self._defect_burst_left > 0:
            return STATUS_WARNING, CODE_DEFECT_BURST
        if self._machine_status == STATUS_IDLE:
            return STATUS_WARNING, CODE_UNPLANNED_STOP

        # Escalade sur le taux de rebut de la fenetre. Une rafale franche le
        # seuil de WARNING des son apparition ; le seuil CRITICAL n'est
        # franchi qu'en fin de rafale, quand la fenetre est elle-meme
        # impregnee — ce qui reproduit fidelement la temporisation d'un
        # arret de carte de controle.
        window_rate = self._window_defect_rate()
        if window_rate > float(self.param("defect_rate_critical_threshold")):
            return STATUS_CRITICAL, CODE_DEFECT_BURST
        if window_rate > float(self.param("defect_rate_warning_threshold")):
            return STATUS_WARNING, CODE_DEFECT_BURST

        # Un nettoyage ou une maintenance planifiee ne sont pas des anomalies :
        # l'equipement fonctionne normalement, il est simplement indisponible.
        # Aucun declencheur de maintenance n'est configure pour cette famille
        # a ce jour ; la branche reste defensive, pour le cas ou le vocabulaire
        # d'etats serait etendu a la semaine 2.
        if self._machine_status in (STATUS_CLEANING, STATUS_MAINTENANCE):
            return STATUS_OK, None
        return STATUS_OK, None

    def _measure(self) -> tuple[dict[str, Any], str, str | None]:
        self._update_machine_state()
        self._produce()
        status, anomaly_code = self._evaluate()

        payload = {
            "units_processed": self._units_processed,
            "defective_units": self._defective_units,
            "machine_status": self._machine_status,
        }
        return payload, status, anomaly_code
