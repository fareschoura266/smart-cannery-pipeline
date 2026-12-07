"""Calcul du TRS / OEE en temps réel — Smart Cannery Pipeline (Semaine 2).

Définition retenue
------------------
Le TRS (*Taux de Rendement Synthétique*, TRM en anglais) décompose la
performance d'une ligne en **trois pertes indépendantes**, et non en une
mesure unique :

.. math::

    \\mathrm{TRS} = D \\times P \\times Q

===========  =====================================================  ===========
Facteur      Ce qu'il mesure                                    Rôle du simulateur
===========  =====================================================  ===========
``D``        **Disponibilité** : temps où la ligne a réellement    `machine_status`
             tourné, rapporté au temps de production planifié.    == "RUNNING"
``P``        **Performance** : débit réel rapporté au débit      `units_processed`
             idéal de la ligne.                                   et cadence nominale
``Q``        **Qualité** : part de boîtes conformes parmi celles  `defective_units`
             produites.
===========  =====================================================  ===========

La multiplication n'est pas une commodité mathématique : elle signifie que les
trois pertes se cumulent. Une ligne à 100 % de disponibilité mais qui ne
produit que la moitié de sa cadence a un TRS de 50 %, pas de 100 %. C'est ce qui
rend le TRS actionnable — on sait **où** chercher le gain.

Pourquoi ce module n'importe pas PySpark
----------------------------------------
Exactement comme `streaming/alerts.py` : les formules sont ici en Python pur,
testables en quelques millisecondes sans JVM, sans cluster et sans Kafka.
`streaming/jobs/stream_oee.py` ne fait que porter ces valeurs dans une UDF ou
un `foreachBatch`. Une formule implémentée deux fois — une fois en SQL Spark,
une fois dans un test — diverge au premier correctif oublié de l'un des deux
côtés.

La fenêtre temporelle
---------------------
Tous les indicateurs sont exprimés **par fenêtre** (par exemple 5 minutes) et non
en cumul depuis la mise en service. Un TRS cumulé converge lentement et masque
dès lors une panne : après un arrêt de dix minutes, le TRS journalier ne bouge
que de quelques pour cent, alors que la fenêtre de cinq minutes passe à zéro
immédiatement. Le TRS journalier reste pertinent pour un tableau de bord, mais
il ne doit pas être l'indicateur d'alerte.

Deux IEC/TPM d'appui
--------------------
Le TPM (*Throughput Per Minute*, débit par minute) ramène la production sur le
temps où la ligne **tourne**, et non sur le temps de la fenêtre. Il est donc
indépendant de la disponibilité : deux lignes de même cadence mais dont l'une
s'arrête la moitié du temps ont le même TPM, et c'est le D qui les distingue.
""" 

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Mapping

# ---------------------------------------------------------------------------
# Classement du TRS
# ---------------------------------------------------------------------------
#: Seuils de classement, issus des référentiels TPM/OEE communément cités
#: (Vorne, Nakajima, TPM). Le nommage est celui du monde industriel, pas une
#: traduction : « world class » est le terme que les équipes OEE utilisent dans
#: leurs réunions, et les supports le traduisent rarement.
OEE_WORLD_CLASS = 0.85
OEE_ACCEPTABLE = 0.60

CLASS_WORLD_CLASS = "WORLD_CLASS"
CLASS_ACCEPTABLE = "ACCEPTABLE"
CLASS_IMPROVEMENT = "IMPROVEMENT_NEEDED"
CLASS_INDETERMINATE = "INDETERMINATE"

#: Le libellé des deux derniers facteurs, quand la ligne n'a rien produit.
#: « 0 % de qualité » serait faux : une ligne à l'arrêt n'a pas produit de
#: boîtes défectueuses, elle n'en a produit aucune. La distinction compte pour
#: un tableau de bord, qui doit pouvoir dire *pourquoi* il n'y a rien à afficher.
FACTOR_NOT_APPLICABLE = "N/A"


@dataclass(frozen=True)
class OeeThresholds:
    """Seuils et cadence de référence du calcul de TRS.

    :param ideal_units_per_hour: cadence théorique de la ligne en regime
        nominal. C'est le dénominateur de la Performance. Elle doit provenir de
        la configuration du produit, jamais être estimée sur les données
        observées : sinon la Performance vaudrait par construction 1,0 et le
        facteur ne mesurerait plus rien.
    :param production_window_seconds: durée de la fenêtre d'analyse, en
        secondes. Sert à normaliser la disponibilité lorsque le nombre
        d'échantillons ne couvre pas exactement la fenêtre (démarrage du job en
        cours de fenêtre, capteur Added en cours de route).
    """

    ideal_units_per_hour: float = 3600.0
    production_window_seconds: float = 300.0

    def validate(self) -> None:
        """Vérifie que les paramètres rendent le calcul possible.

        Une cadence idéale nulle provoquerait une division par zéro dans la
        Performance ; une fenêtre nulle ferait de même dans la Disponibilité.
        L'erreur est levée au demarrage du job, pas au milieu d'une fenêtre.
        """
        if self.ideal_units_per_hour <= 0:
            raise ValueError(
                f"cadence ideale invalide : {self.ideal_units_per_hour} "
                "(doit etre strictement positive)"
            )
        if self.production_window_seconds <= 0:
            raise ValueError(
                f"duree de fenetre invalide : {self.production_window_seconds} "
                "(doit etre strictement positive)"
            )


DEFAULT_THRESHOLDS = OeeThresholds()


@dataclass(frozen=True)
class OeeResult:
    """Résultat du calcul de TRS pour une fenêtre et un équipement.

    Les trois facteurs sont dans [0, 1] et le TRS est leur produit. Chacun peut
    valoir ``None`` lorsque le facteur n'a pas de sens sur la fenêtre
    observée — typiquement la Qualité quand aucune boîte n'a été produite. Un
    ``None`` est distinct de ``0.0`` : il signifie « non mesurable », et non
    « catastrophique ».
    """

    availability: float | None
    performance: float | None
    quality: float | None
    oee: float
    classification: str

    #: Volumes observés, conserves pour l'explicabilite. Un TRS sans ses volumes
    #: sources est inexploitable en audit : on ne peut ni le verifier ni
    #: expliquer sa variation.
    units_produced: int = 0
    defective_units: int = 0
    running_seconds: float = 0.0
    total_seconds: float = 0.0
    warnings: tuple[str, ...] = ()

    @property
    def is_measurable(self) -> bool:
        """Vrai si les trois facteurs sont calculables sur la fenêtre."""
        return (
            self.availability is not None
            and self.performance is not None
            and self.quality is not None
        )

    def to_row(self) -> dict[str, Any]:
        """Ligne Postgres prête à insérer dans ``realtime_oee``.

        Les clés correspondent exactement aux colonnes de
        ``warehouse/init.sql``.
        """
        return {
            "availability": self.availability,
            "performance": self.performance,
            "quality": self.quality,
            "oee": self.oee,
            "classification": self.classification,
            "units_produced": self.units_produced,
            "defective_units": self.defective_units,
            "running_seconds": self.running_seconds,
            "total_seconds": self.total_seconds,
            "warnings": list(self.warnings),
        }


def classify(oee: float | None) -> str:
    """Classe un TRS selon les seuils de référence.

    :param oee: TRS dans [0, 1], ou ``None`` si non mesurable.
    """
    if oee is None or not math.isfinite(oee):
        return CLASS_INDETERMINATE
    if oee >= OEE_WORLD_CLASS:
        return CLASS_WORLD_CLASS
    if oee >= OEE_ACCEPTABLE:
        return CLASS_ACCEPTABLE
    return CLASS_IMPROVEMENT


def _clamp_unit(value: float) -> float:
    """Ramène une valeur dans [0, 1]."""
    return min(1.0, max(0.0, value))


def availability(running_seconds: float, total_seconds: float) -> float | None:
    """Disponibilité : fraction du temps où la ligne a réellement tourné.

    La convention est celle du TPM : une **micro-arrêt** ne retire pas la
    période correspondante du temps de production planifié. Juger la disponibilité
    sur un pas de temps fini transformerait chaque interruption d'une seconde en
    perte totale.

    :return: ratio dans [0, 1], ou ``None`` si la fenêtre n'a aucune durée
        mesurable — auquel cas aucun ratio ne peut être avancé.
    """
    if total_seconds is None or total_seconds <= 0:
        return None
    if running_seconds < 0:
        running_seconds = 0.0
    if running_seconds > total_seconds:
        running_seconds = total_seconds
    return _clamp_unit(running_seconds / total_seconds)


def performance(units_produced: float, running_seconds: float,
                thresholds: OeeThresholds = DEFAULT_THRESHOLDS) -> float | None:
    """Performance : débit réel rapporté au débit idéal de la ligne.

    .. math::

        P = \\frac{N_{\\text{produites}}}
                  {\\text{cadence ideale} \\times \\frac{t_{\\text{marche}}}{3600}}

    Le dénominateur est exprimé en boîtes, non en secondes : le rapport est donc
    directement la fraction de la cadence théorique atteinte.

    :return: ratio dans [0, 1] — le résultat est **plafonné à 1**. Un dépassement
        n'est pas un gain de performance : il traduit une cadence idéale mal
        déclarée, ou un comptage artefactuel. Laisser passer 1,15 produirait un
        TRS supérieur à 100 %, ce qui n'a pas de sens et rendrait les tableaux de
        bord comparables entre sites impossibles.
        ``None`` si la ligne n'a pas tourné, car aucune cadence n'a alors été
        tenue.
    """
    if running_seconds <= 0:
        return None
    ideal_units = (
        thresholds.ideal_units_per_hour * running_seconds / 3600.0
    )
    if ideal_units <= 0:
        return None
    if units_produced <= 0:
        return 0.0
    return _clamp_unit(units_produced / ideal_units)


def quality(units_produced: int, defective_units: int) -> float | None:
    """Qualité : part de boîtes conformes parmi les boîtes produites.

    .. math::

        Q = \\frac{N_{\\text{produites}} - N_{\\text{rejetées}}}
                  {N_{\\text{produites}}}

    :return: ratio dans [0, 1], ou ``None`` si aucune boîte n'a été produite.
        Le numérateur est borné à zéro : si des compteurs incohérents donnaient
        plus de rebuts que de produits, la qualité n'est pas négative, elle est
        **invalide**. La valeur 0,0 signale un taux de rebut de 100 %, et non
        une corruption de compteur ; la distinction est faite par l'appelant,
        qui compare les volumes.
    """
    if units_produced <= 0:
        return None
    good_units = units_produced - defective_units
    if good_units < 0:
        good_units = 0
    return _clamp_unit(good_units / units_produced)


def compute_oee(
    units_produced: int,
    defective_units: int,
    running_seconds: float,
    total_seconds: float,
    thresholds: OeeThresholds = DEFAULT_THRESHOLDS,
) -> OeeResult:
    """Calcule le TRS complet d'une fenêtre.

    :param units_produced: production **de la fenêtre**, et non le compteur
        cumulé. C'est la différence entre un TRS lisible et un TRS qui décroît
        sans que rien n'ait changé. Le job de streaming est responsable de la
        conversion compteur → incrément de fenêtre.
    :param defective_units: rebuts de la fenêtre, même base.
    :param running_seconds: temps de marche cumulé sur la fenêtre.
    :param total_seconds: durée totale de la fenêtre.
    :return: un `OeeResult` complet, TRS compris.

    Le TRS est calculé même lorsque certains facteurs sont indéterminés, en ne
    multipliant que les facteurs mesurables et en propageant l'absence comme un
    facteur nul. Raison : un tableau de bord affichant « TRS indisponible » sur
    une ligne arrêtée depuis une heure masque précisément la panne qu'il devrait
    montrer. Un TRS de 0,0 avec `classification = INDETERMINATE` et des
    `warnings` explicites informe l'exploitant ; une cellule vide l'informe de
    rien.
    """
    warnings: list[str] = []

    if units_produced < 0 or defective_units < 0:
        warnings.append("compteur negatif detecte, valeur traitee comme nulle")
        units_produced = max(0, units_produced)
        defective_units = max(0, defective_units)

    if defective_units > units_produced:
        warnings.append(
            f"rebuts ({defective_units}) superieurs a la production "
            f"({units_produced}) : compteurs incoherents"
        )
        defective_units = units_produced

    factor_availability = availability(running_seconds, total_seconds)
    factor_performance = performance(units_produced, running_seconds, thresholds)
    factor_quality = quality(units_produced, defective_units)

    for name, value in (
        ("disponibilite", factor_availability),
        ("performance", factor_performance),
        ("qualite", factor_quality),
    ):
        if value is None:
            warnings.append(f"{name} non mesurable sur la fenetre")

    measured = [
        value for value in
        (factor_availability, factor_performance, factor_quality)
        if value is not None
    ]
    oee = math.prod(measured) if measured else 0.0
    oee = _clamp_unit(oee)

    if not measured:
        warnings.append("aucun facteur mesurable : TRS reporte a 0 par convention")

    return OeeResult(
        availability=factor_availability,
        performance=factor_performance,
        quality=factor_quality,
        oee=oee,
        classification=classify(oee if measured else None),
        units_produced=units_produced,
        defective_units=defective_units,
        running_seconds=max(0.0, running_seconds),
        total_seconds=max(0.0, total_seconds),
        warnings=tuple(warnings),
    )


def throughput_per_minute(
    units_produced: float, running_seconds: float
) -> float | None:
    """TPM : débit ramené au **temps de marche**, en boîtes par minute.

    Indépendant de la disponibilité par construction : c'est le facteur qui
    répond à « la ligne produit-elle à la bonne vitesse **quand elle tourne** »,
    la Disponibilité répondant à « tourne-t-elle assez longtemps ». Les deux
    ensemble expliquent le TRS mieux que lui seul.
    """
    if running_seconds <= 0:
        return None
    return units_produced / (running_seconds / 60.0)


def counter_deltas(
    first_units: int | None,
    last_units: int | None,
    first_defects: int | None,
    last_defects: int | None,
) -> tuple[int, int, bool]:
    """Convertit des compteurs cumulés en incréments de fenêtre.

    :param first_units: valeur du compteur `units_processed` en début de fenêtre.
        Sur un flux de données, c'est le `min` de la fenêtre — les compteurs du
        contrat étant monotones (dictionnaire v1.0.0, §4.3).
    :param last_units: même compteur en fin de fenêtre (``max``).
    :param first_defects, last_defects: idem pour `defective_units`.
    :return: ``(unites_produites, rebuts, rupture_de_session)``.

    .. important::
       **Rupture de session.** Les compteurs sont monotones *à l'intérieur d'une
       session de production* seulement. Le dictionnaire v1.0.0 documente
       explicitement (§4.3) que le simulateur repart de `initial_*` à chaque
       lancement : un redémarrage fait donc repasser le compteur sous sa valeur
       précédente, et une différence naïvement calculée devient **négative**.
       Une production négative fausserait non seulement la fenêtre qui la
       contient, mais le TRS cumulé en aval. On la ramène donc à zéro, et on
       signale la rupture par le troisième booléen, pour que l'appelant puisse
       l'insérer dans `realtime_oee.warnings` plutôt que de l'ignorer
       silencieusement.
    """
    broken = False

    if first_units is None or last_units is None:
        return 0, 0, True
    if last_units < first_units:
        broken = True
    units = max(0, last_units - first_units)

    if first_defects is None or last_defects is None:
        defects = 0
    elif last_defects < first_defects:
        broken = True
        defects = 0
    else:
        defects = last_defects - first_defects

    if units == 0 and defects > 0:
        # Contre-sens arithmetique : impossible de rejeter plus de boites que
        # l'on n'en a produites. Le cas ne se produit pas dans une fenetre
        # correctement decoupee, et signale un probleme de fenetrage.
        defects = 0

    return units, defects, broken


def estimate_window_seconds(
    sample_count: int,
    known_interval_seconds: float | None,
    window_seconds: float,
) -> float:
    """Deduire la duree reellement couverte par une fenetre.

    Une fenetre de 5 minutes peut ne recevoir que 20 échantillons si le job a
    demarre il y a une minute, ou si la fenetre est encore ouverte. Comparer
    simplement le nombre d'échantillons au nombre attendu rendrait la
    Disponibilitéذباعiquement fausse.

    :param sample_count: nombre d'échantillon observes dans la fenetre.
    :param known_interval_seconds: cadence d'emission declaree, si elle est
        connue. Permet de reconstituer la duree exacte meme lorsque la fenetre
        n'est pas complete.
    :param window_seconds: duree nominale de la fenetre.
    :return: duree reellement couverte, bornee a la duree nominale.
    """
    if sample_count <= 0:
        return 0.0
    if known_interval_seconds and known_interval_seconds > 0:
        covered = sample_count * known_interval_seconds
    else:
        # Sans cadence connue, on ne peut pas dater : on suppose la fenetre
        # pleine, ce qui sous-estime la disponibilite mais ne l'invente pas.
        covered = window_seconds
    return min(window_seconds, max(0.0, covered))


def classify_statuses(statuses: Mapping[str, int] | None) -> float | None:
    """Dérive la disponibilité d'un décompte d'états de machine.

    :param statuses: effectifs par `machine_status` sur la fenêtre.
    :return: fraction du temps passé à ``RUNNING``, ou ``None`` si l'effectif
        total est nul.

    Le comptage par état est la voie naturelle en Spark : `groupBy(machine_status)
    .count()` donne un petit agrégat, et la somme des effectifs par état est
    exactement la durée de marche pondérée par la cadence d'échantillonnage.
    """
    if not statuses:
        return None
    total = sum(statuses.values())
    if total <= 0:
        return None
    return _clamp_unit(statuses.get("RUNNING", 0) / total)


__all__ = [
    "CLASS_ACCEPTABLE",
    "CLASS_IMPROVEMENT",
    "CLASS_INDETERMINATE",
    "CLASS_WORLD_CLASS",
    "DEFAULT_THRESHOLDS",
    "FACTOR_NOT_APPLICABLE",
    "OEE_ACCEPTABLE",
    "OEE_WORLD_CLASS",
    "OeeResult",
    "OeeThresholds",
    "availability",
    "classify",
    "classify_statuses",
    "compute_oee",
    "counter_deltas",
    "estimate_window_seconds",
    "performance",
    "quality",
    "throughput_per_minute",
]
