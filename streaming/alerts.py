"""Moteur de règles d'alerte temps réel — Smart Cannery Pipeline (Semaine 2).

Ce module contient **toute la logique métier d'alerte**, et uniquement cela.

Choix d'architecture délibéré : ce fichier **n'importe pas PySpark**. Il ne
manipule que des dictionnaires Python ordinaires et des dataclasses. Deux
conséquences, l'une et l'autre importantes :

1. les règles sont testables en une fraction de seconde, sans cluster Spark, sans
   JVM et sans Kafka — c'est ce qui permet à `tests/test_alerts.py` de valider
   les seuils métier dans la CI ;
2. il n'existe qu'**une seule** définition de chaque seuil, partagée entre les
   jobs Spark. Une règle dupliquée dans une UDF PySpark et dans un test
   diverge au premier correctif oublié de l'un des deux côtés.

L'adaptation au streaming (fenêtres glissantes, agrégats, écriture) est
déléguée aux jobs de `streaming/jobs/`, qui importent ce module.

Seuils et intervalles de validité
---------------------------------
Toutes les valeurs par défaut proviennent du dictionnaire de données v1.0.0
(`docs/data_dictionary.md`, §2.1 et §4). Elles sont regroupées dans des
dataclasses gelées, surchargeables à la construction : un test peut donc
vérifier une règle donnée avec un seuil personnalisé, sans muter d'état global
nini introduire d'ordre entre fichiers de test..

Portée de ce qui est émé
------------------------
Les règles évaluées ici portent sur la **valeur mesurée**, pas sur le verdict
`quality.status` du producteur. Les deux sont complémentaires : `quality.status`
résume l'analyse du capteur au moment de la mesure (Semaine 1), tandis que ces
règles portent sur des grandeurs recalculées sur des fenêtres et sur des
incohérences que le capteur, seul, ne peut pas voir (par exemple une pression
insuffisante *pendant* un palier de stérilisation, où la température est encore
correcte). Le code d'anomalie du producteur est repris tel quel comme source
additionnelle d'alerte, jamais comme autorité unique.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

# ---------------------------------------------------------------------------
# Gravité
# ---------------------------------------------------------------------------
SEVERITY_INFO = "INFO"
SEVERITY_WARNING = "WARNING"
SEVERITY_CRITICAL = "CRITICAL"

#: Ordre de gravité, du plus grave au moins grave. Permet de ne déclencher
#: qu'une seule alerte par grandeur et par fenêtre : à une température de
#: -10 °C, une alerte CRITICAL suffit et une alerte WARNING redondante
#: encombrerait l'exploitant sans rien lui apprendre.
_SEVERITY_ORDER: dict[str, int] = {
    SEVERITY_CRITICAL: 3,
    SEVERITY_WARNING: 2,
    SEVERITY_INFO: 1,
}


def max_severity(severities: Iterable[str]) -> str | None:
    """Retourne la gravité la plus forte de l'itérable, ou ``None`` si vide."""
    candidates = [s for s in severities if s in _SEVERITY_ORDER]
    if not candidates:
        return None
    return max(candidates, key=lambda s: _SEVERITY_ORDER[s])


# ---------------------------------------------------------------------------
# Alerte
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Alert:
    """Une anomalie métier détectée sur une télémétrie.

    L'identifiant est **déterministe** : il dérive du capteur, de la règle, de
    l'instant de mesure et de la gravité. Deux conséquencesdirectes :

    * la même anomalie rejouée (sémantique *at-least-once*, micro-batch
      rejoué après incident) produit **exactement la même clé**, donc un
      `INSERT ... ON CONFLICT DO UPDATE` dans PostgreSQL la rend idempotente —
      l'ingestion peut être rejouée sans jamais dupliquer une alerte ;
    * une alerte est traçable jusqu'au `message_id` du message qui l'a
      déclenchée, ce qui permet de remonter au produit concerné.
    """

    rule_code: str
    severity: str
    sensor_type: str
    sensor_id: str
    event_time: datetime
    message_id: str | None = None
    location: str | None = None
    observed: float | None = None
    threshold: float | None = None
    unit: str | None = None
    description: str = ""
    context: Mapping[str, Any] = field(default_factory=dict)

    @property
    def alert_id(self) -> str:
        """Identifiant stable de l'alerte, calculé à la demande."""
        stamp = self.event_time.astimezone(timezone.utc).isoformat(timespec="milliseconds")
        digest = hashlib.sha256(
            "|".join(
                [
                    self.rule_code,
                    self.sensor_id,
                    stamp,
                    self.severity,
                    _format_optional(self.observed),
                    _format_optional(self.threshold),
                ]
            ).encode("utf-8")
        ).hexdigest()
        return digest[:32]

    def to_row(self) -> dict[str, Any]:
        """Ligne Postgres prête à insérer dans ``alerts_log``.

        Les clés correspondent exactement aux colonnes de
        ``warehouse/init.sql``. Les types numériques sont convertis en
        ``float`` : psycopg refuse un ``Decimal`` pour une colonne ``DOUBLE
        PRECISION`` dans certains contextes, et un ``None`` doit rester ``None``
        (et non 0), pour distinguer « seuil non applicable » de « valeur nulle ».
        """
        return {
            "alert_id": self.alert_id,
            "rule_code": self.rule_code,
            "severity": self.severity,
            "sensor_type": self.sensor_type,
            "sensor_id": self.sensor_id,
            "location": self.location,
            "message_id": self.message_id,
            "event_time": self.event_time,
            "observed_value": float(self.observed) if self.observed is not None else None,
            "threshold_value": float(self.threshold) if self.threshold is not None else None,
            "unit": self.unit,
            "description": self.description,
            "context_json": dict(self.context),
            "ingested_at": datetime.now(timezone.utc),
        }

    def to_kafka_value(self) -> dict[str, Any]:
        """Charge utile JSON publiée sur ``cannery.alerts``.

        Conserve la convention du projet : l'horodatage d'alerte est une chaîne
        ISO 8601 UTC milliseconde terminée par ``Z``, jamais un epoch, afin que
        les consommateurs du topic soient homogènes avec ceux de ``cannery.*``.
        """
        return {
            "schema_version": ALERT_SCHEMA_VERSION,
            "alert_id": self.alert_id,
            "timestamp": self.event_time.astimezone(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "severity": self.severity,
            "rule_code": self.rule_code,
            "sensor_type": self.sensor_type,
            "sensor_id": self.sensor_id,
            "location": self.location,
            "message_id": self.message_id,
            "observed_value": self.observed,
            "threshold_value": self.threshold,
            "unit": self.unit,
            "description": self.description,
            "context": dict(self.context),
        }


#: Version du mini-schéma des alertes. Distincte de `schema_version` des
#: télémétries : les deux flux n'ont ni les mêmes champs ni le même cycle de
#: vie, et les confondre empêcherait d'évoluer l'un sans casser l'autre.
ALERT_SCHEMA_VERSION = "1.0.0"


def _format_optional(value: float | None) -> str:
    """Représentation texte stable d'une valeur optionnelle.

    Sert au calcul de `alert_id`. Le format est fixe (6 décimales) pour que deux
    valeurs égales produisent toujours la même chaîne : sans cela, `0.1 + 0.2`
    et `0.3` conduiraient à deux identifiants différents pour la même anomalie.
    """
    return "" if value is None else f"{value:.6f}"


# ---------------------------------------------------------------------------
# Seuils — chaîne du froid
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ColdChainThresholds:
    """Seuils de la chambre froide (dictionnaire de données v1.0.0, §4.1).

    `temperature_warning` / `temperature_critical` sont des bornes **hautes** :
    une chambre froide est trop chaude au-delà de ces valeurs, jamais trop
    froide. `humidity_*` existent en haut et en bas, car une chambre à la fois trop
    humide (condensation, microbiologie) ni trop sèche (dessiccation, marquage
    illisible) ne sont acceptables.

    .. note::
       La borne basse d'humidité est implémentée ici parce que le contrat la
       prévoit, mais **le simulateur de la Semaine 1 ne la produit pas** : sur
       6 000 échantillons, l'humidité reste comprise entre 67,6 et 99,0 %HR,
       faute d'événement déclencheur correspondant dans son catalogue. La règle
       est donc correcte mais non exercée par les données actuelles ; elle
       s'activera dès qu'un capteur réel — ou un scénario de test — produira
       une chambre trop desséchée. Elle est ici parce que le contrat l'exige,
       pas parce qu'elle serait observable aujourd'hui.
    """

    temperature_warning: float = -18.0
    temperature_critical: float = -15.0
    humidity_high_warning: float = 85.0
    humidity_high_critical: float = 92.0
    humidity_low_warning: float = 60.0
    humidity_low_critical: float = 45.0

    #: Température inférieure à laquelle la mesure est|physiquement
    #: invraisemblable pour une chambre de surgelés : c'est un défaut de sonde,
    #: pas une anomalie de procédé. Alerte dédiée, pour ne pas la confondre
    #: avec un simple « froid correct ».
    temperature_floor_error: float = -28.0

    def validate(self) -> None:
        """Vérifie la cohérence ordinale des seuils.

        Un seuil d'alerte critique qui ne serait pas plus strict que le seuil
        d'avertissement produirait des alertes absurdes (CRITICAL déclenché
        avant WARNING). L'erreur est levée à la construction du job plutôt que
        découverte en production sur une chambre en panne.
        """
        pairs = (
            ("temperature", self.temperature_warning, self.temperature_critical, "up"),
            ("humidity_high", self.humidity_high_warning, self.humidity_high_critical, "up"),
            ("humidity_low", self.humidity_low_warning, self.humidity_low_critical, "down"),
        )
        for name, warning, critical, direction in pairs:
            wrong = critical <= warning if direction == "up" else critical >= warning
            if wrong:
                raise ValueError(
                    f"seuils {name} incohérents : le seuil CRITICAL ({critical}) doit être "
                    f"{'plus strict' if direction == 'up' else 'plus permissif'} "
                    f"que le seuil WARNING ({warning})"
                )
        if self.humidity_low_critical >= self.humidity_high_warning:
            raise ValueError(
                "les bornes basses et hautes d'humidité se chevauchent : "
                "aucune valeur ne pourrait être saine"
            )


DEFAULT_COLD_CHAIN = ColdChainThresholds()


# ---------------------------------------------------------------------------
# Seuils — autoclave
# ---------------------------------------------------------------------------
#: Enveloppe métrologique attendue pour chaque phase du cycle.
#:
#: Une autoclave n'a pas une plage de température unique : à 21 °C en `IDLE` et
#: à 121 °C en `STERILIZING`, la même valeur est excellente dans un cas et
#: catastrophique dans l'autre. C'est précisément ce que la comparaison à un
#: seuil global ne sait pas faire, et ce qui rend cette table indispensable.
#:
#: Les bornes sont des **tolérances de procédé**, plus larges que les seuils de
#: sécurité : une valeur hors enveloppe pendant le palier signale un cycle qui
#: ne tient pas son couple température/pression, alors qu'une valeur hors
#: *sécurité* déclenche l'arrêt immédiat de l'équipement.
@dataclass(frozen=True)
class PhaseEnvelope:
    """Fourchette normale de température et de pression pour une phase."""

    temperature_min: float
    temperature_max: float
    pressure_min: float
    pressure_max: float


#: Enveloppes par phase, alignées sur la machine à états du dictionnaire §4.2.
#:
#: `VENTING` et `COOLING` ont des bornes hautes larges : ces phases dégradent
#: progressivement vers l'ambiante, et il serait faux d'exiger un plafond
#: serré. `STERILIZING` est la seule phase dont les deux bornes basses sont
#: contraignantes : c'est le palier qui détermine la valeur F0 du lot.
PHASE_ENVELOPES: dict[str, PhaseEnvelope] = {
    "IDLE": PhaseEnvelope(temperature_min=5.0, temperature_max=40.0,
                          pressure_min=0.50, pressure_max=1.30),
    "HEATING": PhaseEnvelope(temperature_min=15.0, temperature_max=135.0,
                             pressure_min=0.90, pressure_max=3.60),
    "STERILIZING": PhaseEnvelope(temperature_min=115.0, temperature_max=135.0,
                                 pressure_min=2.50, pressure_max=3.60),
    "COOLING": PhaseEnvelope(temperature_min=35.0, temperature_max=130.0,
                             pressure_min=1.30, pressure_max=3.60),
    "VENTING": PhaseEnvelope(temperature_min=15.0, temperature_max=60.0,
                             pressure_min=0.50, pressure_max=1.60),
    "MAINTENANCE": PhaseEnvelope(temperature_min=5.0, temperature_max=45.0,
                                 pressure_min=0.50, pressure_max=1.30),
    #: `FAULT` est volontairement absent : après un arrêt sur sécurité, la cuve
    #: se vidange et se refroidit librement. Juger sa température par rapport à
    #: une enveloppe de marche produirait des alertes en cascade sur un
    #: équipement déjà arrêté, qui noieraient l'alerte de sécurité initiale
    #: sous du bruit. Seules les alertes absolues de sécurité s'appliquent.
}

#: Bornes de sécurité absolues, valables quelle que soit la phase. Une
#: autoclave qui les franchit est en surchauffe ou en surpression : c'est un
#: danger, pas un écart de réglage, et la réaction est l'arrêt.
AUTOCLAVE_SAFETY = PhaseEnvelope(
    temperature_min=5.0, temperature_max=135.0,
    pressure_min=0.50, pressure_max=3.60,
)

#: Palier de stérilisation : à température tenue mais pression trop basse, le
#: couple temps/température ne peut pas être atteint — le lot n'est pas
#: stérilisé. C'est la signature d'une fuite, et la non-conformité la plus grave
#: du procédé sur le plan sanitaire.
STERILIZING_TEMPERATURE_OK = 115.0


@dataclass(frozen=True)
class AutoclaveThresholds:
    """Seuils de l'autoclave, surchargeables pour les tests."""

    envelopes: Mapping[str, PhaseEnvelope] = field(default_factory=lambda: PHASE_ENVELOPES)
    safety: PhaseEnvelope = AUTOCLAVE_SAFETY
    sterilizing_temperature_ok: float = STERILIZING_TEMPERATURE_OK

    def validate(self) -> None:
        """Vérifie la cohérence ordinale des seuils et des enveloppes.

        Symétrique de `ColdChainThresholds.validate`. Deux erreurs sont
        détectées :

        * **ordre inversé** — un seuil de sécurité critique moins strict que la
          limite de procédé produirait une alerte grave là où la limite de
          procédé suffirait à la signaler ;
        * **enveloppe inversée** — une enveloppe dont le minimum dépasse le
          maximum est mathématiquement vide, et aucune valeur ne pourrait jamais
          y être conforme. C'est une erreur de saisie qui produirait, en
          production, une alerte permanente sur l'autoclave.
        """
        for phase, envelope in self.envelopes.items():
            if envelope.temperature_min > envelope.temperature_max:
                raise ValueError(
                    f"enveloppe '{phase}' incohérente : le minimum de température "
                    f"({envelope.temperature_min}) dépasse le maximum "
                    f"({envelope.temperature_max})"
                )
            if envelope.pressure_min > envelope.pressure_max:
                raise ValueError(
                    f"enveloppe '{phase}' incohérente : le minimum de pression "
                    f"({envelope.pressure_min}) dépasse le maximum "
                    f"({envelope.pressure_max})"
                )

        # La limite de sécurité doit être au moins aussi permissive que
        # l'enveloppe la plus stricte : sinon l'alerte de sécurité se déclencherait
        # avant même que l'enveloppe de procédé ne soit franchie.
        enveloppe_la_plus_stricte = self.envelopes.get("STERILIZING")
        if enveloppe_la_plus_stricte is not None:
            if self.safety.temperature_max < enveloppe_la_plus_stricte.temperature_max:
                raise ValueError(
                    "limite de sécurité de température incohérente : "
                    f"{self.safety.temperature_max} est moins stricte que le maximum "
                    f"du palier ({enveloppe_la_plus_stricte.temperature_max})"
                )
            if self.safety.pressure_max < enveloppe_la_plus_stricte.pressure_max:
                raise ValueError(
                    "limite de sécurité de pression incohérente : "
                    f"{self.safety.pressure_max} est moins stricte que le maximum "
                    f"du palier ({enveloppe_la_plus_stricte.pressure_max})"
                )

        if self.safety.temperature_min > self.safety.temperature_max:
            raise ValueError("limite de sécurité de température inversée")
        if self.safety.pressure_min > self.safety.pressure_max:
            raise ValueError("limite de sécurité de pression inversée")


DEFAULT_AUTOCLAVE = AutoclaveThresholds()


# ---------------------------------------------------------------------------
# Seuils — vibration machine (maintenance predictive)
# ---------------------------------------------------------------------------
#: Seuils ISO 10816 par classe de machine : ``(zone C / WARNING, zone D /
#: CRITICAL)``, en mm/s RMS.
#:
#: Cette table est reproduite ici, et non laissée au lecteur du dictionnaire,
#: pour une raison operationnelle : un exploitant doit pouvoir situer son
#: materiel par rapport aux zones **sans** avoir a chercher la norme. La norme
#: classe les machines par taille, de la plus petite a la plus grosse, et chaque
#: classe a ses propres zones.
VIBRATION_THRESHOLDS: dict[str, tuple[float, float]] = {
    "I": (1.8, 4.5),      # tres petites machines
    "II": (2.8, 7.1),     # machines moyennes
    "III": (4.5, 11.2),   # grandes machines
    "IV": (7.1, 18.0),    # tres grandes machines
}

#: Classe ISO declaree du materiel suivi : le moteur `VIB-MOTEUR-LIGNE1`
#: (15 - 300 kW) est de classe II.
ISO_CLASS_MACHINE_VIBRATION = "II"


@dataclass(frozen=True)
class VibrationThresholds:
    """Seuils de vibration machine, surchargeables pour les tests.

    Les deux couples de seuils correspondent a deux grandeurs **differentes**, et
    ils n'ont ni la meme norme, ni la meme consequence :

    * `vibration_warning` / `vibration_critical` viennent de l'ISO 10816-3,
      zone C et zone D. Ils qualifient la **severite du fonctionnement** de la
      machine : au-dela de 4,5 mm/s, l'ISO ne dit pas que la machine est cassee,
      elle dit qu'elle exige une intervention planifiee immediatement.
    * `temperature_warning` / `temperature_critical` ne viennent pas de l'ISO
      mais du **lubrifiant** (§2.1) : au-dela de 80 °C un palier degrade son
      lubrifiant et sa duree de vie chute. C'est le levier le plus precoce, car
      la temperature monte avant que la vibration ne soit spectaculaire.

    .. important::
       Le couple applique par defaut est **(2,8 ; 4,5)**, et non les
       (2,8 ; 7,1) de la classe II d'`VIBRATION_THRESHOLDS`.

       Les deux correspondent a la meme classe de machines sous deux editions
       differentes de la norme : 7,1 mm/s est la zone D de l'ISO 10816-7
       (2015), la ou 4,5 mm/s est la zone D de l'ISO 10816-3 (2003) pour la
       classe II. Le dictionnaire v1.0.0 (§2.1) et le simulateur (§4.4)
       retiennent **ISO 10816-3**.

       Diverger des deux aurait une consequence concrete et silencieuse : le
       producteur emettrait `CRITICAL` des 4,5 mm/s, et le consommateur
       n'alerterait qu'au-dela de 7,1 -- donc **jamais** sur la zone D que le
       dictionnaire qualifie d'« intervention immediate ». Changer de norme se
       decide dans le dictionnaire et dans le code, ensemble.
    """

    vibration_warning: float = 2.8
    vibration_critical: float = 4.5
    temperature_warning: float = 75.0
    temperature_critical: float = 95.0

    #: Bornes physiques de mesure du capteur (§2.1). Au-dela, la valeur n'est
    #: plus une mesure mais un defaut d'acquisition : l'alerter comme si la
    #: machine vibrait davantage reviendrait a traiter une panne de capteur
    #: comme une degradation de roulement.
    amplitude_floor_error: float = -1.0
    amplitude_ceiling_error: float = 11.0

    def validate(self) -> None:
        """Verifie la coherence ordinale des seuils.

        Meme exigence que pour les autres familles, et pour la meme raison : un
        seuil CRITICAL moins strict que le WARNING produirait une alerte grave
        la ou une alerte d'avertissement suffirait, et l'exploitant verrait deux
        gravites pour un seul evenement.
        """
        if self.vibration_critical <= self.vibration_warning:
            raise ValueError(
                f"seuils de vibration incoherents : le seuil CRITICAL "
                f"({self.vibration_critical}) doit etre plus strict que le "
                f"seuil WARNING ({self.vibration_warning})"
            )
        if self.temperature_critical <= self.temperature_warning:
            raise ValueError(
                f"seuils de temperature de roulement incoherents : le seuil "
                f"CRITICAL ({self.temperature_critical}) doit etre plus strict "
                f"que le seuil WARNING ({self.temperature_warning})"
            )
        if self.amplitude_ceiling_error <= self.amplitude_floor_error:
            raise ValueError("bornes physiques d'amplitude inversees")


DEFAULT_VIBRATION = VibrationThresholds()


# ---------------------------------------------------------------------------
# Lecture d'une télémétrie
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Reading:
    """Vue normalisée d'un message `cannery.*`, indépendante du transport.

    Elle est construite depuis un dictionnaire (mode streaming) comme depuis une
    chaîne JSON (tests, rejeu manuel). Centraliser cette normalisation évite que
    chaque règle se demande si la clé est absente, en `None` ou mal typée.
    """

    sensor_type: str
    sensor_id: str
    event_time: datetime
    message_id: str | None = None
    location: str | None = None
    payload: Mapping[str, Any] = field(default_factory=dict)
    quality_status: str | None = None
    anomaly_code: str | None = None

    def value(self, name: str) -> float | None:
        """Valeur numérique d'une grandeur du payload, ou ``None``.

        Absente, ``null`` ou non numérique : dans les trois cas la grandeur est
        simplement inconnue, ce qui doit se distinguer d'une valeur nulle. Un
        ``bool`` est rejeté explicitement : en Python ``True`` est un ``int``,
        et une grandeur physique valant ``True`` trahirait un défaut amont.
        """
        raw = self.payload.get(name)
        if raw is None or isinstance(raw, bool):
            return None
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return None
        # NaN et inf ne sont pas des mesures : les écarter évite qu'une
        # comparaison de seuil les fasse passer pour une valeur valide.
        return value if math.isfinite(value) else None

    @classmethod
    def from_mapping(cls, document: Mapping[str, Any]) -> "Reading | None":
        """Construit une `Reading` depuis un message du contrat v1.0.0.

        :return: ``None`` si le message ne porte pas l'identifiant et l'instant
            minimaux à évaluer une règle. Le champ est alors laissé de côté par
            l'appelant plutôt que d'être traité comme une rupture du contrat
            complète : le diagnostic de corruption appartient à la couche
            d'ingestion, pas au moteur de règles.
        """
        sensor_id = document.get("sensor_id")
        sensor_type = document.get("sensor_type")
        event_time = parse_iso8601_utc(document.get("timestamp"))
        if not sensor_id or not sensor_type or event_time is None:
            return None

        quality = document.get("quality")
        quality = quality if isinstance(quality, Mapping) else {}
        payload = document.get("payload")
        payload = payload if isinstance(payload, Mapping) else {}

        return cls(
            sensor_type=str(sensor_type),
            sensor_id=str(sensor_id),
            event_time=event_time,
            message_id=document.get("message_id"),
            location=document.get("location"),
            payload=payload,
            quality_status=quality.get("status"),
            anomaly_code=quality.get("anomaly_code"),
        )


def parse_iso8601_utc(raw: Any) -> datetime | None:
    """Convertit un horodatage ISO 8601 UTC en `datetime` aware.

    Accepte la forme canonique du contrat — millisecondes et suffixe ``Z`` —
    ainsi que les variantes usuelles (offset ``+00:00``, absence de
    millisecondes) : un producteur conforme à jour près ne doit pas faire perdre
    un échantillon.

    :return: ``datetime` en UTC, ou ``None`` si la chaîne est absente ou
        illisible. Une valeur illisible vaut mieux un échantillon écarté qu'une
        exception qui interromprait le micro-batch entier.
    """
    if isinstance(raw, datetime):
        # Spark peut déjà avoir produit un timestamp ; on le normalise en UTC.
        return raw.astimezone(timezone.utc) if raw.tzinfo else raw.replace(tzinfo=timezone.utc)
    if not isinstance(raw, str) or not raw:
        return None

    text = raw.strip()
    try:
        # `fromisoformat` de Python 3.11+ lit le suffixe "Z" ; les versions
        # antérieures ne le font pas, d'où la substitution explicite.
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        for pattern in ("%Y-%m-%dT%H:%M:%S.%fZ", "%Y-%m-%dT%H:%M:%SZ"):
            try:
                parsed = datetime.strptime(text, pattern)
                break
            except ValueError:
                continue
        else:
            return None

    if parsed.tzinfo is None:
        # Un horodatage sans fuseau est ambigu. Le contrat impose UTC : on
        # l'interprète comme tel, et non comme l'heure locale du lecteur, qui
        # rendrait les fenêtres temporelles dépendantes de la machine.
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _identity_of(reading: Reading) -> dict[str, Any]:
    """Champs d'identité communs à toute alerte issue d'une lecture.

    Extrait dans une fonction dédiée pour que chaque construction d'`Alert`
    n'ait plus à énumérer les mêmes six champs. C'est cette factorisation qui
    supprime la classe de bug « mot-clé fourni deux fois » : auparavant, un
    simple `unit=` ajouté à une alerte entrait en collision avec le `unit`
    contenu dans le dictionnaire étalé en `**common`.
    """
    return {
        "sensor_type": reading.sensor_type,
        "sensor_id": reading.sensor_id,
        "event_time": reading.event_time,
        "message_id": reading.message_id,
        "location": reading.location,
    }


def _context_of(reading: Reading, **extra: Any) -> dict[str, Any]:
    """Contexte de diagnostic d'une alerte : état du producteur et compléments.

    Regroupé dans une colonne ``context_json`` plutôt que promoted en colonnes,
    parce que ces champs changent à chaque règle alors que les colonnes doivent
    rester stables pour l'agrégation et l'indexation.
    """
    context: dict[str, Any] = {
        "quality_status": reading.quality_status,
        "anomaly_code": reading.anomaly_code,
    }
    context.update(extra)
    return context


# ---------------------------------------------------------------------------
# Règles — chaîne du froid
# ---------------------------------------------------------------------------
def evaluate_cold_chain(
    reading: Reading, thresholds: ColdChainThresholds = DEFAULT_COLD_CHAIN
) -> list[Alert]:
    """Évalue les règles d'une chambre froide sur une mesure.

    Règles, dans l'ordre de déclenchement :

    * **Défaut de sonde** — température sous la borne physique du capteur.
      Traité en premier et sans exception : une valeur de -200 °C n'est pas une
      chambre très froide, c'est une sonde débranchée. Alerter « froid » serait
      absurde et masquerait la panne.
    * **Température haute** — WARNING au-delà de -18 °C, CRITICAL au-delà de
      -15 °C. Rupture de la chaîne du froid : le lot stocké est engagé.
    * **Humidité haute** — WARNING au-delà de 85 %HR (condensation,
      développement microbiologique), CRITICAL au-delà de 92 %HR.
    * **Humidité basse** — WARNING sous 60 %HR (dessiccation, marquage
      illisible), CRITICAL sous 45 %HR.

    :return: la liste des alertes déclenchées, vide si la mesure est conforme.
    """
    temperature = reading.value("temperature")
    humidity = reading.value("humidity")
    context = _context_of(reading)

    # --- Défaut de mesure ---------------------------------------------------
    if temperature is not None and temperature < thresholds.temperature_floor_error:
        return [
            Alert(
                rule_code="COLD_CHAIN_TEMPERATURE_SENSOR_FAULT",
                severity=SEVERITY_CRITICAL,
                **_identity_of(reading),
                observed=temperature,
                threshold=thresholds.temperature_floor_error,
                unit="°C",
                description=(
                    f"Température {temperature:.2f} °C sous la borne physique de la sonde "
                    f"({thresholds.temperature_floor_error:.2f} °C) : sonde hors gamme, "
                    "la mesure n'est pas exploitable."
                ),
                context=context,
            )
        ]

    alerts: list[Alert] = []
    identity = _identity_of(reading)

    # --- Température --------------------------------------------------------
    if temperature is not None:
        if temperature > thresholds.temperature_critical:
            alerts.append(Alert(
                rule_code="COLD_CHAIN_TEMPERATURE_CRITICAL",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=temperature, threshold=thresholds.temperature_critical,
                unit="°C",
                description=(
                    f"Température {temperature:.2f} °C au-delà du seuil critique "
                    f"{thresholds.temperature_critical:.2f} °C : rupture de la chaîne du "
                    "froid, le lot stocké est déclassé."
                ),
                context=context,
            ))
        elif temperature > thresholds.temperature_warning:
            alerts.append(Alert(
                rule_code="COLD_CHAIN_TEMPERATURE_WARNING",
                severity=SEVERITY_WARNING,
                **identity,
                observed=temperature, threshold=thresholds.temperature_warning,
                unit="°C",
                description=(
                    f"Température {temperature:.2f} °C au-delà du seuil d'avertissement "
                    f"{thresholds.temperature_warning:.2f} °C : dérive de la chaîne du froid."
                ),
                context=context,
            ))

    # --- Humidité haute -----------------------------------------------------
    if humidity is not None:
        if humidity > thresholds.humidity_high_critical:
            alerts.append(Alert(
                rule_code="COLD_CHAIN_HUMIDITY_HIGH_CRITICAL",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=humidity, threshold=thresholds.humidity_high_critical,
                unit="%HR",
                description=(
                    f"Humidité {humidity:.2f} %HR au-delà du seuil critique "
                    f"{thresholds.humidity_high_critical:.2f} %HR : condensation, "
                    "risque microbiologique et perte d'intégrité des emballages."
                ),
                context=context,
            ))
        elif humidity > thresholds.humidity_high_warning:
            alerts.append(Alert(
                rule_code="COLD_CHAIN_HUMIDITY_HIGH_WARNING",
                severity=SEVERITY_WARNING,
                **identity,
                observed=humidity, threshold=thresholds.humidity_high_warning,
                unit="%HR",
                description=(
                    f"Humidité {humidity:.2f} %HR au-delà du seuil "
                    f"{thresholds.humidity_high_warning:.2f} %HR : condensation en cours."
                ),
                context=context,
            ))
        elif humidity < thresholds.humidity_low_critical:
            alerts.append(Alert(
                rule_code="COLD_CHAIN_HUMIDITY_LOW_CRITICAL",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=humidity, threshold=thresholds.humidity_low_critical,
                unit="%HR",
                description=(
                    f"Humidité {humidity:.2f} %HR sous le seuil critique "
                    f"{thresholds.humidity_low_critical:.2f} %HR : dessiccation du lot, "
                    "étiquettes et code-barres illisibles."
                ),
                context=context,
            ))
        elif humidity < thresholds.humidity_low_warning:
            alerts.append(Alert(
                rule_code="COLD_CHAIN_HUMIDITY_LOW_WARNING",
                severity=SEVERITY_WARNING,
                **identity,
                observed=humidity, threshold=thresholds.humidity_low_warning,
                unit="%HR",
                description=(
                    f"Humidité {humidity:.2f} %HR sous le seuil "
                    f"{thresholds.humidity_low_warning:.2f} %HR : dessiccation en cours."
                ),
                context=context,
            ))

    return alerts


# ---------------------------------------------------------------------------
# Règles — autoclave
# ---------------------------------------------------------------------------
def evaluate_autoclave(
    reading: Reading, thresholds: AutoclaveThresholds = DEFAULT_AUTOCLAVE
) -> list[Alert]:
    """Évalue les règles métrologiques d'une autoclave sur une mesure.

    Les règles sont, par ordre de priorité :

    1. **Sécurité absolue** — surchauffe au-delà de 135 °C ou surpression
       au-delà de 3,60 bar, quelle que soit la phase. Danger immédiat : ces
       alertes priment sur tout le reste.
    2. **Fuite en palier** — phase `STERILIZING`, température tenue (≥ 115 °C)
       mais pression sous le minimum de palier. La température est bonne, la
       vapeur fuit : le couple temps/température exigé pour la valeur F0 ne sera
       pas atteint et le lot n'est pas stérilisé. C'est l'anomalie la plus grave
       du procédé sur le plan sanitaire.
    3. **Cohérence de phase** — température ou pression hors de l'enveloppe
       normale de la phase déclarée. Détecte un cycle qui dérape alors même
       qu'aucun seuil de sécurité n'est franchi.
    4. **Cycle interrompu** — `quality.status` `CRITICAL` alors que la phase
       déclarée n'est pas `FAULT` : le capteur signale un incident que la phase
       n'a pas encore enregistré.

    La phase `FAULT` n'est volontairement pas soumise à la règle 3 : après un
    arrêt sur sécurité, la cuve se vide et se refroidit librement, et exiger une
    enveloppe de marche produirait une avalanche d'alertes redondantes.

    :return: la liste des alertes déclenchées, vide si la mesure est conforme.
    """
    temperature = reading.value("temperature")
    pressure = reading.value("pressure")
    phase = str(reading.payload.get("cycle_status") or "").strip().upper()

    identity = _identity_of(reading)
    context = _context_of(reading, cycle_status=phase or None)

    alerts: list[Alert] = []

    # --- 1. Sécurité absolue ------------------------------------------------
    if temperature is not None and temperature > thresholds.safety.temperature_max:
        alerts.append(Alert(
            rule_code="AUTOCLAVE_OVERTEMPERATURE",
            severity=SEVERITY_CRITICAL,
            **identity,
            observed=temperature, threshold=thresholds.safety.temperature_max,
            unit="°C",
            description=(
                f"Température {temperature:.2f} °C au-delà de la limite de sécurité "
                f"{thresholds.safety.temperature_max:.2f} °C en phase {phase or 'inconnue'} : "
                "arrêt immédiat requis."
            ),
            context=context,
        ))
    if pressure is not None and pressure > thresholds.safety.pressure_max:
        alerts.append(Alert(
            rule_code="AUTOCLAVE_OVERPRESSURE",
            severity=SEVERITY_CRITICAL,
            **identity,
            observed=pressure, threshold=thresholds.safety.pressure_max,
            unit="bar abs.",
            description=(
                f"Pression {pressure:.2f} bar absolue au-delà de la limite de sécurité "
                f"{thresholds.safety.pressure_max:.2f} bar en phase {phase or 'inconnue'} : "
                "arrêt immédiat requis."
            ),
            context=context,
        ))

    # --- 2. Fuite en palier -------------------------------------------------
    #   La fuite se reconnaît à la signature inverse : la température est bonne
    #   (donc le chauffage fonctionne) mais la pression manque (donc la cuve ne
    #   tient pas). C'est ce couple, et non l'un des deux seul, qui identifie la
    #   perte d'étanchéité.
    if (
        phase == "STERILIZING"
        and pressure is not None
        and temperature is not None
        and temperature >= thresholds.sterilizing_temperature_ok
    ):
        envelope = thresholds.envelopes["STERILIZING"]
        if pressure < envelope.pressure_min:
            alerts.append(Alert(
                rule_code="AUTOCLAVE_LEAK_SUSPECTED",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=pressure, threshold=envelope.pressure_min,
                unit="bar abs.",
                description=(
                    f"Palier de stérilisation à {temperature:.2f} °C mais pression "
                    f"{pressure:.2f} bar sous le minimum de {envelope.pressure_min:.2f} bar : "
                    "fuite d'étanchéité suspectée, la valeur F0 du lot ne sera pas atteinte."
                ),
                context=context,
            ))

    # --- 3. Cohérence de phase ---------------------------------------------
    envelope = thresholds.envelopes.get(phase)
    if envelope is not None:
        if temperature is not None and not (
            envelope.temperature_min <= temperature <= envelope.temperature_max
        ):
            alerts.append(Alert(
                rule_code="AUTOCLAVE_PHASE_TEMPERATURE_OUT_OF_RANGE",
                severity=SEVERITY_WARNING,
                **identity,
                observed=temperature, threshold=None,
                unit="°C",
                description=(
                    f"Température {temperature:.2f} °C hors de l'enveloppe "
                    f"{envelope.temperature_min:.2f}…{envelope.temperature_max:.2f} °C "
                    f"attendue en phase {phase}."
                ),
                context=_context_of(
                    reading,
                    cycle_status=phase or None,
                    envelope_min=envelope.temperature_min,
                    envelope_max=envelope.temperature_max,
                ),
            ))
        if pressure is not None and not (
            envelope.pressure_min <= pressure <= envelope.pressure_max
        ):
            alerts.append(Alert(
                rule_code="AUTOCLAVE_PHASE_PRESSURE_OUT_OF_RANGE",
                severity=SEVERITY_WARNING,
                **identity,
                observed=pressure, threshold=None,
                unit="bar abs.",
                description=(
                    f"Pression {pressure:.2f} bar hors de l'enveloppe "
                    f"{envelope.pressure_min:.2f}…{envelope.pressure_max:.2f} bar "
                    f"attendue en phase {phase}."
                ),
                context=_context_of(
                    reading,
                    cycle_status=phase or None,
                    envelope_min=envelope.pressure_min,
                    envelope_max=envelope.pressure_max,
                ),
            ))

    # --- 4. Cycle interrompu -------------------------------------------------
    if reading.quality_status == SEVERITY_CRITICAL and phase and phase != "FAULT":
        alerts.append(Alert(
            rule_code="AUTOCLAVE_CYCLE_INTERRUPTED",
            severity=SEVERITY_CRITICAL,
            **identity,
            observed=None, threshold=None, unit=None,
            description=(
                f"Capteur en état CRITICAL"
                f"{' (' + str(reading.anomaly_code) + ')' if reading.anomaly_code else ''} "
                f"alors que la phase déclarée est {phase} : cycle interrompu sans "
                "bascule en FAULT, vérifier la vanne de sécurité."
            ),
            context=context,
        ))

    return alerts


# ---------------------------------------------------------------------------
# Règles — vibration machine
# ---------------------------------------------------------------------------
def evaluate_machine_vibration(
    reading: Reading, thresholds: VibrationThresholds = DEFAULT_VIBRATION
) -> list[Alert]:
    """Évalue les règles ISO 10816 et palier de roulement sur une mesure.

    Règles, par ordre de priorité :

    1. **Défaut de mesure** — amplitude hors des bornes physiques du capteur.
       Traité en premier et sans exception, comme la sonde hors gamme du froid :
       une amplitude de 40 mm/s n'est pas une machine qui vibre très fort, c'est
       un capteur mal fixé. Alerter « dégradation » serait absurde et masquerait
       la panne d'acquisition.
    2. **Vitesse de vibration** — CRITICAL au-delà de 4,5 mm/s (zone D de
       l'ISO 10816-3, classe II), WARNING au-delà de 2,8 mm/s (zone C).
    3. **Température de roulement** — CRITICAL au-delà de 95 °C, WARNING au-delà
       de 75 °C. Levier d'action le plus précoce, la température montant avant
       que la vibration ne soit spectaculaire (§4.4).

    Ce que ces règles ne font **pas**, et c'est délibéré : elles ne qualifient
    **jamais** la cause. Ni la fréquence dominante, ni le `anomaly_code` du
    producteur ne sont utilisés pour décider, parce que les qualifier demande un
    spectre — donc une analyse FFT, donc la Semaine 3. La fréquence est reprise
    dans le contexte pour être *visible* à l'exploitant, pas pour être *jugée*.

    :return: la liste des alertes déclenchées, vide si la mesure est conforme.
    """
    amplitude = reading.value("vibration_amplitude")
    temperature = reading.value("temperature")

    identity = _identity_of(reading)
    context = _context_of(
        reading,
        iso_class=ISO_CLASS_MACHINE_VIBRATION,
        zone_c_mm_s=VIBRATION_THRESHOLDS[ISO_CLASS_MACHINE_VIBRATION][0],
        zone_d_mm_s=VIBRATION_THRESHOLDS[ISO_CLASS_MACHINE_VIBRATION][1],
    )

    # --- 1. Défaut de mesure -------------------------------------------------
    if amplitude is not None and not (
        thresholds.amplitude_floor_error
        <= amplitude
        <= thresholds.amplitude_ceiling_error
    ):
        return [
            Alert(
                rule_code="VIBRATION_SENSOR_FAULT",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=amplitude,
                threshold=(
                    thresholds.amplitude_ceiling_error
                    if amplitude > thresholds.amplitude_ceiling_error
                    else thresholds.amplitude_floor_error
                ),
                unit="mm/s",
                description=(
                    f"Vitesse de vibration {amplitude:.2f} mm/s hors des bornes "
                    "physiques du capteur : capteur mal fixe ou calibrate, la "
                    "mesure n'est pas exploitable."
                ),
                context=context,
            )
        ]

    alerts: list[Alert] = []

    # --- 2. Vitesse de vibration (ISO 10816-3) ------------------------------
    if amplitude is not None:
        if amplitude > thresholds.vibration_critical:
            alerts.append(Alert(
                rule_code="VIBRATION_ISO_CRITICAL",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=amplitude, threshold=thresholds.vibration_critical,
                unit="mm/s",
                description=(
                    f"Vitesse de vibration {amplitude:.2f} mm/s au-dela de la zone D "
                    f"({thresholds.vibration_critical:.2f} mm/s, ISO 10816-3 classe "
                    f"{ISO_CLASS_MACHINE_VIBRATION}) : intervention planifiee "
                    "immediatement."
                ),
                context=context,
            ))
        elif amplitude > thresholds.vibration_warning:
            alerts.append(Alert(
                rule_code="VIBRATION_ISO_WARNING",
                severity=SEVERITY_WARNING,
                **identity,
                observed=amplitude, threshold=thresholds.vibration_warning,
                unit="mm/s",
                description=(
                    f"Vitesse de vibration {amplitude:.2f} mm/s au-dela de la zone C "
                    f"({thresholds.vibration_warning:.2f} mm/s, ISO 10816-3 classe "
                    f"{ISO_CLASS_MACHINE_VIBRATION}) : redundance a programmer."
                ),
                context=context,
            ))

    # --- 3. Température de roulement ----------------------------------------
    if temperature is not None:
        if temperature > thresholds.temperature_critical:
            alerts.append(Alert(
                rule_code="VIBRATION_BEARING_OVERHEAT_CRITICAL",
                severity=SEVERITY_CRITICAL,
                **identity,
                observed=temperature, threshold=thresholds.temperature_critical,
                unit="°C",
                description=(
                    f"Temperature de roulement {temperature:.2f} °C au-dela du seuil "
                    f"critique {thresholds.temperature_critical:.2f} °C : le "
                    "lubrifiant est degrade, intervention immediate."
                ),
                context=context,
            ))
        elif temperature > thresholds.temperature_warning:
            alerts.append(Alert(
                rule_code="VIBRATION_BEARING_OVERHEAT_WARNING",
                severity=SEVERITY_WARNING,
                **identity,
                observed=temperature, threshold=thresholds.temperature_warning,
                unit="°C",
                description=(
                    f"Temperature de roulement {temperature:.2f} °C au-dela du seuil "
                    f"d'avertissement {thresholds.temperature_warning:.2f} °C : "
                    "surveillance du palier."
                ),
                context=context,
            ))

    return alerts


# ---------------------------------------------------------------------------
# Aiguillage
# ---------------------------------------------------------------------------
#: Table de correspondance `sensor_type` → fonction d'évaluation. Un `sensor_type`
#: absent est un défaut de contrat : il est ignoré silencieusement plutôt que
#: levé, pour qu'un nouveau type de capteur n'interrompe pas le traitement des
#: quatre familles déjà en production.
_EVALUATORS = {
    "cold_chain": evaluate_cold_chain,
    "autoclave": evaluate_autoclave,
    "machine_vibration": evaluate_machine_vibration,
}


def evaluate(reading: Reading) -> list[Alert]:
    """Aiguille une lecture vers le moteur de règles de sa famille."""
    evaluator = _EVALUATORS.get(reading.sensor_type)
    if evaluator is None:
        return []
    return evaluator(reading)


def evaluate_documents(documents: Sequence[Any]) -> list[Alert]:
    """Évalue un lot de messages du contrat et agrège toutes leurs alertes.

    Les entrées illisibles sont ignorées : leur diagnostic appartient à la couche
    d'ingestion, qui les route vers la file morte. Une règle d'alerte qui
    refuserait de traiter un lot à cause d'un message corrompu ferait perdre les
    alertes de tous les messages valides du même lot.

    Le test `isinstance(document, Mapping)` est indispensable, et non
    défensif de façade. Le décodage JSON produit une **chaîne** pour `"abc"`, un
    **nombre** pour `42` et une **liste** pour `[1,2,3]` : les trois sont du
    JSON valide. Sans ce contrôle, `document.get(...)` lève une
    `AttributeError` sur le premier scalaire rencontré — et, dans une UDF Spark,
    cette exception interrompt le **micro-batch entier**. Un seul `[1,2,3]`
    ferait perdre les alertes des centaines de messages valides du même lot.
    """
    alerts: list[Alert] = []
    for document in documents:
        if not isinstance(document, Mapping):
            continue
        reading = Reading.from_mapping(document)
        if reading is None:
            continue
        alerts.extend(evaluate(reading))
    return alerts


def thresholds_with_overrides(
    cold_chain: ColdChainThresholds | None = None,
    autoclave: AutoclaveThresholds | None = None,
) -> tuple[ColdChainThresholds, AutoclaveThresholds]:
    """Utilitaire de test : renvoie un couple de seuils éventuellement modifiés.

    Évite qu'un test modifie un seuil par écrasement direct de l'attribut d'un
    objet gelé — ce qui lèverait une `FrozenInstanceError` — ou qu'il altère le
    seuil par défaut pour les tests suivants.
    """
    return (
        DEFAULT_COLD_CHAIN if cold_chain is None else cold_chain,
        DEFAULT_AUTOCLAVE if autoclave is None else autoclave,
    )


__all__ = [
    "ALERT_SCHEMA_VERSION",
    "AUTOCLAVE_SAFETY",
    "ISO_CLASS_MACHINE_VIBRATION",
    "VIBRATION_THRESHOLDS",
    "Alert",
    "AutoclaveThresholds",
    "ColdChainThresholds",
    "DEFAULT_AUTOCLAVE",
    "DEFAULT_COLD_CHAIN",
    "DEFAULT_VIBRATION",
    "PHASE_ENVELOPES",
    "PhaseEnvelope",
    "Reading",
    "SEVERITY_CRITICAL",
    "SEVERITY_INFO",
    "SEVERITY_WARNING",
    "VibrationThresholds",
    "evaluate",
    "evaluate_autoclave",
    "evaluate_cold_chain",
    "evaluate_documents",
    "evaluate_machine_vibration",
    "max_severity",
    "parse_iso8601_utc",
    "thresholds_with_overrides",
]
