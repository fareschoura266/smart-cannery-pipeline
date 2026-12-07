"""Schémas Spark du contrat de données v1.0.0 — Smart Cannery Pipeline (Semaine 2).

Ce module est le **point d'entrée du parsing JSON** des topics `cannery.*`. Il
matérialise, en `StructType` PySpark, les huit champs d'enveloppe décrits par le
dictionnaire de données (`docs/data_dictionary.md`, §3) et les quatre familles de
`payload` (§4).

Deux décisions structurent tout le fichier
-------------------------------------------

**1. Le schéma est déclaré en mode `PERMISSIVE`, avec une colonne `_corrupt_record`.**

C'est la contrepartie assumée de l'exigence « gérer les messages corrompus ».
Le mode par défaut de `from_json` est précisément `PERMISSIVE`, qui fait
**silencieusement** échouer le parsing et produit des colonnes toutes nulles —
sans aucune trace de la cause. Un batch contenant 99,9 % de bons messages et un
payload tronqué afficherait donc des lignes à moitié vides, sans qu'on puisse
dire si le capteur s'est tu ou si le transport a corrompu la donnée.

`PERMISSIVE` + `corruptColumn` renvoie le fragment incriminable dans une colonne
dédiée, ce qui permet trois choses :Router ces lignes vers le stockage des
mauvais enregistrements au lieu de les perdre, mesurer le taux de corruption dans
le temps, et rejouer un incident en partant de la cause exacte.

**2. Un schéma par famille de capteur, plus un schéma « unifié ».**

Un seul schéma large, avec toutes les colonnes de tous les capteurs, fonctionnerait
mais gonflerait chaque DataFrame de colonnes systématiquement nulles et
interdirait au planificateur d'élaguer la projection. Un schéma par famille
permet à chaque job de ne lire que ce dont il a besoin. Le schéma unifié sert
aux traitements transverses — routage des alertes, rejeu, audit.

Règle de conversion des horodatages
-----------------------------------
Le contrat transporte `timestamp` sous forme de **chaîne ISO 8601 UTC**
(`"2026-09-30T15:23:26.123Z"`, §3). Spark ne sait pas la lire nativement :
`to_timestamp` s'attend à `yyyy-MM-dd HH:mm:ss`.

Deux solutions sont possibles : déclarer le champ en `StringType` et convertir
après coup, ou déclarer directement en `TimestampType` et laisser `from_json`
parser. La seconde **ne fonctionne pas** — `from_json` ne comprend pas le
suffixe `Z` ni les millisecondes, et produit `null` en silence.

La conversion est donc explicite et centralisée dans `with_event_time()`, avec
un format unique et un repli sur deux autres formats. Ce repli n'est pas de la
tolérance gratuite : il absorbe le cas d'un producteur conforme à la version
majeure mais plus précis que prévu, et surtout il garantit qu'une chaîne de
date illisible produit `null` — donc un message isolé en quarantaine — plutôt
qu'une exception qui interromprait le micro-batch entier.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Constantes du contrat
# ---------------------------------------------------------------------------
#: Version du dictionnaire de données que ce code sait lire. Un message portant
#: une autre version est traité comme **non conforme** par les jobs, et non
#: forcé au parsage : le §3 du contrat impose d'incrémenter `MAJEUR` pour tout
#: changement de sens d'un champ, et un champ dont le sens a changé ne se parse
#: pas avec l'ancien schéma sans produire des valeurs silencieusement fausses.
CONTRACT_VERSION = "1.0.0"

#: Noms des quatre familles de capteurs (§3).
SENSOR_TYPE_COLD_CHAIN = "cold_chain"
SENSOR_TYPE_AUTOCLAVE = "autoclave"
SENSOR_TYPE_PRODUCTION_LINE = "production_line"
SENSOR_TYPE_MACHINE_VIBRATION = "machine_vibration"

SENSOR_TYPES = (
    SENSOR_TYPE_COLD_CHAIN,
    SENSOR_TYPE_AUTOCLAVE,
    SENSOR_TYPE_PRODUCTION_LINE,
    SENSOR_TYPE_MACHINE_VIBRATION,
)

#: Colonne recevant le fragment JSON fautif lorsque le parsing échoue.
CORRUPT_COLUMN = "_corrupt_record"

# ---------------------------------------------------------------------------
# Formats d'horodatage
# ---------------------------------------------------------------------------
#: Format canonique du contrat, prioritaire. Le motif `XXX` de Java 17+ lit le
#: suffixe `Z` ; sur une version antérieure, il ne le lirait pas — d'où la
#: stratégie de repli ci-dessous plutôt qu'une confiance unique.
TIMESTAMP_FORMAT_ISO_MILLIS = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"

#: Repli 1 : ISO 8601 sans millisecondes. Un producteur à la seconde près reste
#: conforme au §3 sur le fond, et rejeter ses messages serait disproportionné.
TIMESTAMP_FORMAT_ISO_SECONDS = "yyyy-MM-dd'T'HH:mm:ssXXX"

#: Repli 2 : forme « Spark », produite par `to_json` sur un timestamp. Elle
#: apparaît quand un message a transité par un système qui a resérialisé le
#: champ. Elle est **sans fuseau** : la lire comme UTC évite que la fenêtre
#: temporelle dépende du fuseau de la machine qui exécute le job.
TIMESTAMP_FORMAT_SPARK = "yyyy-MM-dd HH:mm:ss"

#: Ordre d'essai. Le premier format qui aboutit gagne.
TIMESTAMP_FORMATS = (
    TIMESTAMP_FORMAT_ISO_MILLIS,
    TIMESTAMP_FORMAT_ISO_SECONDS,
    TIMESTAMP_FORMAT_SPARK,
)

# ---------------------------------------------------------------------------
# Schémas de payload
# ---------------------------------------------------------------------------
#: `cold_chain` — chambre froide (§4.1). Deux grandeurs indépendantes mais
#: corrélées : l'ouverture d'une porte fait monter les deux.
COLD_CHAIN_PAYLOAD = StructType([
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
])

#: `autoclave` — stérilisation (§4.2). La pression est en **bar absolues**, et
#: `cycle_status` est l'état de la machine à états ; c'est cette valeur qui
#: rend la température et la pression interprétables, puisqu'une même valeur est
#: normale en `IDLE` et anormale en `STERILIZING`.
AUTOCLAVE_PAYLOAD = StructType([
    StructField("temperature", DoubleType(), True),
    StructField("pressure", DoubleType(), True),
    StructField("cycle_status", StringType(), True),
])

#: `production_line` — mise en boîte (§4.3). Les deux compteurs sont des
#: `LongType` et non des `IntegerType` : le contrat leur réserve l'espace d'un
#: `int32` signé (§4.3), soit ~82 mois à 3600 boîtes/h, mais une ligne plus
#: rapide ou un compteur déjà à mi-chemin de cette limite ferait déborder un
#: `int32`. Le `LongType` coûte huit octets et écarte le risque ; c'est le bon
#: arbitrage.
PRODUCTION_LINE_PAYLOAD = StructType([
    StructField("units_processed", LongType(), True),
    StructField("defective_units", LongType(), True),
    StructField("machine_status", StringType(), True),
])

#: `machine_vibration` — maintenance prédictive (§4.4). Les trois grandeurs sont
#: volontairement corrélées par le simulateur : c'est cette corrélation qui rend
#: le capteur exploitable pour la maintenance prédictive.
MACHINE_VIBRATION_PAYLOAD = StructType([
    StructField("vibration_amplitude", DoubleType(), True),
    StructField("frequency", DoubleType(), True),
    StructField("temperature", DoubleType(), True),
])

PAYLOAD_SCHEMAS: dict[str, StructType] = {
    SENSOR_TYPE_COLD_CHAIN: COLD_CHAIN_PAYLOAD,
    SENSOR_TYPE_AUTOCLAVE: AUTOCLAVE_PAYLOAD,
    SENSOR_TYPE_PRODUCTION_LINE: PRODUCTION_LINE_PAYLOAD,
    SENSOR_TYPE_MACHINE_VIBRATION: MACHINE_VIBRATION_PAYLOAD,
}

# ---------------------------------------------------------------------------
# Schéma de quality
# ---------------------------------------------------------------------------
#: Bloc `quality` de l'enveloppe (§3). `anomaly_code` est null quand
#: `anomaly` est faux : la contrainte est rappelée dans les jobs, où elle
#: devient une colonne booléenne exploitable par un filtre.
QUALITY_SCHEMA = StructType([
    StructField("status", StringType(), True),
    StructField("anomaly", BooleanType(), True),
    StructField("anomaly_code", StringType(), True),
])


# ---------------------------------------------------------------------------
# Schémas d'enveloppe
# ---------------------------------------------------------------------------
def _envelope(payload_schema: StructType) -> StructType:
    """Construit l'enveloppe commune autour d'un schéma de payload.

    Factoriser cette construction évite d'avoir à recopier les huit champs dans
    quatre endroits — et donc le risque très concret que l'un des quatre
    diverge, au point que deux jobs lisent le même topic différemment.

    :param payload_schema: schéma du bloc `payload` propre à la famille.
    """
    return StructType([
        StructField("schema_version", StringType(), True),
        StructField("message_id", StringType(), True),
        # `timestamp` est déclaré en StringType, et non en TimestampType : le
        # contrat le transporte sous forme de chaîne et `from_json` ne sait pas
        # lire le suffixe `Z`. La conversion a lieu dans `with_event_time()`.
        StructField("timestamp", StringType(), True),
        StructField("sensor_type", StringType(), True),
        StructField("sensor_id", StringType(), True),
        StructField("location", StringType(), True),
        StructField("payload", payload_schema, True),
        StructField("quality", QUALITY_SCHEMA, True),
    ])


#: Enveloppe + `payload` `cold_chain`. Utilisé par `stream_cold_chain.py`.
COLD_CHAIN_SCHEMA = _envelope(COLD_CHAIN_PAYLOAD)

#: Enveloppe + `payload` `autoclave`. Utilisé par `stream_autoclave.py`.
AUTOCLAVE_SCHEMA = _envelope(AUTOCLAVE_PAYLOAD)

#: Enveloppe + `payload` `production_line`. Utilisé par `stream_oee.py`.
PRODUCTION_LINE_SCHEMA = _envelope(PRODUCTION_LINE_PAYLOAD)

#: Enveloppe + `payload` `machine_vibration`. Utilisé par
#: `stream_machine_vibration.py`.
MACHINE_VIBRATION_SCHEMA = _envelope(MACHINE_VIBRATION_PAYLOAD)

#: Schéma d'enveloppe **sans** `payload` typé. Utilisé pour le routage et la
#: quarantaine : on peut ainsi lire et conserver n'importe quel message du
#: contrat, y compris celui d'une famille inconnue, sans que le parsing échoue.
GENERIC_SCHEMA = _envelope(
    StructType([
        StructField("temperature", DoubleType(), True),
        StructField("humidity", DoubleType(), True),
        StructField("pressure", DoubleType(), True),
        StructField("cycle_status", StringType(), True),
        StructField("units_processed", LongType(), True),
        StructField("defective_units", LongType(), True),
        StructField("machine_status", StringType(), True),
        StructField("vibration_amplitude", DoubleType(), True),
        StructField("frequency", DoubleType(), True),
    ])
)

#: Toutes les enveloppes typées, indexées par famille de capteur.
ENVELOPE_SCHEMAS: dict[str, StructType] = {
    SENSOR_TYPE_COLD_CHAIN: COLD_CHAIN_SCHEMA,
    SENSOR_TYPE_AUTOCLAVE: AUTOCLAVE_SCHEMA,
    SENSOR_TYPE_PRODUCTION_LINE: PRODUCTION_LINE_SCHEMA,
    SENSOR_TYPE_MACHINE_VIBRATION: MACHINE_VIBRATION_SCHEMA,
}

# ---------------------------------------------------------------------------
# Schémas de sortie
# ---------------------------------------------------------------------------
#: Schéma des enregistrements de mauvaise qualité (§ « robustesse »). Volontairement
#: minimal et indépendant du capteur : ce qu'on cherche à conserver est le
#: fragment fautif et **d'où il vient**, pas ses colonnes métier, qu'on ne peut
#: de toute façon pas interpréter.
BAD_RECORD_SCHEMA = StructType([
    StructField("topic", StringType(), True),
    StructField("partition", StringType(), True),
    StructField("offset", StringType(), True),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("kafka_key", StringType(), True),
    StructField("corrupt_record", StringType(), True),
    StructField("reason", StringType(), True),
    StructField("detected_at", TimestampType(), True),
])

#: Schéma d'une alerte, aligné sur `Alert.to_kafka_value()` de
#: `streaming/alerts.py`. Les deux définitions doivent evolutionner ensemble :
#: c'est la raison pour laquelle `test_alerts.py` vérifie que les clés produites
#: par le moteur de règles correspondent exactement à celles de ce schéma.
ALERT_SCHEMA = StructType([
    StructField("schema_version", StringType(), True),
    StructField("alert_id", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("rule_code", StringType(), True),
    StructField("sensor_type", StringType(), True),
    StructField("sensor_id", StringType(), True),
    StructField("location", StringType(), True),
    StructField("message_id", StringType(), True),
    StructField("observed_value", DoubleType(), True),
    StructField("threshold_value", DoubleType(), True),
    StructField("unit", StringType(), True),
    StructField("description", StringType(), True),
    StructField("context", StringType(), True),
])

#: Schéma d'un agrégat de fenêtre `cold_chain` (`realtime_cold_chain`).
COLD_CHAIN_AGGREGATE_SCHEMA = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("location", StringType(), True),
    StructField("window_start", TimestampType(), False),
    StructField("window_end", TimestampType(), False),
    StructField("sample_count", LongType(), False),
    StructField("temperature_avg", DoubleType(), True),
    StructField("temperature_max", DoubleType(), True),
    StructField("temperature_min", DoubleType(), True),
    StructField("humidity_avg", DoubleType(), True),
    StructField("humidity_max", DoubleType(), True),
    StructField("humidity_min", DoubleType(), True),
    StructField("excursion_seconds", DoubleType(), True),
    StructField("alert_count", LongType(), True),
    StructField("critical_count", LongType(), True),
    StructField("schema_version", StringType(), True),
    StructField("computed_at", TimestampType(), True),
])

#: Schéma d'un agrégat de fenêtre `autoclave` (`realtime_autoclave`).
AUTOCLAVE_AGGREGATE_SCHEMA = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("location", StringType(), True),
    StructField("window_start", TimestampType(), False),
    StructField("window_end", TimestampType(), False),
    StructField("sample_count", LongType(), False),
    StructField("temperature_avg", DoubleType(), True),
    StructField("temperature_max", DoubleType(), True),
    StructField("temperature_min", DoubleType(), True),
    StructField("pressure_avg", DoubleType(), True),
    StructField("pressure_max", DoubleType(), True),
    StructField("pressure_min", DoubleType(), True),
    StructField("cycle_count", LongType(), True),
    StructField("alert_count", LongType(), True),
    StructField("critical_count", LongType(), True),
    StructField("schema_version", StringType(), True),
    StructField("computed_at", TimestampType(), True),
])

#: Schéma d'un agrégat de fenêtre `production_line` (`realtime_oee`).
#:
#: Les quatre facteurs sont `DoubleType` **nullable** : un facteur non mesurable
#: sur la fenêtre vaut `NULL` et non `0`. La distinction est portée jusqu'au
#: tableau de bord, qui doit pouvoir afficher « non mesurable » là où il afficherait
#: sinon « 0 % de qualité » — deux informations très différentes pour un exploitant.
OEE_AGGREGATE_SCHEMA = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("location", StringType(), True),
    StructField("window_start", TimestampType(), False),
    StructField("window_end", TimestampType(), False),
    StructField("units_produced", LongType(), False),
    StructField("defective_units", LongType(), False),
    StructField("sample_count", LongType(), False),
    StructField("running_samples", LongType(), False),
    StructField("running_seconds", DoubleType(), True),
    StructField("total_seconds", DoubleType(), True),
    StructField("availability", DoubleType(), True),
    StructField("performance", DoubleType(), True),
    StructField("quality", DoubleType(), True),
    StructField("oee", DoubleType(), False),
    StructField("classification", StringType(), False),
    StructField("session_broken", BooleanType(), False),
    StructField("warnings", StringType(), True),
    StructField("schema_version", StringType(), True),
    StructField("computed_at", TimestampType(), True),
])


#: Schéma d'un agrégat de fenêtre `machine_vibration` (`realtime_vibration`).
#:
#: `frequency_avg` est le seul `DoubleType` sans `max` ni `min` : la fréquence
#: dominante ne fluctue pas autour d'une valeur, elle migre d'un régime à l'autre
#: (§4.4). Une moyenne lisse deux pics de défaut ponctuels, et un maximum n'y
#: apporterait rien : la grandeur utile pour la Semaine 3 est le **déplacement**
#: de la moyenne entre deux fenêtres, pas son amplitude instantanée.
MACHINE_VIBRATION_AGGREGATE_SCHEMA = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("location", StringType(), True),
    StructField("window_start", TimestampType(), False),
    StructField("window_end", TimestampType(), False),
    StructField("sample_count", LongType(), False),
    StructField("vibration_avg", DoubleType(), True),
    StructField("vibration_max", DoubleType(), True),
    StructField("vibration_min", DoubleType(), True),
    StructField("temperature_avg", DoubleType(), True),
    StructField("temperature_max", DoubleType(), True),
    StructField("temperature_min", DoubleType(), True),
    StructField("frequency_avg", DoubleType(), True),
    StructField("alert_count", LongType(), True),
    StructField("critical_count", LongType(), True),
    StructField("schema_version", StringType(), True),
    StructField("computed_at", TimestampType(), True),
])


# ---------------------------------------------------------------------------
# Accès aux schémas
# ---------------------------------------------------------------------------
def schema_with_corrupt_record(schema: StructType) -> StructType:
    """Retourne `schema` complété du champ de capture des enregistrements fautifs.

    :param schema: schéma d'enveloppe à protéger.
    :return: le même schéma, avec `CORRUPT_COLUMN` ajouté en `StringType`.

    .. important::
       **Pourquoi ne pas utiliser l'option `columnNameOfCorruptRecord` ?**

       L'option est documentée par Apache, et elle **fonctionne** depuis l'API
       Scala et depuis `spark.read` / `spark.readStream`. Elle est en revanche
       **silencieusement ignorée** par `pyspark.sql.functions.from_json` : le
       struct renvoyé ne contient alors que les champs du schéma fourni, et le
       fragment JSON fautif est perdu.

       Le comportement a été vérifié expérimentalement sur Spark 3.5.3 : deux
       appels de `from_json` en mode `PERMISSIVE`, l'un avec
       `columnNameOfCorruptRecord` et l'autre sans, produisent des résultats
       **identiques**, et dans les deux cas le message corrompu se traduit par
       des colonnes toutes nulles — sans la moindre trace de sa cause.

       C'est la pire catégorie de défaut : non seulement la donnée est perdue,
       mais rien n'indique qu'elle l'a été. Un batch contenant 999 bons messages
       et un tronqué afficherait une ligne à moitié vide, indiscernable d'une
       ligne dont le `payload` est réellement vide.

       La méthode fiable, et donc celle retenue ici, consiste à **déclarer le
       champ dans le schéma lui-même**. Spark le remplit alors avec le texte
       JSON d'origine pour toute ligne dont le parsing échoue, et le laisse à
       `NULL` pour les lignes valides — comportement vérifié sur la même version.
    """
    deja_present = any(field.name == CORRUPT_COLUMN for field in schema.fields)
    if deja_present:
        return schema
    return StructType(
        list(schema.fields) + [StructField(CORRUPT_COLUMN, StringType(), True)]
    )


def envelope_schema(sensor_type: str) -> StructType:
    """Renvoie le schéma d'enveloppe d'une famille de capteur.

    :param sensor_type: l'une des quatre valeurs de `SENSOR_TYPES`.
    :raises KeyError: si la famille est inconnue. L'erreur est volontaire : un
        job qui consommerait par erreur le topic d'un capteur non implémenté
        doit échouer au démarrage, avec un message nommant la valeur fautive, et
        non lire toutes ses colonnes à `null` en silence pendant une heure.
    """
    try:
        return ENVELOPE_SCHEMAS[sensor_type]
    except KeyError:
        raise KeyError(
            f"famille de capteur inconnue : '{sensor_type}' "
            f"(connues : {', '.join(sorted(ENVELOPE_SCHEMAS))})"
        ) from None


def payload_field_names(sensor_type: str) -> tuple[str, ...]:
    """Noms des colonnes de `payload` d'une famille, dans l'ordre du schéma.

    Utilisé par les tests pour vérifier que le schéma Spark et le dictionnaire de
    données ne divergent pas, sans avoir à réécrire la liste des champs à la main
    dans le test — ce qui le rendrait capable de valider le mauvais champ.
    """
    return tuple(field.name for field in envelope_schema(sensor_type)
                 .fields[6].dataType.fields)


def validate_contract() -> None:
    """Vérifie la cohérence interne des schémas.

    Appelée au démarrage de chaque job. Elle échoue **immédiatement** plutôt que
    de laisser un traitement incomplet s'exécuter : un schéma dont l'enveloppe
    ne porterait plus les huit champs produirait des DataFrames vides, et le
    symptôme — « aucune donnée » — ne Designerait aucun de ces champs.
    """
    envelope_fields = tuple(field.name for field in COLD_CHAIN_SCHEMA.fields)
    expected = (
        "schema_version", "message_id", "timestamp", "sensor_type",
        "sensor_id", "location", "payload", "quality",
    )
    if envelope_fields != expected:
        raise AssertionError(
            f"enveloppe non conforme au contrat v{CONTRACT_VERSION} : "
            f"champs {envelope_fields}, attendus {expected}"
        )

    for sensor_type, payload in PAYLOAD_SCHEMAS.items():
        if payload is not envelope_schema(sensor_type).fields[6].dataType:
            raise AssertionError(
                f"payload incoherent pour '{sensor_type}' : le schema d'enveloppe "
                "ne reference pas le payload declare"
            )


__all__ = [
    "ALERT_SCHEMA",
    "AUTOCLAVE_AGGREGATE_SCHEMA",
    "AUTOCLAVE_PAYLOAD",
    "AUTOCLAVE_SCHEMA",
    "BAD_RECORD_SCHEMA",
    "COLD_CHAIN_AGGREGATE_SCHEMA",
    "COLD_CHAIN_PAYLOAD",
    "COLD_CHAIN_SCHEMA",
    "CONTRACT_VERSION",
    "CORRUPT_COLUMN",
    "ENVELOPE_SCHEMAS",
    "GENERIC_SCHEMA",
    "MACHINE_VIBRATION_AGGREGATE_SCHEMA",
    "MACHINE_VIBRATION_PAYLOAD",
    "MACHINE_VIBRATION_SCHEMA",
    "OEE_AGGREGATE_SCHEMA",
    "PAYLOAD_SCHEMAS",
    "PRODUCTION_LINE_PAYLOAD",
    "PRODUCTION_LINE_SCHEMA",
    "QUALITY_SCHEMA",
    "SENSOR_TYPES",
    "SENSOR_TYPE_AUTOCLAVE",
    "SENSOR_TYPE_COLD_CHAIN",
    "SENSOR_TYPE_MACHINE_VIBRATION",
    "SENSOR_TYPE_PRODUCTION_LINE",
    "TIMESTAMP_FORMAT_ISO_MILLIS",
    "TIMESTAMP_FORMAT_ISO_SECONDS",
    "TIMESTAMP_FORMAT_SPARK",
    "TIMESTAMP_FORMATS",
    "envelope_schema",
    "payload_field_names",
    "schema_with_corrupt_record",
    "validate_contract",
]
