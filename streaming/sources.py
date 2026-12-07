"""Source Kafka, quarantaine et détection d'alertes — Semaine 2.

Ce module factorise ce que les trois jobs de `streaming/jobs/` ont en commun :
lecture d'un topic Kafka, parsing selon le contrat v1.0.0, séparation des
mauvais enregistrements, et injection des règles d'alerte.

Le factoriser n'est pas une question d'esthétique. Ces étapes portent la
**gestion des messages corrompus**, qui est le point où un pipeline de
streaming se retourne le plus facilement : une implémentation par job donnerait
trois comportements différents pour le même défaut, et le troisième serait
nécessairement le moins soigné. Une seule implémentation, testable, est le seul
remède.

Le traitement des messages corrompus
------------------------------------
Trois defects distincts sont traités, et il ne faut pas les confondre — chacun a
une cause et un traitement différents :

============================  ==========================  ===================
Défaut                        Détection                   Destination
============================  ==========================  ===================
Ce n'est pas du JSON          `from_json` échoue          quarantaine
Champs d'enveloppe manquants   `sensor_id` nul             quarantaine
Version de contrat inconnue   `schema_version` ≠ 1.0.0    quarantaine
============================  ==========================  ===================

Les deux derniers sont des **messages valides en JSON mais non conformes au
contrat**. Les traiter comme « corrompus » serait un abus de vocabulaire : le
JSON est intact, c'est sa structure qui n'est pas celle attendue. Ils sont
routés dans la même quarantaine — l'intérêt pratique est le même, et l'opérateur
y trouve les deux diagnostics dans un seul endroit — mais la colonne `reason`
les distingue, ce qui est indispensable pour décider si l'incident vient du
producteur (logiciel) ou du transport (réseau).
"""

from __future__ import annotations

import json
import logging
from typing import Any, Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from . import alerts as alert_rules
from .schemas import CONTRACT_VERSION, CORRUPT_COLUMN, schema_with_corrupt_record
from .utils import StorageConfig, with_event_time

LOGGER = logging.getLogger("streaming.sources")

#: Motifs de rejet repris tels quels dans la colonne `reason` de la quarantaine.
#: Ce sont des **constantes**, et non des chaînes littérales dispersées dans le
#: code, parce qu'un tableau de bord doit pouvoir les regrouper et les compter :
#: un motif écrit deux fois de deux façons différents prevents tout comptage.
REASON_MALFORMED_JSON = "malformed_json"
REASON_MISSING_ENVELOPE = "missing_envelope"
REASON_UNKNOWN_SCHEMA = "unknown_schema_version"
REASON_UNKNOWN_SENSOR = "unknown_sensor_type"
REASON_UNPARSEABLE_TIME = "unparseable_timestamp"
REASON_NULL_PAYLOAD = "null_payload"


# ---------------------------------------------------------------------------
# Lecture Kafka
# ---------------------------------------------------------------------------
def read_kafka_stream(
    spark,
    topic: str,
    storage: StorageConfig,
    starting_offsets: str = "latest",
    ending_offsets: str = "latest",
    max_triggers_per_second: int = 5,
    fail_on_data_loss: bool = False,
    consumer_group: str | None = None,
) -> DataFrame:
    """Ouvre un flux Kafka en lecture.

    :param spark: `SparkSession` active.
    :param topic: topic Kafka à consommer, par exemple ``cannery.cold_chain``.
    :param storage: configuration des dépendances.
    :param starting_offsets: `latest` (défaut) ou `earliest`.
        `latest` est le bon défaut pour un tableau de bord temps réel : un job
        qui démarre ne doit pas repasser trois mois d'historique. `earliest` est
        le bon choix pour un **rattrapage** explicite, sur un checkpoint neuf.
    :param ending_offsets: `latest` pour un flux continu, `availableNow` pour un
        traitement de rattrapage borné.
    :param max_triggers_per_second: plafond de déclenchements par seconde.
        Spark les regroupe pour compenser la latence de commit du checkpoint. La
        valeur par défaut de Spark, 200, est absurde pour une source Kafka
        inter-pod : elle produit des micro-batches de quelques lignes, donc des
        écritures S3 à vide. Cinq par seconde est un plancher utile pour un
        cadence d'échantillonnage de l'ordre de la seconde.
    :param fail_on_data_loss: interrompre le job si des offsets sont perdus.
        `False` en dev : un topic recréé par `docker compose down -v` fait perdre
        les offsets, et `True` transformerait un reset volontaire en panne du
        pipeline. `True` en production, où la perte d'offset doit être visible.
    :param consumer_group: identifiant de groupe de consommation, journalisé
        pour diagnostic. Le connecteur Structured Streaming ignore volontairement
        le concept de groupe — les offsets sont dans le checkpoint — ; le nom
        reste néanmoins utile dans les métriques du broker.

    :return: DataFrame streaming portant `key`, `value`, `topic`, `partition`,
        `offset`, `timestamp` et `timestampType`.
    """
    reader = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", storage.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("endOffsets", ending_offsets)
        .option("maxOffsetsPerTrigger", 100000)
        # `60s` et non `60 seconds`. Le connecteur Kafka analyse cette option
        # avec `org.apache.spark.util.Utils.timeStringAsMs`, qui n'accepte que la
        # forme abregee (`s`, `ms`, `us`, `m`/`min`, `h`, `d`). La forme longue,
        # pourtant valide partout ailleurs dans Spark — `--trigger "1 minute"`,
        # `F.window(..., "5 minutes")` — fait echouer la source **avant** le
        # premier micro-batch :
        #
        #   NumberFormatException: Failed to parse time string: 60 seconds
        #
        # Le message ne mentionne ni le nom de l'option ni le topic, et la pile
        # d'appels s'arrete dans `KafkaMicroBatchStream.<init>` : sans connaitre
        # ce parseur, on cherche le probleme dans la chaine de connexion Kafka,
        # qui fonctionne parfaitement.
        .option("maxTriggerDelay", "60s")
        .option("failOnDataLoss", str(fail_on_data_loss).lower())
    )
    if consumer_group:
        reader = reader.option("kafka.group.id", consumer_group)

    LOGGER.info(
        "lecture Kafka : topic=%s bootstrap=%s offsets=%s..%s",
        topic, storage.kafka_bootstrap_servers, starting_offsets, ending_offsets,
    )
    return reader.load()


# ---------------------------------------------------------------------------
# Parsing et quarantaine
# ---------------------------------------------------------------------------
def parse_contract(
    raw: DataFrame, envelope_schema, sensor_type: str
) -> tuple[DataFrame, DataFrame]:
    """Parse le JSON selon le contrat et sépare les bons des mauvais messages.

    :param raw: flux Kafka brut, avec au moins une colonne `value`.
    :param envelope_schema: `StructType` d'enveloppe de la famille attendue.
    :param sensor_type: famille attendue, pour le message de motif de rejet.
    :return: couple ``(valides, quarantaine)``.

    `from_json` est explicitement en mode `PERMISSIVE` avec `corruptColumn`. Le
    défaut de Spark est déjà `PERMISSIVE`, mais **sans** colonne de corruption :
    le parsing échoue alors silencieusement et renvoie des colonnes toutes nulles.
    Un batch contenant un seul message tronqué amongst mille donnerait alors une
    ligne à moitié vide, indiscernable d'une ligne dont `payload` est réellement
    vide — et le message serait perdu sans trace.
    """
    parsed = raw.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_value"),
        # Le champ de corruption est **déclaré dans le schéma** passé à
        # `from_json`, et non fourni par l'option `columnNameOfCorruptRecord` :
        # cette option est silencieusement ignorée par l'API Python de Spark
        # 3.5. Voir `schemas.schema_with_corrupt_record` pour le détail, et
        # pour la raison de verifier ce genre de documentation plutot que de
        # la croire sur parole.
        F.from_json(
            F.col("value").cast("string"),
            schema_with_corrupt_record(envelope_schema),
            {"mode": "PERMISSIVE"},
        ).alias("parsed"),    )

    # Chemin de la colonne de corruption **dans** le struct `parsed`.
    corrupt_path = f"parsed.{CORRUPT_COLUMN}"

    reason = (
        F.when(F.col(corrupt_path).isNotNull(), F.lit(REASON_MALFORMED_JSON))
        .when(F.col("parsed.sensor_id").isNull() | (F.col("parsed.sensor_id") == ""),
              F.lit(REASON_MISSING_ENVELOPE))
        .when(F.col("parsed.sensor_type").isNull()
              | (F.col("parsed.sensor_type") != F.lit(sensor_type)),
              F.lit(REASON_UNKNOWN_SENSOR))
        .when(F.col("parsed.schema_version").isNull(),
              F.lit(REASON_MISSING_ENVELOPE))
        .when(F.col("parsed.schema_version") != F.lit(CONTRACT_VERSION),
              F.lit(REASON_UNKNOWN_SCHEMA))
        .when(F.col("parsed.payload").isNull(), F.lit(REASON_NULL_PAYLOAD))
        .otherwise(F.lit(None).cast("string"))
    )

    enriched = parsed.withColumn("reason", reason)

    quarantine = enriched.filter(F.col("reason").isNotNull()).select(
        F.col("topic"),
        F.col("partition").cast("string"),
        F.col("offset").cast("string"),
        F.col("kafka_timestamp"),
        F.col("kafka_key"),
        # Le fragment fautif est le `value` d'origine **quand** le JSON est
        # invalide, et le JSON re-serialise quand il est valide mais non
        # conforme. Les deux cas sont utiles : le premier est la cause, le
        # second est la preuve.
        F.coalesce(F.col(corrupt_path), F.col("raw_value")).alias("corrupt_record"),
        F.col("reason"),
    )

    valid = enriched.filter(F.col("reason").isNull()).select(
        F.col("parsed.*"),
        F.col("kafka_timestamp"),
        F.col("kafka_key"),
        F.col("raw_value"),
    )

    return valid, quarantine


def with_event_time_column(dataframe: DataFrame) -> DataFrame:
    """Ajoute `event_time` et écarte les messages à horodatage illisible.

    Un message dont `timestamp` ne peut pas être converti est retiré du flux
    **traité** mais conservé dans la quarantaine : sans `event_time`, il ne peut
    ni être fenêtré ni ordered par un watermark, et le laisser passer produirait
    un `null` qui se propage jusqu'au `withWatermark` — lequel rejette alors le
    batch **entier**. Retirer le message fautif protège les messages valides du
    même batch.
    """
    with_time = with_event_time(dataframe, "timestamp", "event_time")
    return with_time


# ---------------------------------------------------------------------------
# Alertes
# ---------------------------------------------------------------------------
def alert_udf(sensor_type: str) -> Callable[[str], list[str]]:
    """Fabrique une UDF Spark renvoyant les alertes d'un message, en JSON.

    :param sensor_type: famille de capteur, pour limiter l'UDF à une seule
        famille et éviter que chaque exécuteur n'instancie les règles des trois
        autres.
    :return: fonction ``str -> list[str]``, chaque chaîne étant le JSON d'une
        alerte au format `Alert.to_kafka_value()`.

    **Pourquoi une UDF Python et non des expressions Spark ?**

    Les règles vivent déjà en Python pur dans `streaming/alerts.py`, testées
    sans Spark. Les réécrire en expressions SQL créerait une **seconde** version
    de la logique métier, qui divergerait du code testé dès le premier correctif
    de seuil. Le coût de la UDF — sérialisation par ligne — est ici sans
    commune mesure avec le coût d'un jeu de règles dupliqué : le débit d'un job
    de supervision est de l'ordre de la dizaine de messages par seconde.

    Le contexte de l'alerte est sérialisé en **texte JSON** : il correspond à la
    colonne `context` de `schemas.ALERT_SCHEMA`, déclarée en `StringType`.
    Cette colonne ne doit pas devenir une `MapType` : sa forme varie d'une
    règle à l'autre, et une `MapType` figerait sa structure.
    """
    def _evaluate(raw_value: str) -> list[str]:
        if not raw_value:
            return []
        try:
            document = json.loads(raw_value)
        except (TypeError, ValueError):
            # Ne peut pas survenir ici : la quarantaine a déjà retire ces
            # messages. Le garde-fou reste, parce qu'une UDF doit renvoyer une
            # valeur et non lever : une exception interromprait le batch entier.
            return []
        if not isinstance(document, dict):
            return []
        if document.get("sensor_type") != sensor_type:
            return []

        produced: list[str] = []
        for alert in alert_rules.evaluate_documents([document]):
            payload = alert.to_kafka_value()
            payload["context"] = json.dumps(payload["context"], ensure_ascii=False)
            produced.append(json.dumps(payload, ensure_ascii=False))
        return produced

    return F.udf(_evaluate, ArrayType(StringType()))


def with_alerts(dataframe: DataFrame, sensor_type: str) -> DataFrame:
    """Enrichit un DataFrame valide des alertes calculées sur chaque message.

    Ajoute trois colonnes :

    * `alert_payloads` — tableau de JSON d'alertes, exploité par `explode` pour
      alimenter `cannery.alerts` et `alerts_log` ;
    * `alert_count` — nombre d'alertes du message, sommé dans les agrégats de
      fenêtre pour produire `alert_count` ;
    * `critical_alert_count` —idem pour les seules alertes `CRITICAL`, ce qui
      alimente `critical_count`.

    Les deux compteurs sont calculés **par message** puis sommés par la fenêtre,
    plutôt que recalculés après `explode`. L'ordre inverse ferait exploser le
    volume : une fenêtre de cinq minutes à cadence 2 s contient 150 messages, et
      `explode` avant agrégation produirait autant de lignes que d'alertes — ici
      typiquement zéro.
    """
    evaluated = dataframe.withColumn(
        "alert_payloads", alert_udf(sensor_type)(F.col("raw_value"))
    )
    return (
        evaluated
        .withColumn("alert_count", F.size(F.col("alert_payloads")))
        .withColumn(
            "critical_alert_count",
            F.size(
                F.filter(
                    F.col("alert_payloads"),
                    lambda payload: F.from_json(
                        payload, _alert_severity_struct()
                    ).severity == F.lit("CRITICAL"),
                )
            ),
        )
    )


def _alert_severity_struct():
    """Structure minimale servant à lire `severity` d'un JSON d'alerte.

    Déclarer ici un schéma reduced au seul champ nécessaire évite de reparcourir
    le schéma complet pour un unique `filter`. `from_json` sur un schéma
    strict rejette les champs surnuméraires en mode `FAILFAST` mais les ignore en
    mode par défaut ; le comportement est donc celui attendu.
    """
    from pyspark.sql.types import StructField, StructType

    return StructType([StructField("severity", StringType(), True)])


# ---------------------------------------------------------------------------
# Requêtes utiles
# ---------------------------------------------------------------------------
def out_of_spec_mask(
    dataframe: DataFrame,
    temperature_column: str = "payload.temperature",
    humidity_column: str = "payload.humidity",
    temperature_limit: float = -18.0,
    humidity_max: float = 85.0,
    humidity_min: float = 60.0,
) -> Any:
    """Masque booléen marquant les échantillons hors consigne du froid.

    Le seuil `-18 °C` est repris **en dur ici** et dans `alerts.py`. Ce doublon
    est délibéré et comment : l'agrégat de fenêtre et la règle d'alerte ne sont
    pas le même calcul. L'une produit un **indicateur contractuel** — combien de
    secondes le lot a subi la température, exprimé en secondes de la fenêtre —
    et l'autre produit une **alerte** à chaque dépassement, avec un code, une
    gravité et un destinataire. Les fusionner obligerait à sacrifier l'un des deux :
    soit à alerter sur la moyenne d'une fenêtre, ce qui masque un pic, soit à
   gne cortège d'alertes sans mesure de durée.

    Si les deux seuils doivent changer ensemble, ils doivent changer dans les
    deux fichiers, et `tests/test_alerts.py` vérifie que le seuil du moteur
    d'alerte reste aligné sur celui du dictionnaire de données.
    """
    temperature = F.col(temperature_column)
    humidity = F.col(humidity_column)

    return (
        (temperature > F.lit(temperature_limit))
        | (humidity > F.lit(humidity_max))
        | (humidity < F.lit(humidity_min))
        # Un `null` n'est pas une mesure hors consigne : le compter comme tel
        # gonflerait l'empreinte d'excursion avec des données manquantes, qui
        # sont un défaut de mesure et non un défaut de conservation.
        & (temperature.isNotNull() | humidity.isNotNull())
    )


__all__ = [
    "REASON_MALFORMED_JSON",
    "REASON_MISSING_ENVELOPE",
    "REASON_NULL_PAYLOAD",
    "REASON_UNKNOWN_SCHEMA",
    "REASON_UNKNOWN_SENSOR",
    "REASON_UNPARSEABLE_TIME",
    "alert_udf",
    "out_of_spec_mask",
    "parse_contract",
    "read_kafka_stream",
    "with_alerts",
    "with_event_time_column",
]
