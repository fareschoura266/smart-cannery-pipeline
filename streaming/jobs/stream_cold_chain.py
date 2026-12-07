#!/usr/bin/env python
"""Job Structured Streaming — chaîne du froid (`cannery.cold_chain`).

Traite le topic Kafka de la Semaine 1 et produit :

* des **agrégats de fenêtre glissante** (moyenne, min, max de température et
  d'humidité, durée cumulée d'excursion) vers MinIO en Parquet ;
* les mêmes agrégats vers PostgreSQL (`realtime_cold_chain`), par `foreachBatch`
  idempotent ;
* les **alertes** déclenchées vers le topic `cannery.alerts` et la table
  `alerts_log`.

Fenetre glissante et watermark
------------------------------
Deux paramètres gouvernent la fenêtre, et ils ne répondent pas à la même
question :

* **la durée de fenêtre** (`--window`, 5 min par défaut) est une décision
  métier : c'est l'horizon sur lequel on veut suivre la chambre. Une fenêtre trop
  courte produit des agrégats qui oscillent au bruit de mesure ; une trop longue
  masque un incident.
* **le pas de glissement** (`--slide`, 1 min par défaut) est la résolution
  temporelle de la sortie. Une fenêtre glissante produit une sortie toutes les
  `slide` secondes.
* **le watermark** (`--watermark`, 10 min par défaut) est la tolérance aux
  données en retard.

Le watermark mérite une explication, car c'est le mécanisme qui distingue un
pipeline robuste d'un pipeline qui perd des données en silence. Spark ne peut
déclarer une fenêtre close que s'il sait qu'aucun message portant un
`event_time` antérieur à sa fin ne peut plus arriver. Cette certitude est
fondée sur l'observation que le temps d'événement maximal vu progresse ; le
watermark est exactement cela : « je m'engage à ne plus accepter de message
antérieur à *instant maximal − latence tolérée* ».

Deux consequences :

1. **Un message arrivant après le watermark est ignoré.** Avec 10 minutes de
   tolérance, il faut un désaccord d'horloge ou une partition en retard de plus
   de dix minutes pour perdre une donnée — ce qui est le comportement voulu.
2. **Une fenêtre n'est écrite qu'à la clôture**, c'est-à-dire quand le watermark
   a dépassé sa fin. Une fenêtre encore ouverte est réémise à chaque micro-batch
   avec des valeurs révisées. C'est la raison du `ON CONFLICT DO UPDATE` côté
   PostgreSQL : ces réémissions doivent **mettre à jour**, pas dupliquer.

Le choix de 10 minutes n'est pas arbitraire : il doit dépasser la latence
maximale observée entre l'instant de mesure et l'arrivée du message. Un pont MQTT
dont le broker est sur un autre site peut introduire plusieurs secondes ; un
producteur dont l'horloge a dérivé peut en introduire davantage. Dix minutes est
une marge confortable pour une liaison locale, et se règle en fonction de la
mesure — pas par.default.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import functions as F

from streaming import sources, utils
from streaming.schemas import (
    ALERT_SCHEMA,
    COLD_CHAIN_AGGREGATE_SCHEMA,
    COLD_CHAIN_SCHEMA,
    SENSOR_TYPE_COLD_CHAIN,
    validate_contract,
)

LOGGER = logging.getLogger("streaming.cold_chain")

JOB_NAME = "cannery-cold-chain"
TOPIC_ALERTS = "cannery.alerts"
TABLE_COLD_CHAIN = "realtime_cold_chain"
TABLE_ALERTS = "alerts_log"


def build_arguments() -> argparse.Namespace:
    """Arguments de ligne de commande du job."""
    parser = argparse.ArgumentParser(
        description="Agregats temps reel de la chaine du froid (Spark Structured Streaming)",
    )
    parser.add_argument("--topic", default="cannery.cold_chain",
                        help="topic Kafka source")
    parser.add_argument("--window", default="5 minutes",
                        help="duree de la fenetre glissante (defaut : 5 minutes)")
    parser.add_argument("--slide", default="1 minute",
                        help="pas de glissement de la fenetre (defaut : 1 minute)")
    parser.add_argument("--watermark", default="10 minutes",
                        help="tolerance aux donnees en retard (defaut : 10 minutes)")
    parser.add_argument("--trigger", default="1 minute",
                        help="periode de declenchement des micro-batches")
    parser.add_argument("--starting-offsets", default="latest",
                        choices=("latest", "earliest"),
                        help="offset de depart Kafka")
    parser.add_argument("--lakehouse-path", default=None,
                        help="chemin S3A du data lake (defaut : derive de MINIO_*)")
    parser.add_argument("--checkpoint", default=None,
                        help="chemin S3A du checkpoint (defaut : derive du nom du job)")
    parser.add_argument("--log-level", default="INFO",
                        choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser.parse_args()


def parse_window_duration(raw: str) -> int:
    """Convertit une durée Spark (« 5 minutes ») en secondes.

    Nécessaire parce que `excursion_seconds` doit être exprimé en **secondes**
    pour être comparable d'une fenêtre à l'autre, alors que l'agrégation travaille
    naturellement en minutes ou en heures. Sans conversion, une fenêtre de 5
    minutes produirait une empreinte d'excursion en minutes et une fenêtre de 1
    heure la produirait en heures : deux chiffres sans commune mesure dans la
    même colonne.
    """
    text = raw.strip().lower()
    units = {
        "second": 1, "seconds": 1, "s": 1,
        "minute": 60, "minutes": 60, "min": 60,
        "hour": 3600, "hours": 3600, "h": 3600,
    }
    for suffix, multiplier in sorted(units.items(), key=lambda kv: -len(kv[0])):
        if text.endswith(suffix):
            digits = text[: -len(suffix)].strip()
            if digits.isdigit():
                return int(digits) * multiplier
    raise ValueError(
        f"duree de fenetre illisible : '{raw}' "
        "(attendu : par exemple '5 minutes', '1 hour', '30 seconds')"
    )


def compute_window_aggregates(valid: "object", window: str, slide: str,
                               interval_seconds: int) -> "object":
    """Agrège les mesures valides par fenêtre glissante.

    :param valid: DataFrame des messages conformes au contrat.
    :param window: durée de la fenêtre, syntaxe Spark.
    :param slide: pas de glissement, syntaxe Spark.
    :param interval_seconds: durée de la fenêtre en secondes, pour convertir la
        durée d'excursion.
    :return: DataFrame d'agrégats prêt à écrire, une ligne par fenêtre et capteur.

    L'empreinte d'excursion est calculée par `count` sur le masque hors consigne,
    puis multipliée par la durée d'échantillonnage **estimée**. C'est une
    approximation, et l'estimation elle-même mérite d'être dite : avec un
    échantillonnage régulier à intervalle `d`, `n` échantillons représentent
    `n × d` secondes. Le pas réel est estimé par le rapport
    `fenêtre / nombre d'échantillons`, ce qui reste exact tant que la cadence
    d'émission est régulière — ce qu'elle est par construction du simulateur, et
    ce que le §3 du contrat exige du producteur (« cadence déclarée »).

    Une alternative serait d'exploiter `max(event_time) - min(event_time)`, plus
    exacte mais qui **sous-estime** une fenêtre contenant un seul échantillon
    (écart nul alors que la fenêtre représente 5 minutes). Le rapport
    `fenêtre / n` penche dans l'autre sens, mais l'erreur est bornée par un
    intervalle d'échantillonnage, ce qui reste négligeable devant une empreinte
    d'excursion qui se compte en minutes.
    """
    enriched = valid.withColumn(
        "out_of_spec",
        sources.out_of_spec_mask(
            valid,
            temperature_limit=COLD_CHAIN_TEMPERATURE_LIMIT,
            humidity_max=COLD_CHAIN_HUMIDITY_MAX,
            humidity_min=COLD_CHAIN_HUMIDITY_LOW,
        ),
    )

    # Un `null` doit être traité comme conforme, jamais comme hors consigne :
    # une donnée manquante est un défaut de mesure, pas un défaut de froid.
    # Le masque le garantit déjà ; ce `coalesce` protège d'un `null` qui
    # parviendrait d'une autre branche.
    enriched = enriched.withColumn(
        "out_of_spec", F.coalesce(F.col("out_of_spec"), F.lit(False))
    )

    return (
        enriched
        .groupBy(
            F.window("event_time", window, slide).alias("win"),
            F.col("sensor_id"),
            F.col("location"),
        )
        .agg(
            F.count(F.lit(1)).alias("sample_count"),
            F.avg("payload.temperature").alias("temperature_avg"),
            F.max("payload.temperature").alias("temperature_max"),
            F.min("payload.temperature").alias("temperature_min"),
            F.avg("payload.humidity").alias("humidity_avg"),
            F.max("payload.humidity").alias("humidity_max"),
            F.min("payload.humidity").alias("humidity_min"),
            F.sum(F.when(F.col("out_of_spec"), 1).otherwise(0)).alias("excursion_samples"),
            F.sum(F.col("alert_count")).alias("alert_count"),
            F.sum(F.col("critical_alert_count")).alias("critical_count"),
        )
        .withColumn("window_start", F.col("win.start"))
        .withColumn("window_end", F.col("win.end"))
        # Conversion en secondes de l'empreinte : nombre d'échantillons
        # hors consigne × durée d'échantillonnage estimée.
        .withColumn(
            "excursion_seconds",
            F.col("excursion_samples") * (F.lit(interval_seconds) / F.col("sample_count")),
        )
        .withColumn("alert_count", F.coalesce(F.col("alert_count"), F.lit(0)))
        .withColumn("critical_count", F.coalesce(F.col("critical_count"), F.lit(0)))
        .withColumn("schema_version", F.lit("1.0.0"))
        .withColumn("computed_at", F.lit(utils.utc_now()))
        .drop("win", "excursion_samples")
    )


def build_alert_stream(valid: "object") -> "object":
    """Éclate les alertes en une ligne par alerte.

    :param valid: DataFrame enrichi par `sources.with_alerts`.
    :return: DataFrame des alertes typées, une ligne par alerte.

    `explode` est **le** point de bascule de ce job : il transforme un tableau
    d'alertes porté par chaque message en lignes indépendantes, que l'on peut
    ensuite écrire vers Kafka et PostgreSQL comme des enregistrements ordinaires.

    Sans `explode`, chaque message porterait un tableau et PostgreSQL recevrait
    des tableaux Python — inexploitables en agrégat, et impossibles à requêter.
    """
    exploded = valid.select(
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
        F.col("payload.temperature"),
        F.col("payload.humidity"),
        F.col("quality.status"),
        F.explode("alert_payloads").alias("alert_json"),
    )

    return exploded.select(
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
        F.col("temperature"),
        F.col("humidity"),
        F.col("status"),
        F.from_json(F.col("alert_json"), ALERT_SCHEMA).alias("alert"),
    ).select(
        F.col("alert.alert_id").alias("alert_id"),
        F.col("alert.rule_code").alias("rule_code"),
        F.col("alert.severity").alias("severity"),
        # `sensor_type` est repris de l'enveloppe, pas recalcule : la table
        # `alerts_log` le declare NOT NULL et le JSON d'alerte ne le porte pas.
        # Sans cette colonne l'ecriture echoue sur une `NotNullViolation` dont
        # le message ne mentionne ni le job, ni la requete, ni la connexion —
        # qui, elle, fonctionne parfaitement.
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
        F.col("alert.observed_value").alias("observed_value"),
        F.col("alert.threshold_value").alias("threshold_value"),
        F.col("alert.unit").alias("unit"),
        F.col("alert.description").alias("description"),
        # Le contexte est stocké en JSONB : on le garde en texte ici, la
        # conversion en JSONB est faite par PostgreSQL.
        F.col("alert.context").alias("context_json"),
        F.lit(utils.utc_now()).alias("ingested_at"),
    )


#: Seuils de consigne de la chambre froide. Repris du dictionnaire v1.0.0 §2.1.
#: Ils sont exposés ici parce que l'agrégat d'excursion et la règle d'alerte ne
#: sont pas le même calcul (voir `sources.out_of_spec_mask`).
COLD_CHAIN_TEMPERATURE_LIMIT = -18.0
COLD_CHAIN_HUMIDITY_MAX = 85.0
COLD_CHAIN_HUMIDITY_LOW = 60.0


def main() -> int:
    """Point d'entrée du job.

    Cinq destinations sont alimentées, réparties sur **deux** requêtes
    streaming :

    ==========================  ========================  ====================
    Requête                      Écriture 1                Écriture 2
    ==========================  ========================  ====================
    `…-aggregates`               Parquet MinIO             `realtime_cold_chain`
    `…-alerts`                   topic `cannery.alerts`    `alerts_log`
    (quarantaine)                Parquet MinIO             —
    ==========================  ========================  ====================

    La quarantaine est portée par une requête distincte parce qu'elle est
    alimentée par un flux **non fenêtré** : la mixer aux agrégats l'imposerait
    de la retraiter à chaque révision de fenêtre, ce qui dupliquerait les
    enregistrements de quarantaine sans raison.

    Chaque requête a son checkpoint, donc son propre état d'offsets. C'est la
    conséquence directe de `foreachBatch` : le batch est l'unité de cohérence
    entre les destinations d'une même requête, et non entre requêtes.
    """
    arguments = build_arguments()
    logging.basicConfig(
        level=getattr(logging, arguments.log_level),
        format="%(asctime)s | %(levelname)-7s | %(name)-22s | %(message)s",
    )
    validate_contract()

    storage = utils.StorageConfig()
    spark = utils.build_spark_session(JOB_NAME, storage)

    lakehouse_path = arguments.lakehouse_path or storage.lakehouse_path("cold_chain_5m")
    checkpoint = arguments.checkpoint or storage.checkpoint_path(JOB_NAME)
    interval_seconds = parse_window_duration(arguments.window)

    LOGGER.info(
        "demarrage | topic=%s fenetre=%s pas=%s watermark=%s | lac=%s | ckpt=%s",
        arguments.topic, arguments.window, arguments.slide,
        arguments.watermark, lakehouse_path, checkpoint,
    )

    jdbc_properties = {
        "user": storage.postgres_user,
        "password": storage.postgres_password,
    }

    # --- 1. Source Kafka et parsing -----------------------------------------
    raw = sources.read_kafka_stream(
        spark,
        arguments.topic,
        storage,
        starting_offsets=arguments.starting_offsets,
    )
    valid, quarantine = sources.parse_contract(
        raw, COLD_CHAIN_SCHEMA, SENSOR_TYPE_COLD_CHAIN
    )

    # --- 2. Horodatage ------------------------------------------------------
    timed = sources.with_event_time_column(valid)

    # Un message dont `event_time` est nul est retiré du flux traité et envoyé
    # en quarantaine : sans `event_time`, il ne peut pas être fenêtré, et le
    # faire passer ferait échouer le `withWatermark` du batch entier.
    unparsable = timed.filter(~F.col("_event_time_parsed")).select(
        F.lit(arguments.topic).alias("topic"),
        F.lit("?").alias("partition"),
        F.lit("?").alias("offset"),
        F.col("kafka_timestamp"),
        F.col("kafka_key"),
        F.col("raw_value").alias("corrupt_record"),
        F.lit(sources.REASON_UNPARSEABLE_TIME).alias("reason"),
    )
    quarantine = quarantine.unionByName(unparsable, allowMissingColumns=True)

    usable = timed.filter(F.col("_event_time_parsed")).drop("_event_time_parsed")
    with_alerts = sources.with_alerts(usable, SENSOR_TYPE_COLD_CHAIN)

    # --- 3. Watermark, fenêtre, alertes -------------------------------------
    watermarked = with_alerts.withWatermark("event_time", arguments.watermark)
    aggregates = compute_window_aggregates(
        watermarked, arguments.window, arguments.slide, interval_seconds
    )
    alerts = build_alert_stream(with_alerts)

    # --- 4. Gestionnaires d'écriture ----------------------------------------
    def persist_aggregates(batch_df, batch_id: int) -> None:
        """Écrit un batch d'agrégats vers MinIO puis PostgreSQL.

        L'ordre est délibéré : MinIO d'abord. C'est la destination **durable**,
        et elle échoue typiquement d'une absence de réseau ; PostgreSQL vient
        ensuite. L'inverse ferait échouer le batch sur un indisponibilité
        momentanée de la base alors que le data lake, lui, était disponible.
        """
        if batch_df.isEmpty():
            return
        # `window_start`, pas `event_time` : le DataFrame d'agregats ne porte
        # plus `event_time`, la colonne `win` ayant ete dereferencee puis
        # supprimee. C'est aussi la seule borne de fenetre qui soit presente
        # dans chaque ligne, donc la seule qui definisse son grain.
        partitioned = utils.add_partition_columns(
            batch_df, event_column="window_start"
        )
        rows = partitioned.count()
        utils.write_batch_parquet(
            partitioned,
            path=f"{lakehouse_path}/aggregates",
            expected_schema=COLD_CHAIN_AGGREGATE_SCHEMA,
            partition_by=("dt", "hour"),
        )
        utils.write_postgres_batch(
            partitioned.drop("dt", "hour"),
            jdbc_url=storage.postgres_jdbc_url,
            table=TABLE_COLD_CHAIN,
            properties=jdbc_properties,
            key_columns=("window_start", "window_end", "sensor_id"),
            conflict_updates=(
                "location", "sample_count", "temperature_avg", "temperature_max",
                "temperature_min", "humidity_avg", "humidity_max", "humidity_min",
                "excursion_seconds", "alert_count", "critical_count",
                "schema_version", "computed_at",
            ),
        )
        utils.log_batch(JOB_NAME, batch_id, rows, rows, "fenetres ecrites")

    def persist_alerts(batch_df, batch_id: int) -> None:
        """Publie un batch d'alertes vers Kafka puis PostgreSQL."""
        if batch_df.isEmpty():
            return
        rows = batch_df.count()
        utils.write_batch_kafka(
            batch_df, TOPIC_ALERTS, storage.kafka_bootstrap_servers,
            key_column="alert_id",
        )
        utils.write_postgres_batch(
            batch_df,
            jdbc_url=storage.postgres_jdbc_url,
            table=TABLE_ALERTS,
            properties=jdbc_properties,
            key_columns=("alert_id",),
            conflict_updates=("description", "context_json", "ingested_at"),
        )
        utils.log_batch(JOB_NAME, batch_id, rows, rows, "alertes ecrites")

    def persist_quarantine(batch_df, batch_id: int) -> None:
        """Conserve les messages non conformes pour investigation."""
        if batch_df.isEmpty():
            return
        rows = batch_df.count()
        utils.write_batch_parquet(
            batch_df,
            path=f"{lakehouse_path}/quarantine",
            expected_schema=None,
            partition_by=("topic",),
        )
        utils.log_batch(JOB_NAME, batch_id, rows, rows, "messages en quarantaine")

    # --- 5. Démarrage et attente --------------------------------------------
    queries = [
        utils.start_batch_query(
            aggregates, persist_aggregates,
            checkpoint=f"{checkpoint}/aggregates", name=f"{JOB_NAME}-aggregates",
            trigger_interval=arguments.trigger,
        ),
        utils.start_batch_query(
            alerts, persist_alerts,
            checkpoint=f"{checkpoint}/alerts", name=f"{JOB_NAME}-alerts",
            trigger_interval=arguments.trigger,
        ),
        utils.start_batch_query(
            quarantine, persist_quarantine,
            checkpoint=f"{checkpoint}/quarantine", name=f"{JOB_NAME}-quarantine",
            trigger_interval=arguments.trigger,
        ),
    ]

    utils.await_queries(queries, JOB_NAME)
    return 0


if __name__ == "__main__":
    sys.exit(main())
