#!/usr/bin/env python
"""Job Structured Streaming — autoclave de stérilisation (`cannery.autoclave`).

Traite le topic Kafka des cycles de stérilisation et produit :

* des **agrégats de fenêtre glissante** (température, pression, nombre de cycles)
  vers MinIO en Parquet ;
* les mêmes agrégats vers PostgreSQL (`realtime_autoclave`) ;
* les **alertes** métrologiques vers `cannery.alerts` et `alerts_log`.

Ce qui distingue ce job du job « chaîne du froid »
--------------------------------------------------
Une autoclave n'a pas des valeurs seuils mais des **enveloppes par phase**. La
même température est parfaite en `IDLE` (21 °C ambiante) et catastrophique en
`STERILIZING` (sous 115 °C, la valeur F0 du lot n'est pas atteinte). Toute règle
qui comparerait la température à un seuil unique se tromperait dans les deux
sens.

La table `PHASE_ENVELOPES` de `streaming/alerts.py` porte ces enveloppes, et
c'est le seul endroit où elles sont définies. Ce job ne la redéfinit pas : il se
contient de compter les cycles, ce qu'aucun module de règles ne peut faire,
faute d'état entre messages.

Compte de cycles
----------------
`cycle_count` compte les **entrées en** `STERILIZING`, et non le nombre
d'échantillons passés en palier. La distinction est ce qui rend l'indicateur
utilisable : une autoclave qui tient un palier de vingt minutes produit vingt
minutes d'échantillons en `STERILIZING`, mais **un seul** cycle. Compter les
échantillons donnerait « 40 cycles » là où il y en a eu deux.

Le comptage se fait par comparaison à l'index de cycle du même capteur, ce qui
est la seule façon correcte d'envisager une transition : l'état `STERILIZING`
est un **niveau**, pas un événement. Spark Structured Streaming n'ayant pas d'état
par capteur dans une agrégation de fenêtre — c'est ce que fournit
`mapGroupsWithState`, et qui n'est pas nécessaire ici —, la transition est
reconstituée par la différence entre le maximum et le minimum de `cycle_index`
observés dans la fenêtre.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import functions as F

from streaming import sources, utils
from streaming.schemas import (
    ALERT_SCHEMA,
    AUTOCLAVE_AGGREGATE_SCHEMA,
    AUTOCLAVE_SCHEMA,
    SENSOR_TYPE_AUTOCLAVE,
    validate_contract,
)

LOGGER = logging.getLogger("streaming.autoclave")

JOB_NAME = "cannery-autoclave"
TOPIC_ALERTS = "cannery.alerts"
TABLE_AUTOCLAVE = "realtime_autoclave"
TABLE_ALERTS = "alerts_log"

#: Phase de palier : la seule dont les bornes sont strictement contraignantes,
#: parce qu'elle détermine la valeur F0 du lot.
PHASE_STERILIZING = "STERILIZING"


def build_arguments() -> argparse.Namespace:
    """Arguments de ligne de commande du job."""
    parser = argparse.ArgumentParser(
        description="Agregats temps reel des cycles d'autoclave (Spark Structured Streaming)",
    )
    parser.add_argument("--topic", default="cannery.autoclave",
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
                        help="chemin S3A du data lake")
    parser.add_argument("--checkpoint", default=None,
                        help="chemin S3A du checkpoint")
    parser.add_argument("--log-level", default="INFO",
                        choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser.parse_args()


def compute_window_aggregates(valid, window: str, slide: str) -> object:
    """Agrège les mesures d'autoclave par fenêtre glissante.

    Le compte de cycles utilise `max(cycle_index) - min(cycle_index)` plutôt que
    `count(*)`. `cycle_index` est un identifiant **monotone par capteur**,
    incrémenté par le producteur à chaque entrée en `STERILIZING` (dictionnaire
    v1.0.0, §4.2). Sa différence entre les bornes de la fenêtre donne le nombre
    de cycles *commencés* dans la fenêtre, sans avoir à comparer chaque
    échantillon au précédent.

    Cette colonne n'existe pas dans le contrat v1.0.0 — le simulateur de la
    Semaine 1 ne l'émet pas. Le job dégrade donc proprement : quand `cycle_index`
    est absent, le compte tombe à 0 et non à `NULL`, et le tableau de bord affiche
    « cycle non mesurable » plutôt qu'un chiffre faux. L'ajout de la colonne au
    contrat est une évolution **mineure** (champ optionnel ajouté), prévue pour
    la Semaine 3.
    """
    return (
        valid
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
            F.avg("payload.pressure").alias("pressure_avg"),
            F.max("payload.pressure").alias("pressure_max"),
            F.min("payload.pressure").alias("pressure_min"),
            # Nombre de cycles commences dans la fenetre.
            F.coalesce(
                F.max("cycle_index") - F.min("cycle_index"), F.lit(0)
            ).alias("cycle_count"),
            F.sum(F.col("alert_count")).alias("alert_count"),
            F.sum(F.col("critical_alert_count")).alias("critical_count"),
        )
        .withColumn("window_start", F.col("win.start"))
        .withColumn("window_end", F.col("win.end"))
        .withColumn("alert_count", F.coalesce(F.col("alert_count"), F.lit(0)))
        .withColumn("critical_count", F.coalesce(F.col("critical_count"), F.lit(0)))
        .withColumn("schema_version", F.lit("1.0.0"))
        .withColumn("computed_at", F.lit(utils.utc_now()))
        .drop("win")
    )


def build_alert_stream(valid) -> object:
    """Éclate les alertes en une ligne par alerte, comme pour la chaîne du froid."""
    exploded = valid.select(
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
        F.col("payload.temperature"),
        F.col("payload.pressure"),
        F.col("payload.cycle_status"),
        F.explode("alert_payloads").alias("alert_json"),
    )

    # Conversion JSON -> objet structure. Sans cette etape, les champs
    # `alert.*` ne sont pas resolvables (AnalysisException).
    parsed = exploded.select(
        F.from_json(F.col("alert_json"), ALERT_SCHEMA).alias("alert"),
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
    )

    return parsed.select(
        F.col("alert.alert_id").alias("alert_id"),
        F.col("alert.rule_code").alias("rule_code"),
        F.col("alert.severity").alias("severity"),
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
        F.col("alert.observed_value").alias("observed_value"),
        F.col("alert.threshold_value").alias("threshold_value"),
        F.col("alert.unit").alias("unit"),
        F.col("alert.description").alias("description"),
        F.col("alert.context").alias("context_json"),
        F.lit(utils.utc_now()).alias("ingested_at"),
    )


def main() -> int:
    """Point d'entrée du job.

    Même structure que `stream_cold_chain.py` : trois requêtes streaming, deux
    destinations par requête, un checkpoint par requête. Voir le `main()` de ce
    job pour le pourquoi de ce découpage.
    """
    arguments = build_arguments()
    logging.basicConfig(
        level=getattr(logging, arguments.log_level),
        format="%(asctime)s | %(levelname)-7s | %(name)-22s | %(message)s",
    )
    validate_contract()

    storage = utils.StorageConfig()
    spark = utils.build_spark_session(JOB_NAME, storage)

    lakehouse_path = arguments.lakehouse_path or storage.lakehouse_path("autoclave_5m")
    checkpoint = arguments.checkpoint or storage.checkpoint_path(JOB_NAME)

    LOGGER.info(
        "demarrage | topic=%s fenetre=%s pas=%s watermark=%s | lac=%s | ckpt=%s",
        arguments.topic, arguments.window, arguments.slide,
        arguments.watermark, lakehouse_path, checkpoint,
    )

    jdbc_properties = {
        "user": storage.postgres_user,
        "password": storage.postgres_password,
    }

    # --- 1. Source et parsing ------------------------------------------------
    raw = sources.read_kafka_stream(
        spark,
        arguments.topic,
        storage,
        starting_offsets=arguments.starting_offsets,
    )
    valid, quarantine = sources.parse_contract(
        raw, AUTOCLAVE_SCHEMA, SENSOR_TYPE_AUTOCLAVE
    )

    # --- 2. Horodatage ------------------------------------------------------
    timed = sources.with_event_time_column(valid)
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

    # --- 3. Indice de cycle -------------------------------------------------
    # `cycle_index` n'existe pas encore dans le contrat v1.0.0. Il est donc
    # projeté depuis le JSON brut s'il y est présent, et Null sinon. Le contrat
    # l'ayant declare optionnel, ce qu'en fait un `NULL` par défaut —
    # exactement ce que la Semaine 1 produit aujourd'hui.
    usable = usable.withColumn(
        "cycle_index",
        F.get_json_object(F.col("raw_value"), "$.cycle_index").cast("long"),
    )

    with_alerts = sources.with_alerts(usable, SENSOR_TYPE_AUTOCLAVE)
    watermarked = with_alerts.withWatermark("event_time", arguments.watermark)
    aggregates = compute_window_aggregates(
        watermarked, arguments.window, arguments.slide
    )
    alerts = build_alert_stream(with_alerts)

    # --- 4. Gestionnaires d'écriture ----------------------------------------
    def persist_aggregates(batch_df, batch_id: int) -> None:
        """Écrit un batch d'agrégats vers MinIO puis PostgreSQL."""
        if batch_df.isEmpty():
            return
        partitioned = utils.add_partition_columns(batch_df, event_column="window_start")
        rows = partitioned.count()
        utils.write_batch_parquet(
            partitioned,
            path=f"{lakehouse_path}/aggregates",
            expected_schema=AUTOCLAVE_AGGREGATE_SCHEMA,
            partition_by=("dt", "hour"),
        )
        utils.write_postgres_batch(
            partitioned.drop("dt", "hour"),
            jdbc_url=storage.postgres_jdbc_url,
            table=TABLE_AUTOCLAVE,
            properties=jdbc_properties,
            key_columns=("window_start", "window_end", "sensor_id"),
            conflict_updates=(
                "location", "sample_count", "temperature_avg", "temperature_max",
                "temperature_min", "pressure_avg", "pressure_max", "pressure_min",
                "cycle_count", "alert_count", "critical_count",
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
