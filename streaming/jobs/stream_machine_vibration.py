#!/usr/bin/env python
"""Job Structured Streaming -- vibration machine (`cannery.machine_vibration`).

Traite le topic Kafka de maintenance predictive et produit :

* des **agregats de fenetre glissante** (vitesse de vibration RMS, temperature de
  roulement, frequence dominante, nombre d'alertes) vers MinIO en Parquet,
  partitionnes par `dt` / `hour` ;
* les memes agregats vers PostgreSQL (`realtime_vibration`), par `foreachBatch`
  idempotent ;
* les **alertes** de seuil vers le topic `cannery.alerts` et la table
  `alerts_log` ;
* les messages non conformes vers la quarantaine MinIO.

Ce qui distingue ce job des trois autres
----------------------------------------
La chaine du froid mesure une **conformite de produit** : la merchandise engagee
depend de la temperature. L'autoclave mesure une **conformite de procede** : le
lot engage depend du couple temps/temperature. Le TRS mesure une **performance**.
La vibration, elle, ne mesure ni la conformite ni la performance d'un produit :
elle mesure **l'etat d'un organe de la machine** dans un but de maintenance
predictive.

Trois consequences concretes sur ce fichier :

1. **Le seuil n'est pas arbitraire, il est normatif.** Les valeurs appliquees
   sont celles de la norme ISO 10816 (voir plus bas), reprises du dictionnaire
   de donnees v1.0.0, §2.1. Elles ne sont pas definies ici : elles vivent dans
   `streaming/alerts.py`, avec les regles qui les appliquent, et
   `scripts/check_contract_consistency.py` verifie mecaniquement que le code et
   le dictionnaire disent la meme chose.
2. **La moyenne est une information, pas un verdict.** Un moteur naissant ne se
   voit pas dans une moyenne de cinq minutes : il se voit dans un **max** qui
   monte et dans la **derive** de la frequence dominante. C'est pourquoi
   l'agregat conserve moyenne, maximum et minimum de l'amplitude, et non une
   moyenne seule -- une moyenne seule passerait sous le seuil alors que la
   machine se degrade.
3. **Un seuil de vibration n'est pas un seuil de panne.** L'ISO 10816 classe
   une machine selon la **severite** du fonctionnement, pas selon son etat
   fonctionnel : la zone D n'est pas « cassee », c'est « intervention
   planifiable immediatement ». Ce que le job produit est donc une **aide a la
   decision**, pas une alarme de securite -- la distinction est le fondement
   meme de la maintenance predictive.

Les seuils ISO 10816 et leur signification
------------------------------------------
La norme evalue une machine par sa **vitesse de vibration RMS** (mm/s, bande
10 Hz - 10 kHz), et classe les machines par taille, de la plus petite a la plus
grosse. Pour chaque classe, elle definit des zones de fonctionnement ; le job
n'en retient que deux :

============  =================  ==================  =====================
Classe ISO    Zone C (WARNING)   Zone D (CRITICAL)   Type de machine
============  =================  ==================  =====================
I             1,8 mm/s           4,5 mm/s            tres petites machines
II            2,8 mm/s           7,1 mm/s            machines moyennes
III           4,5 mm/s           11,2 mm/s           grandes machines
IV            7,1 mm/s           18,0 mm/s           tres grandes machines
============  =================  ==================  =====================

`VIBRATION_THRESHOLDS` de `streaming/alerts.py` reproduit cette table pour que
l'exploitant puisse situer son materiel sans quitter le code.

.. important::
   **Ce projet n'applique pas (2,8 ; 7,1) mais (2,8 ; 4,5).**

   Les deux couples correspondent a la meme classe de machines, sous deux
   editions differentes de la norme : 7,1 mm/s est la zone D de l'ISO 10816-7
   (edition 2015), la ou 4,5 mm/s est la zone D de l'ISO 10816-3 (edition 2003)
   pour la classe II. Le dictionnaire de donnees v1.0.0 (§2.1) et le simulateur
   (§4.4) retiennent **ISO 10816-3**, avec 2,8 mm/s en WARNING et 4,5 mm/s en
   CRITICAL.

   Passer a 7,1 n'est donc pas un detail de constante : ce serait un changement
   de norme appliquee, qui doit se decider dans le dictionnaire **et** dans le
   code, sous le controle de `scripts/check_contract_consistency.py`. Tant que
   ce controle n'a pas ete etendu aux seuils de vibration, un changement
   unilateral serait un defaut de contrat silencieux : le producteur
   emettrait CRITICAL au-dessus de 4,5 mm/s, et le consommateur n'alerterait
   qu'au-dessus de 7,1 -- donc jamais sur la zone D que le dictionnaire qualifie
   d'« intervention immediate ».

La temperature de roulement a ses propres seuils (75 °C en WARNING, 95 °C en
CRITICAL, §2.1). Ils ne viennent pas de l'ISO mais du **lubrifiant** : au-dela
de 80 °C, un palier degrade son lubrifiant et voit sa duree de vie chuter. C'est
en pratique le levier d'action le plus precoce, parce que la temperature monte
avant que la vibration ne soit spectaculaire.

Choix de conception : fenetre et watermark
------------------------------------------
* **Fenetre de 5 minutes, pas de glissement de 1 minute.** Meme pas que les
  autres jobs, pour des raisons opposees a celles du froid. Une derive de
  roulement evolue sur plusieurs minutes : une fenetre plus courte la
  lisserait dans le bruit de mesure, une fenetre plus longue retarderait
  l'alerte. Cinq minutes cadrent la montee d'amplitude du simulateur (§4.4).
* **Watermark de 10 minutes.** Comme pour le froid, il doit depasser la latence
  reelle entre l'instant de mesure et l'arrivee du message. Il ne sert ici a rien
  d'autre qu'a tolerer un pont MQTT en retard : la vibration n'est pas
  chronologiquement critique au point de justifies une latence de quelques
  secondes de plus.
* **Une fenetre ouverte est reemise a chaque micro-batch.** Spark ne declare une
  fenetre close qu'apres le watermark ; avant, ses valeurs sont revisees. C'est
  la raison du `ON CONFLICT DO UPDATE` sur `realtime_vibration` : une reemission
  doit **mettre a jour**, pas dupliquer.

Ce que ce job ne fait pas (Semaine 3)
-------------------------------------
Trois analyses manquent, et leur absence est **voulue** -- les faire ici
produirait des chiffres non testes dans le chemin critique de la maintenance :

* **pas d'analyse FFT**. Le capteur publie une frequence dominante deja
  reduite, pas un spectre. Extraire un spectre demande le signal brut a la
  cadence d'echantillonnage, donc un capteur et un topic dedies.
* **pas de detection de defaut de roulement** (BPFO, BPFI, FGPT...). La
  migration de la frequence dominante vers le pic de defaut est la signature
  precoce du defaut, mais la qualifier demande le spectre : `frequency_avg`
  dans l'agregat est un **contexte**, pas un diagnostic.
* **pas d'apprentissage automatique**. La correlation entre amplitude,
  frequence et temperature est exactement ce qui rend le capteur exploitable
  par un modele ; mais un modele appris doit l'etre sur des donnees etiquetees,
  hors pipeline temps reel. Il appartient a `ml/`, pas ici.

Ce job fait donc le strict necessaire : des **agregats statistiques** et des
**seuils normatifs**. C'est ce socle, et lui seul, qui rendra la maintenance
predictive possible en Semaine 3 -- des agregats faux ne se rattrapent pas par
un modele meilleurs.

Noms de colonnes du payload
---------------------------
Ce job lit `payload.vibration_amplitude`, `payload.frequency` et
`payload.temperature` -- les noms du contrat v1.0.0, §4.4, produits par
`simulator/sensors/machine_vibration.py`. Les grandeurs portent leur **unite**
dans leur metadonnee, pas dans leur nom : l'amplitude est une vitesse RMS en
mm/s, la frequence le pic du spectre en Hz, la temperature celle du **roulement**
en °C -- et non celle de l'air ambiant, ce qui change tout : une consignation de
45 °C serait absurde pour de l'air, et elle est la normale d'un palier.

Le contrat v1.0.0 ne prevoit **pas** de `machine_status` pour cette famille : une
machine de conditionnement n'a pas d'etat a etats comme une autoclave, et son
etat Operationnel passe par les trois grandeurs et par le `anomaly_code` du
producteur. Le job n'invente donc pas de colonne d'etat qu'aucun message ne
porterait.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import functions as F

from streaming import sources, utils
from streaming.schemas import (
    ALERT_SCHEMA,
    MACHINE_VIBRATION_AGGREGATE_SCHEMA,
    MACHINE_VIBRATION_SCHEMA,
    SENSOR_TYPE_MACHINE_VIBRATION,
    validate_contract,
)

LOGGER = logging.getLogger("streaming.machine_vibration")

JOB_NAME = "cannery-machine-vibration"
TOPIC_ALERTS = "cannery.alerts"
TABLE_VIBRATION = "realtime_vibration"
TABLE_ALERTS = "alerts_log"


def build_arguments() -> argparse.Namespace:
    """Arguments de ligne de commande du job."""
    parser = argparse.ArgumentParser(
        description="Agregats temps reel de vibration machine "
                    "(Spark Structured Streaming)",
    )
    parser.add_argument("--topic", default="cannery.machine_vibration",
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


def compute_window_aggregates(valid, window: str, slide: str) -> object:
    """Agrege les mesures de vibration par fenetre glissante.

    :param valid: DataFrame enrichi par `sources.with_alerts`, porte par un
        watermark sur `event_time`.
    :param window: duree de la fenetre, syntaxe Spark.
    :param slide: pas de glissement, syntaxe Spark.
    :return: DataFrame d'agregats, une ligne par fenetre et par capteur.

    Les trois grandeurs du payload sont conservees avec moyenne, maximum et
    minimum -- sauf la frequence, dont seule la moyenne est utile : la frequence
    dominante ne « fluctue » pas autour d'une valeur, elle **migre** d'un regime a
    l'autre. Une moyenne de frequence n'a donc pas d'analogie avec un maximum, et
    deux pics de defaut ponctuels se lisseraient l'un l'autre.

    Aucune moyenne n'est remplacee par zero : une grandeur absente sur la
    fenetre vaut `NULL`, ce qui distingue « non mesure » de « mesure a zero ». La
    distinction est reprise telle quelle par la table PostgreSQL, dont les
    colonnes de mesures sont nullables.

    Les compteurs d'alertes sont en revanche coalesces a zero : `SUM` sur une
    fenetre sans aucune alerte ne doit pas produire un `NULL` que le tableau de
    bord afficherait « inconnu » la ou il doit afficher « 0 ».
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
            # Vitesse de vibration RMS (mm/s), grandeur principale ISO 10816.
            F.avg("payload.vibration_amplitude").alias("vibration_avg"),
            F.max("payload.vibration_amplitude").alias("vibration_max"),
            F.min("payload.vibration_amplitude").alias("vibration_min"),
            # Temperature du roulement (°C) : levier d'action le plus precoce.
            F.avg("payload.temperature").alias("temperature_avg"),
            F.max("payload.temperature").alias("temperature_max"),
            F.min("payload.temperature").alias("temperature_min"),
            # Frequence dominante (Hz) : contexte pour la Semaine 3, pas
            # diagnostic. Voir la docstring du module.
            F.avg("payload.frequency").alias("frequency_avg"),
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
    """Eclate les alertes en une ligne par alerte.

    :param valid: DataFrame enrichi par `sources.with_alerts`.
    :return: DataFrame des alertes typees, une ligne par alerte.

    Colonnes strictement identiques a celles de `alerts_log` : le `foreachBatch`
    construit son `INSERT` a partir des colonnes du DataFrame, et toute colonne
    surnumeraire ferait echouer l'ecriture sur un « column does not exist ».

    Le double `explode` puis `from_json` est necessaire, et non redondant avec
    le simple `explode` d'un autre job : `with_alerts` produit un tableau de
    **chaines** JSON, et non de structures. Sans le `from_json`, il n'y a pas de
    colonne `alert.rule_code` a projeter.
    """
    exploded = valid.select(
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
        F.explode("alert_payloads").alias("alert_json"),
    )

    return exploded.select(
        F.from_json(F.col("alert_json"), ALERT_SCHEMA).alias("alert"),
        # `sensor_type` est repris de l'enveloppe, pas recalcule : la table
        # `alerts_log` le declare NOT NULL et le JSON d'alerte ne le porte pas
        # comme colonne de premier niveau exploitable ici. Sans cette colonne,
        # l'ecriture echoue sur une `NotNullViolation` dont le message ne
        # mentionne ni le job, ni la requete, ni la connexion -- qui, elle,
        # fonctionne parfaitement.
        F.col("sensor_type"),
        F.col("sensor_id"),
        F.col("location"),
        F.col("message_id"),
        F.col("event_time"),
    ).select(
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
        # Le contexte est stocke en JSONB : on le garde en texte ici, la
        # conversion en JSONB est faite par PostgreSQL.
        F.col("alert.context").alias("context_json"),
        F.lit(utils.utc_now()).alias("ingested_at"),
    )


def main() -> int:
    """Point d'entree du job.

    Meme structure que `stream_autoclave.py` : trois requetes streaming, deux
    destinations par requete, un checkpoint par requete.

    ==========================  ========================  ===================
    Requete                      Ecriture 1               Ecriture 2
    ==========================  ========================  ===================
    `…-aggregates`               Parquet MinIO             `realtime_vibration`
    `…-alerts`                   topic `cannery.alerts`    `alerts_log`
    (quarantaine)                Parquet MinIO             —
    ==========================  ========================  ===================

    La quarantaine est portee par une requete distincte parce qu'elle est
    alimentee par un flux **non fenetre** : la mixer aux agregats l'imposerait
    de la retraiter a chaque revision de fenetre, ce qui dupliquerait ses
    enregistrements sans raison.

    Chaque requete a son checkpoint, donc son propre etat d'offsets : c'est la
    consequence directe de `foreachBatch`, dont l'unite de coherence est le
    batch d'une requete et non l'ensemble des requetes.
    """
    arguments = build_arguments()
    logging.basicConfig(
        level=getattr(logging, arguments.log_level),
        format="%(asctime)s | %(levelname)-7s | %(name)-22s | %(message)s",
    )
    validate_contract()

    storage = utils.StorageConfig()
    spark = utils.build_spark_session(JOB_NAME, storage)

    lakehouse_path = arguments.lakehouse_path or storage.lakehouse_path(
        "machine_vibration_5m"
    )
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
        raw, MACHINE_VIBRATION_SCHEMA, SENSOR_TYPE_MACHINE_VIBRATION
    )

    # --- 2. Horodatage ------------------------------------------------------
    timed = sources.with_event_time_column(valid)

    # Un message dont `event_time` est nul est retire du flux traite et conserve
    # en quarantaine : sans `event_time` il ne peut pas etre fenetre, et le
    # laisser passer ferait echouer le `withWatermark` du batch entier.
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

    # --- 3. Enrichissement, watermark, fenetrage ----------------------------
    with_alerts = sources.with_alerts(usable, SENSOR_TYPE_MACHINE_VIBRATION)
    watermarked = with_alerts.withWatermark("event_time", arguments.watermark)
    aggregates = compute_window_aggregates(
        watermarked, arguments.window, arguments.slide
    )
    alerts = build_alert_stream(with_alerts)

    # --- 4. Gestionnaires d'ecriture ----------------------------------------
    def persist_aggregates(batch_df, batch_id: int) -> None:
        """Ecrit un batch d'agregats vers MinIO puis PostgreSQL.

        L'ordre est delibere : MinIO d'abord. C'est la destination **durable**,
        et elle echoue typiquement d'une absence de reseau ; PostgreSQL vient
        ensuite. L'inverse ferait echouer le batch sur un indisponibilite
        momentanee de la base alors que le data lake, lui, etait disponible.
        """
        if batch_df.isEmpty():
            return
        # `window_start` et non `event_time` : le DataFrame d'agregats ne porte
        # plus `event_time`, la colonne `win` ayant ete dereferencee puis
        # supprimee. C'est aussi la seule borne presente dans chaque ligne, donc
        # la seule qui definisse son grain.
        partitioned = utils.add_partition_columns(
            batch_df, event_column="window_start"
        )
        rows = partitioned.count()
        utils.write_batch_parquet(
            partitioned,
            path=f"{lakehouse_path}/aggregates",
            expected_schema=MACHINE_VIBRATION_AGGREGATE_SCHEMA,
            partition_by=("dt", "hour"),
        )
        utils.write_postgres_batch(
            partitioned.drop("dt", "hour"),
            jdbc_url=storage.postgres_jdbc_url,
            table=TABLE_VIBRATION,
            properties=jdbc_properties,
            key_columns=("window_start", "window_end", "sensor_id"),
            conflict_updates=(
                "location", "sample_count", "vibration_avg", "vibration_max",
                "vibration_min", "temperature_avg", "temperature_max",
                "temperature_min", "frequency_avg", "alert_count",
                "critical_count", "schema_version", "computed_at",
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

    # --- 5. Demarrage et attente --------------------------------------------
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
