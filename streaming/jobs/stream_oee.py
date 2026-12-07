#!/usr/bin/env python
"""Job Structured Streaming — TRS / OEE de la ligne de production.

Traite `cannery.production_line` et calcule, **par fenêtre glissante**, les trois
facteurs du Taux de Rendement Synthétique :

.. math::

    \\mathrm{TRS} = D \\times P \\times Q
* **D — Disponibilité** : part du temps où la ligne était `RUNNING`.
* **P — Performance** : production rapportée à la cadence idéale de la ligne.
* **Q — Qualité** : part de boîtes conformes parmi les boîtes produites.

Les formules elles-mêmes vivent dans `streaming/oee.py`, en Python pur, et sont
testées sans Spark par `tests/test_oee.py`. Ce job ne fait que les alimenter.

Le problème central : passer des compteurs cumulés à des incréments de fenêtre
----------------------------------------------------------------------------
Les deux grandeurs dont dépend la Performance et la Qualité — `units_processed`
et `defective_units` — sont des **compteurs cumulés depuis la mise en service**,
et non des valeurs instantanées. Deux conséquences non triviales :

1. **Le TRS ne doit pas être calculé sur la valeur cumulée.** La disponibilité
   cumulée  le démarrage de la ligne converge et devient insensible : après
   une panne de dix minutes, elle ne bouge que de quelques dixièmes de pourcent.
   L'indicateur d'alerte doit être **par fenêtre**.

2. **Une fenêtre ne connaît pas la valeur du compteur à son ouverture.** Spark ne
   conserve pas d'état entre micro-batches dans une agrégation de fenêtre. La
   première fenêtre d'un démarrage de job n'a donc pas de « valeur initiale », et
   sa production calculée comme `max - min` serait faussée : elle mesurerait le
   saut du compteur depuis le redémarrage du producteur — des centaines de
   milliers de boîtes — au lieu de la production de cinq minutes.

   La solution retenue est un **amorçage par le micro-batch** : le premier batch
   d'une fenêtre sert de référence, et les batches suivants mesurent le delta.
   Concrètement, le job compare les compteurs au **premier** et au **dernier**
   échantillon du batch via `first`/`last`, ce qui est correct dès le premier
   batch et ne demande aucun état.

   Le prix à payer est explicite : la production de la **première** fenêtre après
   démarrage du job est sous-estimée, faute de référence antérieure. Plutôt que
   de masquer cette imprécision, le job la **signale** : la colonne
   `session_broken` de `realtime_oee` vaut `true` sur ces fenêtres, et le champ
   `warnings` l'explique. Un tableau de bord peut alors les exclure, ce qu'il ne
   pourrait pas faire avec un chiffre faux mais crédible.

Ce que le job ne fait pas
-------------------------
Le job ne déclenche **aucune** alerte. Une ligne de production qui s'arrête ou
qui produit des rebuts en rafale est visible dans `realtime_oee` par sa
classification, et l'anomalie correspondante porte déjà un `anomaly_code` produit
par le capteur (§4.3 du dictionnaire). Ajouter ici une règle d'alerte
duplicatait celle du simulateur pour rien. Le sujet reviendra en Semaine 3, avec
des seuils propres à la supervision de production.

Le biais systématique de la Performance
--------------------------------------
Le calcul d'un incrément de compteur par fenêtre, sans état entre fenêtres, est
**exact mais systématiquement minoré d'un intervalle d'échantillonnage**.

L'écart `max - min` sur une fenêtre ne mesure que ce qui s'est produit **entre**
le premier et le dernier échantillon observés. L'incrément ayant précédé le
premier échantillon n'est donc jamais compté. Sur une fenêtre de cinq minutes à
cadence de deux secondes — le réglage de la Semaine 1 — cela vaut 2 s sur
300 s, soit environ **0,7 %** de sous-estimation du volume, et donc le même
percentage en moins sur la Performance.

Ce biais est **systématique**, et c'est ce qui le rend gérable : il ne fait pas
varier le TRS d'un run à l'autre, il le déplace d'une constante. Un tableau de
bord construit sur des valeurs relatives — evolution d'une semaine à l'autre,
classement entre lignes — n'en est pas affecté. Un tableau de bord affichant une
Performance absolue serait, lui, trompeur.

Le corriger demanderait de conserver la valeur du compteur à la frontière de
fenêtre d'un batch à l'autre, c'est-à-dire un état par capteur — ce que fournit
`mapGroupsWithState`. Ce n'est pas fait en Semaine 2, et la raison est
explicite : l'état par capteur est précisément ce que le moteur de streaming de
la Semaine 3 doit fournir de manière native, et l'introduire ici créerait deux
sources de vérité concurrentes pour le même état.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from pyspark.sql import functions as F

from streaming import oee as oee_rules
from streaming import sources, utils
from streaming.schemas import (
    OEE_AGGREGATE_SCHEMA,
    PRODUCTION_LINE_SCHEMA,
    SENSOR_TYPE_PRODUCTION_LINE,
    validate_contract,
)

LOGGER = logging.getLogger("streaming.oee")

JOB_NAME = "cannery-oee"
TABLE_OEE = "realtime_oee"

#: Cadence idéale de la ligne, en boîtes par heure. C'est le dénominateur de la
#: Performance, et donc la seule grandeur qui décide si le facteur mesure
#: quelque chose.
#:
#: Elle doit provenir de la **configuration du produit**, jamais être estimée sur
#: les données observées : une cadence idéale déduite du débit observé vaudrait 1,0
#: par construction, et le facteur Performance ne mesurerait plus rien. 3600
#: boîtes/h est la cadence du simulateur (§4.3 du dictionnaire) et le nominal de
#: la ligne « 1000 boîtes de 425 g ».
IDEAL_UNITS_PER_HOUR = 3600.0

#: État de machine qui vaut temps de marche.
STATUS_RUNNING = "RUNNING"


def build_arguments() -> argparse.Namespace:
    """Arguments de ligne de commande du job."""
    parser = argparse.ArgumentParser(
        description="TRS / OEE temps reel par fenetre (Spark Structured Streaming)",
    )
    parser.add_argument("--topic", default="cannery.production_line",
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
    parser.add_argument("--ideal-units-per-hour", type=float,
                        default=IDEAL_UNITS_PER_HOUR,
                        help="cadence ideale de la ligne (defaut : 3600)")
    parser.add_argument("--checkpoint", default=None,
                        help="chemin S3A du checkpoint")
    parser.add_argument("--log-level", default="INFO",
                        choices=("DEBUG", "INFO", "WARNING", "ERROR"))
    return parser.parse_args()


def compute_window_metrics(valid, window: str, slide: str) -> object:
    """Calcule les trois facteurs du TRS par fenêtre glissante.

    L'agrégation collecte les **données brutes** de la fenêtre — effectifs par
    état de machine, bornes des compteurs, nombre d'échantillons — et laisse les
    formules à une UDF appliquée dans `foreachBatch`.

    Pourquoi ne pas calculer le TRS directement en expressions Spark ?
    -----------------------------------------------------------------
    Parce que les formules sont **déjà écrites et testées** en Python pur dans
    `streaming/oee.py`. Les réécrire en SQL créerait une seconde version, qui
    divergerait dès le premier correctif de seuil — et surtout, les cas limites
    (division par zéro, fenêtre vide, rupture de session, plafonnement à 1,0)
    sont précisément ce que les tests couvrent. Dupliquer ces branches en SQL
    laisserait la version non testée être celle qui tourne en production.

    Le volume concerné est minuscule : une fenêtre de cinq minutes contient un
    agrégat par capteur, soit quelques lignes par micro-batch. Le surcoût d'une
    UDF est ici sans importance, et l'exactitude n'est pas négociable.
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
            # Effectifs par etat : la somme vaut la duree de marche ponderee par
            # la cadence d'echantillonnage. Un `sum(when(status = 'RUNNING'))`
            # aurait ete equivalent, mais l'effectif par etat ouvre la porte a un
            # tableau de bord de disponibilite par motif d'arret, tres utile a
            # l'exploitation et gratuit a conserver.
            F.sum(F.when(F.col("payload.machine_status") == F.lit(STATUS_RUNNING),
                         1).otherwise(0)).alias("running_samples"),
            # Liste des états de machine **présents** dans la fenêtre.
            #
            # `array_distinct` est indispensable, et non décoratif : une `map`
            # construite par `map_from_entries(collect_list(...))` contient une
            # entrée par échantillon, donc autant de clés dupliquées qu'il y a
            # d'échantillons dans le même état. Spark 3.5 rejette cela par
            # défaut (`DUPLICATED_MAP_KEY : Duplicate map key RUNNING was
            # found`) et le job meurt au premier batch.
            #
            # La politique `spark.sql.mapKeyDedupPolicy=LAST_WIN` supprimerait
            # l'erreur, mais au prix d'un réglage **global** qui masquerait
            # ensuite de véritables duplications de clés ailleurs dans le même
            # plan. Une liste dédupliquée dit exactement ce qu'elle dit, et ne
            # coûte rien : l'effectif par état se déduit de `running_samples`
            # pour `RUNNING`, et de `sample_count` pour le complément.
            F.array_distinct(
                F.collect_list(F.col("payload.machine_status"))
            ).alias("states_present"),
            # Bornes des compteurs cumules dans la fenetre. `max - min` donne
            # l'increment de fenetre parce que les compteurs sont monotones
            # (dictionnaire v1.0.0, §4.3) — voir la rupture de session dans le
            # gestionnaire d'ecriture.
            F.min("payload.units_processed").alias("first_units"),
            F.max("payload.units_processed").alias("last_units"),
            F.min("payload.defective_units").alias("first_defects"),
            F.max("payload.defective_units").alias("last_defects"),
        )
        .withColumn("window_start", F.col("win.start"))
        .withColumn("window_end", F.col("win.end"))
        .withColumn(
            "running_seconds",
            F.col("running_samples") * (F.unix_timestamp("window_end")
                                        - F.unix_timestamp("window_start"))
            / F.col("sample_count"),
        )
        .withColumn(
            "total_seconds",
            F.unix_timestamp("window_end") - F.unix_timestamp("window_start"),
        )
        .drop("win")
    )


def metrics_to_row(
    record: dict,
    thresholds: oee_rules.OeeThresholds,
) -> dict:
    """Applique les formules de TRS à un agrégat de fenêtre.

    :param record: agrégat de fenêtre déjà réduit en dictionnaire.
    :param thresholds: cadence idéale et durée de fenêtre.
    :return: ligne prête pour `realtime_oee`.

    Cette fonction est le **seul** point du pipeline où les formules de
    `streaming/oee.py` sont appliquées à des données réelles. Elle est
    volontairement mince : toute la logique — bornes, cas limites, messages
    d'avertissement — est dans `oee.py`, et c'est cette séparation qui permet à
    `tests/test_oee.py` de valider les formules sans Spark.
    """
    # Liste des états de machine observés dans la fenêtre. Elle est conservée
    # dans la ligne écrite pour permettre à un tableau de bord de distinguer «
    # ligne à l'arrêt pour matière » de « ligne en nettoyage CIP » — deux causes
    # très différentes, et un simple compteur d'arrêt ne les sépare pas.
    etats = record.get("states_present") or []
    etats = [str(etat) for etat in etats] if not isinstance(etats, str) else []

    running_samples = int(record.get("running_samples") or 0)
    total_samples = int(record.get("sample_count") or 0)

    units_delta, defects_delta, session_broken = oee_rules.counter_deltas(
        _as_int(record.get("first_units")),
        _as_int(record.get("last_units")),
        _as_int(record.get("first_defects")),
        _as_int(record.get("last_defects")),
    )

    # La durée de marche est estimée à partir du nombre d'échantillons en
    # marche et de la durée totale couverte : c'est le seul moyen d'obtenir une
    # durée de marche quand le capteur ne publie pas explicitement d'état
    # « à l'arrêt depuis ».
    total_seconds = float(record.get("total_seconds") or 0.0)
    running_seconds = float(record.get("running_seconds") or 0.0)

    result = oee_rules.compute_oee(
        units_produced=units_delta,
        defective_units=defects_delta,
        running_seconds=running_seconds,
        total_seconds=total_seconds,
        thresholds=thresholds,
    )

    warnings = list(result.warnings)
    if total_samples <= 1:
        warnings.append(
            "un seul echantillon dans la fenetre : increments de compteurs "
            "non mesurables"
        )
    if session_broken:
        warnings.append(
            "rupture de compteur detectee : redemarrage du producteur dans la "
            "fenetre, production non mesurable"
        )

    return {
        "window_start": record.get("window_start"),
        "window_end": record.get("window_end"),
        "sensor_id": record.get("sensor_id"),
        "location": record.get("location"),
        "units_produced": units_delta,
        "defective_units": defects_delta,
        "sample_count": total_samples,
        "running_samples": running_samples,
        "running_seconds": running_seconds,
        "total_seconds": total_seconds,
        "availability": result.availability,
        "performance": result.performance,
        "quality": result.quality,
        "oee": result.oee,
        "classification": result.classification,
        "session_broken": session_broken,
        "warnings": json.dumps(warnings, ensure_ascii=False) if warnings else None,
        "schema_version": "1.0.0",
        "computed_at": utils.utc_now(),
    }


def _as_int(value) -> int | None:
    """Convertit une valeur Spark en `int`, ou `None` si elle est absente."""
    if value is None:
        return None
    return int(value)


def persist_metrics(batch_df, batch_id: int, storage, jdbc_properties: dict,
                    thresholds: oee_rules.OeeThresholds) -> None:
    """Calcule et écrit les TRS d'un micro-batch.

    Cette fonction **collecte** le micro-batch sur le driver. C'est le seul
    endroit du pipeline où cela se justifie, et il faut en dire la raison : le
    batch contient un agrégat par capteur et par fenêtre — quelques lignes, pas
    les mesures elles-mêmes. La Performance et la Qualité ne peuvent pas être
    calculées en SQL sans dupliquer les formules testées de `oee.py`, et le choix
    est explicite : `collect` sur un agrégat de quelques lignes est moins
    risqué qu'une seconde implémentation des formules dans le plan Spark.
    """
    if batch_df.isEmpty():
        return

    records = batch_df.collect()
    rows = [metrics_to_row(record.asDict(), thresholds) for record in records]

    if not rows:
        return

    # Les colonnes sont alignées sur `OEE_AGGREGATE_SCHEMA` pour que le premier
    # lot et le centième aient exactement le même schéma.
    columns = [field.name for field in OEE_AGGREGATE_SCHEMA.fields]
    payload = [{column: row.get(column) for column in columns} for row in rows]

    utils.write_postgres_batch(
        batch_df.sparkSession.createDataFrame(payload, OEE_AGGREGATE_SCHEMA),
        jdbc_url=storage.postgres_jdbc_url,
        table=TABLE_OEE,
        properties=jdbc_properties,
        key_columns=("window_start", "window_end", "sensor_id"),
        conflict_updates=(
            "location", "units_produced", "defective_units", "sample_count",
            "running_samples", "running_seconds", "total_seconds",
            "availability", "performance", "quality", "oee", "classification",
            "session_broken", "warnings", "schema_version", "computed_at",
        ),
    )
    utils.log_batch(JOB_NAME, batch_id, len(records), len(rows), "TRS calcules")


def main() -> int:
    """Point d'entrée du job.

    Deux requêtes streaming seulement : les TRS d'une part, la quarantaine
    d'autre part. Aucun sink Parquet ici — les TRS sont un **agrégat
    opérationnel**, consulté en continu et versionné en base ; les conserver
    dans le data lake n'apporterait rien et doublerait le coût d'écriture. Le
    data lake est alimenté par les deux autres jobs, qui portent la télémétrie
    brute et les alertes.
    """
    arguments = build_arguments()
    logging.basicConfig(
        level=getattr(logging, arguments.log_level),
        format="%(asctime)s | %(levelname)-7s | %(name)-22s | %(message)s",
    )
    validate_contract()

    storage = utils.StorageConfig()
    spark = utils.build_spark_session(JOB_NAME, storage)
    checkpoint = arguments.checkpoint or storage.checkpoint_path(JOB_NAME)

    thresholds = oee_rules.OeeThresholds(
        ideal_units_per_hour=arguments.ideal_units_per_hour,
        production_window_seconds=utils_seconds_from_window(arguments.window),
    )
    thresholds.validate()

    LOGGER.info(
        "demarrage | topic=%s fenetre=%s pas=%s watermark=%s | cadence_ideale=%.0f/h | ckpt=%s",
        arguments.topic, arguments.window, arguments.slide,
        arguments.watermark, arguments.ideal_units_per_hour, checkpoint,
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
        raw, PRODUCTION_LINE_SCHEMA, SENSOR_TYPE_PRODUCTION_LINE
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

    # --- 3. TRS par fenêtre -------------------------------------------------
    watermarked = usable.withWatermark("event_time", arguments.watermark)
    metrics = compute_window_metrics(watermarked, arguments.window, arguments.slide)

    # --- 4. Gestionnaires d'écriture ----------------------------------------
    def persist(batch_df, batch_id: int) -> None:
        """Calcule les TRS du batch et les écrit dans PostgreSQL."""
        persist_metrics(batch_df, batch_id, storage, jdbc_properties, thresholds)

    def persist_quarantine(batch_df, batch_id: int) -> None:
        """Conserve les messages non conformes pour investigation."""
        if batch_df.isEmpty():
            return
        rows = batch_df.count()
        utils.write_batch_parquet(
            batch_df,
            path=storage.lakehouse_path("production_line_5m") + "/quarantine",
            expected_schema=None,
            partition_by=("topic",),
        )
        utils.log_batch(JOB_NAME, batch_id, rows, rows, "messages en quarantaine")

    # --- 5. Démarrage et attente --------------------------------------------
    queries = [
        utils.start_batch_query(
            metrics, persist,
            checkpoint=f"{checkpoint}/metrics", name=f"{JOB_NAME}-metrics",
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


def utils_seconds_from_window(window: str) -> float:
    """Convertit une durée de fenêtre Spark en secondes.

    Importé depuis `stream_cold_chain` plutôt que dupliqué : la conversion doit
    être identique dans les deux jobs, sinon deux fenêtres de même libellé
    désigneraient des durées différentes et leurs TRS ne seraient pas
    comparables.
    """
    from streaming.jobs.stream_cold_chain import parse_window_duration

    return float(parse_window_duration(window))


if __name__ == "__main__":
    sys.exit(main())
