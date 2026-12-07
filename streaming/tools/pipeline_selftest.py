#!/usr/bin/env python
"""Test du pipeline Spark complet sur données statiques — CI, dans l'image.

Ce script exécute la **vraie chaîne de traitement** du projet — parsing,
conversion d'horodatage, séparation de la quarantaine, watermark, fenêtrage
glissant, agrégation, calcul du TRS, règles d'alerte — sur un jeu de données
statique, en mode local, **sans Kafka ni MinIO**.

Pourquoi ce test existe
-----------------------
Les tests de `tests/` ne couvrent que le Python pur : les règles d'alerte et les
formules du TRS. Tout le reste — et c'est la plus grande partie du code de la
Semaine 2 — n'était vérifié qu'en production, ou jamais.

Or c'est précisément le code Spark qui porte les pièges les plus coûteux :

* une expression d'agrégation qui ne compile pas ;
* un `withWatermark` mal placé, qui fait échouer le job à l'écriture du
  checkpoint avec un message qui ne mentionne ni la fenêtre ni le champ ;
* une colonne dont le nom ne correspond pas entre l'agrégation et la sélection ;
* une conversion d'horodatage qui renvoie `null` partout, parce que le format
  Spark ne lit pas le suffixe `Z` du contrat — et qui ne produit **aucune
  erreur**, seulement un pipeline vide.

Ce dernier point est le pire : un `event_time` entièrement `null` produit un
traitement qui « fonctionne », n'écrit rien, et ne dit rien. Aucune supervision
ne le détecterait avant qu'un exploitant remarque que son tableau de bord est
vide depuis des heures.

Ce script construit donc des données **connues**, leur fait appliquer le pipeline
réel, et **vérifie les résultats chiffrés**. Il est la seule barrière entre une
régression Spark et la production.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, functions as F

from streaming import oee as oee_rules
from streaming import sources, utils
from streaming.schemas import (
    COLD_CHAIN_AGGREGATE_SCHEMA,
    COLD_CHAIN_SCHEMA,
    CORRUPT_COLUMN,
    OEE_AGGREGATE_SCHEMA,
    PRODUCTION_LINE_SCHEMA,
    SENSOR_TYPE_COLD_CHAIN,
    SENSOR_TYPE_PRODUCTION_LINE,
    validate_contract,
)
from streaming.jobs.stream_cold_chain import (
    COLD_CHAIN_HUMIDITY_LOW,
    COLD_CHAIN_HUMIDITY_MAX,
    COLD_CHAIN_TEMPERATURE_LIMIT,
    compute_window_aggregates,
    parse_window_duration,
)
from streaming.jobs.stream_oee import compute_window_metrics, metrics_to_row

BASE = datetime(2026, 10, 1, 12, 0, 0, tzinfo=timezone.utc)

#: Intervalle d'échantillonnage du jeu de test.
INTERVAL_SECONDS = 10

anomalies: list[str] = []


def note(condition: bool, libelle: str, detail: str = "") -> bool:
    """Enregistre le résultat d'une assertion et l'affiche."""
    if condition:
        print(f"    [OK]   {libelle}")
    else:
        print(f"    [ECHEC] {libelle}  {detail}")
        anomalies.append(f"{libelle}  {detail}")
    return condition


def message(
    sensor_type: str, sensor_id: str, location: str, payload: dict,
    instant: datetime, status: str = "OK", anomaly: bool = False,
    anomaly_code: str | None = None, schema_version: str = "1.0.0",
) -> dict:
    """Construit un message du contrat v1.0.0.

    :param schema_version: paramétrable pour produire un message de version
        inconnue, que la quarantaine doit rejeter. Le contrat impose d'inclure
        ce champ sur tout message, donc il n'est pas optionnel ici — mais sa
        *valeur* doit pouvoir varier pour éprouver le contrôle de version.
    """
    return {
        "schema_version": schema_version,
        "message_id": f"selftest-{sensor_id}-{int(instant.timestamp())}",
        "timestamp": instant.strftime("%Y-%m-%dT%H:%M:%S.") +
                     f"{instant.microsecond // 1000:03d}Z",
        "sensor_type": sensor_type,
        "sensor_id": sensor_id,
        "location": location,
        "payload": payload,
        "quality": {"status": status, "anomaly": anomaly,
                    "anomaly_code": anomaly_code},
    }


def build_spark() -> SparkSession:
    """Crée une session locale, minimale et déterministe."""
    spark = (
        SparkSession.builder
        .appName("cannery-pipeline-selftest")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ===========================================================================
# 1. Chaîne du froid : parsing, quarantaine, fenêtre, alerte
# ===========================================================================
def test_cold_chain(spark: SparkSession) -> None:
    print("\n[1] Chaine du froid — parsing, quarantaine, fenetrage, alertes")

    # 30 échantillons de 10 s sur une fenêtre de 5 minutes.
    # 10 conformes, 5 hors consigne (température > -18), 3 messages corrompus.
    documents: list[str] = []
    for index in range(30):
        instant = BASE + timedelta(seconds=index * INTERVAL_SECONDS)
        hors_consigne = 10 <= index < 15
        documents.append(json.dumps(message(
            "cold_chain", "CC-SELFTEST-01", "Batiment A - Chambre froide 1",
            {
                "temperature": -12.0 if hors_consigne else -20.0,
                "humidity": 74.0,
            },
            instant,
            status="CRITICAL" if hors_consigne else "OK",
            anomaly=hors_consigne,
            anomaly_code="COLD_CHAIN_DOOR_OPEN" if hors_consigne else None,
        )))

    # Charges utiles volontairement invalides, pour éprouver la quarantaine.
    charges_invalides = [
        "ceci n'est pas du json",
        json.dumps([1, 2, 3]),
        json.dumps({"schema_version": "1.0.0", "message_id": "x"}),  # sans sensor_id
        json.dumps(message(  # schema_version inconnue
            "cold_chain", "CC-SELFTEST-01", "Batiment A",
            {"temperature": -20.0, "humidity": 74.0}, BASE,
            schema_version="9.9.9",
        )),
        json.dumps({  # horodatage illisible
            **message("cold_chain", "CC-SELFTEST-01", "Batiment A",
                      {"temperature": -20.0, "humidity": 74.0}, BASE),
            "timestamp": "pas une date",
        }),
    ]
    documents.extend(charges_invalides)

    brut = spark.createDataFrame(
        [(document,) for document in documents], ["value"]
    ).select(
        F.lit("cannery.cold_chain").alias("topic"),
        F.lit(0).alias("partition"),
        F.monotonically_increasing_id().alias("offset"),
        F.lit(BASE).cast("timestamp").alias("timestamp"),
        F.lit("CC-SELFTEST-01").alias("key"),
        F.col("value"),
    )

    valides, quarantaine = sources.parse_contract(
        brut, COLD_CHAIN_SCHEMA, SENSOR_TYPE_COLD_CHAIN
    )
    valides = valides.cache()
    quarantaine = quarantaine.cache()

    # Le message à horodatage illisible est **conforme au contrat** : il porte
    # les huit champs, et son `timestamp` est une chaîne comme l'exige le §3.
    # Il n'est écarté qu'ensuite, par la conversion temporelle. Cette
    # séparation est délibérée : `parse_contract` contrôle la *forme* du
    # message, la conversion contrôle sa *databilité*. Mélanger les deux
    # obligerait la quarantaine à connaître les formats de date.
    note(valides.count() == 31,
         "31 messages retenus par le controle de forme (30 + horodatage illisible)",
         f"obtenu {valides.count()}")
    note(quarantaine.count() == 4,
         "4 messages non conformes mis en quarantaine",
         f"obtenu {quarantaine.count()}")

    motifs = {
        row["reason"] for row in quarantaine.collect()
    }
    note(sources.REASON_MALFORMED_JSON in motifs,
         "JSON invalide route vers la quarantaine")
    note(sources.REASON_MISSING_ENVELOPE in motifs,
         "enveloppe incomplete routee vers la quarantaine")
    note(sources.REASON_UNKNOWN_SCHEMA in motifs,
         "version de contrat inconnue routee vers la quarantaine")

    # --- Conversion d'horodatage -----------------------------------------
    horodates = sources.with_event_time_column(valides)
    parses = horodates.filter(F.col("_event_time_parsed")).count()
    note(parses == 30,
         "l'horodatage illisible est ecarte, les 30 autres convertis",
         f"obtenu {parses}")

    ecartes = horodates.filter(~F.col("_event_time_parsed")).count()
    note(ecartes == 1,
         "exactement 1 message ecarte pour horodatage illisible",
         f"obtenu {ecartes}")

    converti = horodates.filter(F.col("_event_time_parsed")).select(
        "event_time"
    ).first()["event_time"]
    note(
        converti == BASE.replace(tzinfo=None),
        "l'horodatage converti vaut exactement l'instant de mesure",
        f"obtenu {converti}, attendu {BASE.replace(tzinfo=None)}",
    )

    # --- Règles d'alerte ---------------------------------------------------
    with_alerts = sources.with_alerts(
        horodates.filter(F.col("_event_time_parsed")).drop("_event_time_parsed"),
        SENSOR_TYPE_COLD_CHAIN,
    ).cache()

    total_alertes = with_alerts.agg(
        F.sum("alert_count").alias("total")
    ).first()["total"]
    note(total_alertes == 5,
         "5 alertes declenchees sur les 5 echantillons hors consigne",
         f"obtenu {total_alertes}")

    critiques = with_alerts.agg(
        F.sum("critical_alert_count").alias("total")
    ).first()["total"]
    note(critiques == 5,
         "les 5 alertes sont de gravite CRITICAL",
         f"obtenu {critiques}")

    # Les 5 autres messages du lot ne doivent produire aucune alerte : c'est le
    # contrôle du risque de faux positif.
    conformes = with_alerts.filter(F.col("alert_count") > 0).count()
    note(conformes == 5,
         "seuls les echantillons hors consigne alertent",
         f"obtenu {conformes}")

    # --- Agrégation par fenêtre -------------------------------------------
    # Fenêtre de 5 minutes, pas de 1 minute : les 30 échantillons tiennent dans
    # une seule fenêtre, ce qui rend le résultat vérifiable à la main.
    agregats = compute_window_aggregates(
        with_alerts.withWatermark("event_time", "10 minutes"),
        window="5 minutes",
        slide="5 minutes",
        interval_seconds=parse_window_duration("5 minutes"),
    ).cache()

    note(agregats.count() == 1, "une fenetre de 5 minutes produit un agregat",
         f"obtenu {agregats.count()}")

    ligne = agregats.first()
    note(ligne["sample_count"] == 30,
         "la fenetre contient les 30 echantillons",
         f"obtenu {ligne['sample_count']}")
    note(abs(ligne["temperature_max"] - (-12.0)) < 1e-9,
         "temperature_max = -12,0 (le pic d'excursion)",
         f"obtenu {ligne['temperature_max']}")
    note(abs(ligne["temperature_min"] - (-20.0)) < 1e-9,
         "temperature_min = -20,0 (la consigne)",
         f"obtenu {ligne['temperature_min']}")
    note(ligne["alert_count"] == 5,
         "alert_count = 5", f"obtenu {ligne['alert_count']}")
    note(ligne["critical_count"] == 5,
         "critical_count = 5", f"obtenu {ligne['critical_count']}")

    # Empreinte d'excursion : 5 échantillons sur 30 dans une fenêtre de 300 s,
    # soit 5 × (300 / 30) = 50 secondes.
    note(abs(ligne["excursion_seconds"] - 50.0) < 1.0,
         "excursion_seconds ~ 50 s (5/30 de la fenetre de 5 min)",
         f"obtenu {ligne['excursion_seconds']}")

    # Le schéma d'écriture doit être respecté : c'est lui qui garantit que le
    # premier fichier Parquet et le centième ont le même schéma.
    #
    # La comparaison porte sur les **noms et les types**, pas sur la nullabilité.
    # Un `cast` propage la nullabilité de sa source : l'agrégat calculé déclare
    # `sensor_id` nullable alors que le schéma d'écriture le déclare obligatoire.
    # C'est normal et sans conséquence — la nullabilité d'un schéma Parquet est
    # une métadonnée, pas une contrainte, et `write_batch_parquet` garantit par
    # ailleurs l'absence effective de `NULL` sur ces colonnes. Comparer les deux
    # `write_batch_parquet` garantit par ailleurs l'absence effective de `NULL`
    # sur ces colonnes. Comparer les deux ferait échouer ce contrôle pour une
    # différence purement documentaire.
    try:
        projete = agregats.select(
            *[F.col(field.name).cast(field.dataType).alias(field.name)
              for field in COLD_CHAIN_AGGREGATE_SCHEMA.fields]
        )
        projetes = [(f.name, f.dataType.simpleString())
                    for f in projete.schema.fields]
        attendus = [(f.name, f.dataType.simpleString())
                    for f in COLD_CHAIN_AGGREGATE_SCHEMA.fields]
        if projetes == attendus:
            note(True, "l'agregat se projette exactement sur "
                       "COLD_CHAIN_AGGREGATE_SCHEMA (noms et types)")
        else:
            note(False, "projection sur COLD_CHAIN_AGGREGATE_SCHEMA",
                 f"obtenu {projetes}, attendu {attendus}")

        # Aucun `NULL` sur les colonnes obligatoires : c'est ce que le filtre de
        # `write_batch_parquet` doit pouvoir considerer sans ecarter de lignes.
        obligatoires = [f.name for f in COLD_CHAIN_AGGREGATE_SCHEMA.fields
                        if not f.nullable]
        # `F.or_` n'existe pas dans PySpark : la réduction se fait avec
        # l'operateur `|` sur les `Column`, accumulé par `reduce`.
        from functools import reduce

        condition_null = reduce(
            lambda gauche, droite: gauche | droite,
            [F.col(name).isNull() for name in obligatoires],
        )
        avec_null = agregats.filter(condition_null).count()
        note(avec_null == 0,
             "aucun NULL sur les colonnes obligatoires de l'agregat",
             f"obtenu {avec_null} ligne(s) fautive(s)")
    except Exception as exc:
        note(False, "projection sur COLD_CHAIN_AGGREGATE_SCHEMA", str(exc))

    for frame in (valides, quarantaine, with_alerts, agregats):
        frame.unpersist()


# ===========================================================================
# 2. Ligne de production : compteurs cumulés -> TRS
# ===========================================================================
def test_oee(spark: SparkSession) -> None:
    print("\n[2] Ligne de production — compteurs cumules et TRS")

    # 30 échantillons de 10 s. La ligne est RUNNING sur les 20 premiers, puis
    # IDLE. Le compteur `units_processed` progresse de 10 boîtes par échantillon
    # tant que la ligne tourne, et **ne bouge pas** pendant l'arrêt — c'est
    # l'invariant du dictionnaire v1.0.0 §4.3.
    documents: list[str] = []
    unites = 10000
    for index in range(30):
        instant = BASE + timedelta(seconds=index * INTERVAL_SECONDS)
        en_marche = index < 20
        if en_marche:
            unites += 10
        documents.append(json.dumps(message(
            "production_line", "PL-SELFTEST-01", "Batiment C - Ligne 1",
            {
                "units_processed": unites,
                "defective_units": 100 + unites // 100,
                "machine_status": "RUNNING" if en_marche else "IDLE",
            },
            instant,
            status="OK" if en_marche else "WARNING",
        )))

    brut = spark.createDataFrame(
        [(document,) for document in documents], ["value"]
    ).select(
        F.lit("cannery.production_line").alias("topic"),
        F.lit(0).alias("partition"),
        F.monotonically_increasing_id().alias("offset"),
        F.lit(BASE).cast("timestamp").alias("timestamp"),
        F.lit("PL-SELFTEST-01").alias("key"),
        F.col("value"),
    )

    valides, quarantaine = sources.parse_contract(
        brut, PRODUCTION_LINE_SCHEMA, SENSOR_TYPE_PRODUCTION_LINE
    )
    note(quarantaine.count() == 0,
         "aucun message en quarantaine sur un lot valide",
         f"obtenu {quarantaine.count()}")

    horodates = sources.with_event_time_column(valides)
    exploitables = horodates.filter(F.col("_event_time_parsed")).drop(
        "_event_time_parsed"
    ).cache()

    metriques = compute_window_metrics(
        exploitables.withWatermark("event_time", "10 minutes"),
        window="5 minutes",
        slide="5 minutes",
    ).cache()

    note(metriques.count() == 1, "une fenetre de TRS produite",
         f"obtenu {metriques.count()}")

    agregat = metriques.first()
    note(agregat["sample_count"] == 30,
         "30 echantillons dans la fenetre",
         f"obtenu {agregat['sample_count']}")
    note(agregat["running_samples"] == 20,
         "20 echantillons en marche (les 20 premiers)",
         f"obtenu {agregat['running_samples']}")

    # Application des formules pures au poste `foreachBatch` du job.
    seuils = oee_rules.OeeThresholds(
        ideal_units_per_hour=3600.0, production_window_seconds=300.0
    )
    ligne = metrics_to_row(agregat.asDict(), seuils)

    # Production de la fenêtre. Le compteur passe de 10010 (premier échantillon)
    # à 10200 (dernier échantillon en marche) : l'écart vaut **190**, et non 200.
    #
    # Ce n'est pas une erreur de calcul mais une propriété du calcul d'un
    # incrément par fenêtre sans état : l'écart ne mesure que ce qui s'est
    # produit *entre* le premier et le dernier échantillon observés, et il manque
    # donc toujours l'incrément ayant précédé le premier. Sur 20 échantillons de
    # 10 s, cela vaut un intervalle, soit 10 s sur les 200 s de marche.
    # Le biais est systématique et borné par **un intervalle d'échantillonnage
    # par fenêtre** ; il est décrit en détail dans la docstring de
    # `stream_oee.compute_window_metrics`, et c'est pourquoi le test vérifie la
    # valeur exacte attendue plutôt qu'une valeur approchée.
    note(ligne["units_produced"] == 190,
         "production de la fenetre = 190 boites (ecart entre premier et dernier)",
         f"obtenu {ligne['units_produced']}")

    # Défauts : le compteur suit la meme progression que la production
    # (`defective = 100 + unites/100`), donc 2 boites par fenetre.
    note(ligne["defective_units"] == 2,
         "rebuts de la fenetre = 2 boites",
         f"obtenu {ligne['defective_units']}")

    # Disponibilite : 20 echantillons en marche sur 30 → 2/3 du temps.
    disponibilite = ligne["availability"]
    note(disponibilite is not None and abs(disponibilite - 20 / 30) < 0.01,
         "disponibilite ~ 0,667 (20/30)",
         f"obtenu {disponibilite}")

    # Performance : 190 boîtes sur 200 s de marche, pour une cadence idéale de
    # 1 boîte/s → 200 attendues → 190/200 = 0,95.
    #
    # Le déficit de 5 % est **exactement** le biais d'un intervalle décrit plus
    # haut : 10 boîtes manquantes sur 200 attendues. Ce n'est pas de la sous-
    # performance de la ligne, et le test le vérifie par sa valeur exacte — s'il
    # attendait « autour de 1,0 », il passerait aussi bien sur une vraie
    # sous-performance de 5 %.
    performance = ligne["performance"]
    note(performance is not None and abs(performance - 0.95) < 1e-9,
         "performance = 0,95 (190 boites / 200 attendues, biais d'un intervale)",
         f"obtenu {performance}")

    # Qualite : (200 - 2) / 200 = 0,99.
    qualite = ligne["quality"]
    note(qualite is not None and abs(qualite - 0.99) < 0.001,
         "qualite = 0,99 ((200-2)/200)",
         f"obtenu {qualite}")

    note(0.0 <= ligne["oee"] <= 1.0,
         "le TRS reste dans [0, 1]",
         f"obtenu {ligne['oee']}")

    # Le TRS doit etre le produit exact des trois facteurs.
    if None not in (disponibilite, performance, qualite):
        attendu = disponibilite * performance * qualite
        note(abs(ligne["oee"] - attendu) < 1e-9,
             "le TRS est bien le produit D x P x Q",
             f"obtenu {ligne['oee']}, attendu {attendu}")
    else:
        note(False, "les trois facteurs sont mesurables sur cette fenetre",
             f"D={disponibilite} P={performance} Q={qualite}")

    note(ligne["session_broken"] is False,
         "aucune rupture de compteur detectee",
         f"obtenu {ligne['session_broken']}")

    # --- Cas limite : compteur qui recule ----------------------------------
    rupture = oee_rules.counter_deltas(50_000, 10_100, 500, 102)
    note(rupture == (0, 0, True),
         "un compteur qui recule est detecte et ramene a zero",
         f"obtenu {rupture}")

    exploitables.unpersist()
    metriques.unpersist()


# ===========================================================================
# 3. Cas limites de la conversion temporelle
# ===========================================================================
def test_timestamp_formats(spark: SparkSession) -> None:
    print("\n[3] Formats d'horodatage — replis du contrat")

    variantes = [
        ("forme canonique .........Z", "2026-10-01T12:00:00.000Z"),
        ("offset explicite .......+00:00", "2026-10-01T12:00:00.000+00:00"),
        ("sans millisecondes .......Z", "2026-10-01T12:00:00Z"),
        ("forme Spark, sans fuseau", "2026-10-01 12:00:00"),
    ]
    brut = spark.createDataFrame(
        [(libelle, valeur) for libelle, valeur in variantes],
        ["libelle", "timestamp"],
    )
    converti = utils.with_event_time(brut).select("libelle", "event_time").collect()

    attendus = datetime(2026, 10, 1, 12, 0, 0)
    for ligne in converti:
        note(ligne["event_time"] == attendus,
             f"conversion : {ligne['libelle']}",
             f"obtenu {ligne['event_time']}, attendu {attendus}")

    illisible = spark.createDataFrame(
        [("texte libre", "pas une date"), ("vide", None)],
        ["libelle", "timestamp"],
    )
    resultat = utils.with_event_time(illisible).select(
        "libelle", F.col("event_time").isNull().alias("nulle")
    ).collect()
    note(all(ligne["nulle"] for ligne in resultat),
         "un horodatage illisible produit null, sans exception",
         f"obtenu {[(l['libelle'], l['nulle']) for l in resultat]}")


# ===========================================================================
# Programme principal
# ===========================================================================
def main() -> int:
    print("=" * 74)
    print("TEST DU PIPELINE SPARK SUR DONNEES STATIQUES")
    print("=" * 74)

    validate_contract()
    spark = build_spark()
    print(f"\nSpark {spark.version} | mode {spark.sparkContext.master}")

    try:
        test_cold_chain(spark)
        test_oee(spark)
        test_timestamp_formats(spark)
    except Exception as exc:
        print(f"\nEXCEPTION non rattrapee : {exc}")
        import traceback

        traceback.print_exc()
        anomalies.append(f"exception non rattrapee : {exc}")
    finally:
        spark.stop()

    print("\n" + "=" * 74)
    if anomalies:
        print(f"ECHEC : {len(anomalies)} anomalie(s)")
        print("=" * 74)
        for anomalie in anomalies:
            print(f"  - {anomalie}")
        return 1

    print("SUCCES : le pipeline Spark produit les resultats attendus.")
    print("=" * 74)
    return 0


if __name__ == "__main__":
    sys.exit(main())
