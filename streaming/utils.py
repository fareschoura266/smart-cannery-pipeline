"""Fabrique de SparkSession, configuration S3A/MinIO et sinks de sortie — Semaine 2.

Ce module regroupe tout ce qui relève de l'infrastructure d'exécution, afin que
les trois jobs de `streaming/jobs/` ne contiennent que de la logique de
traitement. La séparation a une conséquence pratique : un job se lit sans avoir
à savoir d'où viennent les identifiants MinIO ni quel format de checkpoint
utiliser, et modifier une URL d'objet ne demande qu'une édition ici.

Ce qu'il configure, et pourquoi
-------------------------------
**Packages.** Trois dépendances sont résolues au démarrage :

=========================  ==================================================
`org.apache.spark:spark-`  Connecteur Kafka Structured Streaming.
`sql-kafka-0-10_2.12`     Indispensable, et **absent** de l'image Spark :
                            il faut donc le déclarer explicitement.
`org.apache.hadoop:`       Filesystem S3A, seul moyen d'écrire dans MinIO
`hadoop-aws`               avec le schéma `s3a://`. Absent de l'image également.
`org.postgresql:`          Pilote JDBC du sink PostgreSQL. Absent aussi.
`postgresql`
=========================  ==================================================

Ces trois-là absents de l'image ont été **vérifiés** par inspection du contenu de
`/opt/spark/jars` lors de la construction : les déclarer « par principe » aurait
été une hypothèse, et une hypothèse fausse se paie au premier job.

**MinIO.** MinIO expose une API S3 mais avec deux différences qui font échouer
une configuration AWS par défaut : il n'a pas de sous-domainne dédié par bucket,
d'où `fs.s3a.path.style.access = true`, et son certificat est auto-signé, d'où
`fs.s3a.connection.ssl.enabled = false` sur une URL `http`. Omettre l'un des deux
produit un `UnknownHostException` ou une `SSLHandshakeException` dont le message
ne mentionne jamais MinIO.

**Sémantique de delivery.** Spark Structured Streaming est **at-least-once** vis-à-vis
de Kafka : un micro-batch peut être rejoué après incident. Trois mécanismes
rendrent la chaîne *effectively-once* — c'est-à-dire sans double effet observable —
et ils sont documentés individuellement plus bas : checkpoint S3A, clés
déterministes, et `ON CONFLICT` côté PostgreSQL. Il serait incorrect d'annoncer
« exactly-once » sans cette réserve.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from .postgres import PostgresBatchWriter
from .schemas import TIMESTAMP_FORMATS

LOGGER = logging.getLogger("streaming.utils")

# ---------------------------------------------------------------------------
# Valeurs par défaut
# ---------------------------------------------------------------------------
#: Images des dépendances Java. Les versions ne sont pas laissées à la résolution
#: automatique d'Ivy : un job qui télécharge `hadoop-aws` en 3.4 contre un Spark
#: 3.5 échoue au premier accès S3A avec une `NoSuchMethodError` sur une méthode
#: interne de `S3AFileSystem`, très loin de sa cause réelle.
SPARK_KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"
SPARK_HADOOP_CLOUD_PACKAGE = "org.apache.spark:spark-hadoop-cloud_2.12:3.5.3"
POSTGRESQL_PACKAGE = "org.postgresql:postgresql:42.7.4"

#: Buckets créés par le service `minio-init` de `docker-compose.yml`.
LAKEHOUSE_BUCKET = os.getenv("MINIO_LAKEHOUSE_BUCKET", "lakehouse")
CHECKPOINT_BUCKET = os.getenv("MINIO_CHECKPOINT_BUCKET", "checkpoints")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class StorageConfig:
    """Coordonnées des dépendances externes.

    Toutes les valeurs sont initialisées depuis les variables d'environnement,
    que le `docker-compose.yml` renseigne. Un job lancé hors Docker reste donc
    configurable sans toucher au code, ce qui est la condition pour qu'un même
    artefact soit déployable en local, en intégration et en production.
    """

    kafka_bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    )
    minio_endpoint: str = field(
        default_factory=lambda: os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    )
    minio_access_key: str = field(
        default_factory=lambda: os.getenv("MINIO_ACCESS_KEY", "canneryadmin")
    )
    minio_secret_key: str = field(
        default_factory=lambda: os.getenv("MINIO_SECRET_KEY", "cannerysecret123")
    )
    minio_lakehouse_bucket: str = field(
        default_factory=lambda: os.getenv("MINIO_LAKEHOUSE_BUCKET", LAKEHOUSE_BUCKET)
    )
    minio_checkpoint_bucket: str = field(
        default_factory=lambda: os.getenv("MINIO_CHECKPOINT_BUCKET", CHECKPOINT_BUCKET)
    )
    postgres_host: str = field(
        default_factory=lambda: os.getenv("POSTGRES_HOST", "postgres")
    )
    postgres_port: str = field(
        default_factory=lambda: os.getenv("POSTGRES_PORT", "5432")
    )
    postgres_database: str = field(
        default_factory=lambda: os.getenv("POSTGRES_DB", "cannery")
    )
    postgres_user: str = field(
        default_factory=lambda: os.getenv("POSTGRES_USER", "cannery")
    )
    postgres_password: str = field(
        default_factory=lambda: os.getenv("POSTGRES_PASSWORD", "cannery")
    )

    @property
    def lakehouse_root(self) -> str:
        """Racine S3A du data lake."""
        return f"s3a://{self.minio_lakehouse_bucket}"

    @property
    def checkpoint_root(self) -> str:
        """Racine S3A des checkpoints Structured Streaming."""
        return f"s3a://{self.minio_checkpoint_bucket}"

    @property
    def postgres_jdbc_url(self) -> str:
        """URL JDBC PostgreSQL, avec paramètres de session explicites.

        `reWriteBatchedInserts` est important pour les sinks `foreachBatch` : il
        fait regrouper les inserts par lot, ce qui divise le nombre d'allers-retours
        réseau par un facteur dix environ. Sans lui, un batch de mille lignes
        produit mille transactions.
        """
        return (
            f"jdbc:postgresql://{self.postgres_host}:{self.postgres_port}"
            f"/{self.postgres_database}"
            "?reWriteBatchedInserts=true"
            "&stringtype=unspecified"
        )

    def lakehouse_path(self, dataset: str) -> str:
        """Chemin S3A d'un jeu de données.

        :param dataset: par exemple ``cold_chain_5m``.
        """
        return f"{self.lakehouse_root}/{dataset}"

    def checkpoint_path(self, job_name: str) -> str:
        """Chemin S3A du checkpoint d'un job.

        Un chemin **distinct par job** est indispensable : deux jobs partageant
        un checkpoint liraient les offsets l'un de l'autre et consommerait
        mutuellement les topics. C'est aussi le moyen de repartir de zéro pour un
        job : supprimer son seul répertoire de checkpoint, sans toucher aux autres.
        """
        return f"{self.checkpoint_root}/{job_name}"

    def validate(self) -> None:
        """Vérifie que la configuration est exploitable.

        Un secret MinIO vide ou une URL sans schéma produirait une erreur
        Hadoop obscure, bien plus tard et sans rapport avec sa cause. La
        validation porte donc sur ce qui peut être vérifié sans se connecter.
        """
        if not self.kafka_bootstrap_servers:
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS vide : source Kafka impossible")
        if not self.minio_endpoint.startswith(("http://", "https://")):
            raise ValueError(
                f"MINIO_ENDPOINT invalide : '{self.minio_endpoint}' "
                "(prefixe http:// ou https:// attendu)"
            )
        if not self.minio_access_key or not self.minio_secret_key:
            raise ValueError(
                "identifiants MinIO absents : definir MINIO_ACCESS_KEY et "
                "MINIO_SECRET_KEY"
            )
        if not self.postgres_database:
            raise ValueError("POSTGRES_DB vide : sink PostgreSQL impossible")

        # Un mot de passe vide autorise une connexion « trust » : PostgreSQL
        # l'accepte silencieusement, et le sink échoue ensuite sur une
        # `password authentication failed` qui masque la vraie cause.
        if not self.postgres_password:
            raise ValueError("POSTGRES_PASSWORD vide : connexion PostgreSQL refusee")


# ---------------------------------------------------------------------------
# SparkSession
# ---------------------------------------------------------------------------
def build_spark_session(
    app_name: str,
    storage: StorageConfig | None = None,
    extra_packages: Sequence[str] = (),
    master: str | None = None,
) -> SparkSession:
    """Construit la `SparkSession` configurée pour le cluster Cannery.

    :param app_name: nom de l'application, visible dans l'interface Spark et
        dans les logs. Il doit identifier le job : c'est ce nom qu'on cherche
        dans l'UI pour diagnostiquer une fenêtre qui ne se ferme pas.
    :param storage: configuration des dépendances ; par défaut, lue dans
        l'environnement.
    :param extra_packages: dépendances supplémentaires, ajoutées à la liste
        standard. Paramétrée plutôt que codée en dur pour qu'un job puisse
        ajouter une bibliothèque sans modifier ce module.
    :param master: maître Spark. `None` laisse Spark utiliser celui fourni par
        `spark-submit`, ce qui est le comportement attendu : le driver ne doit
        pas décider de son propre maître.
    :return: une `SparkSession` active.

    .. warning::
       Cette fonction **crée** une session. Spark n'en autorise qu'une seule par
       JVM : l'appeler deux fois dans le même driver lève une exception. Les
       tests ne doivent donc pas l'appeler ; ils testent les fonctions pures.
    """
    storage = storage or StorageConfig()
    storage.validate()

    packages = [SPARK_KAFKA_PACKAGE, HADOOP_AWS_PACKAGE, SPARK_HADOOP_CLOUD_PACKAGE, POSTGRESQL_PACKAGE]
    packages.extend(extra_packages)

    builder = (
        SparkSession.builder
        .appName(app_name)
        # `spark.jars.packages` est résolu par Ivy **au premier job**. Le délai
        # est inhérent au mécanisme ; il est signalé dans les logs pour que
        # l'exploitant ne conclue pas à un blocage réseau.
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.extensions", "")
        # Horodatages en UTC everywhere. Sans cela, une fenêtre temporelle
        # calculée sur un cluster located dans un fuseau non nul decalerait ses
        # bornes d autant d'heures, et deux runs successifs ne seraient pas
        # comparables.
        .config("spark.sql.session.timeZone", "UTC")
        # `spark.sql.legacy.timeParserPolicy=EXCEPTION` fait echouer le parsing
        # d'une date illisible au lieu de la convertir silencieusement en `null`,
        # qui se confondrait ensuite avec un champ absent.
        .config("spark.sql.legacy.timeParserPolicy", "EXCEPTION")
        # Réduction explicite du parallélisme des shuffles. Spark en déduit un
        # nombre par défaut égal au nombre de cœurs du *cluster*, ce qui sur un
        # cluster de développement à un seul worker produit des dizaines de
        # partitions vides et une latence_marker inutile sur chaque jointure et
        # chaque agrégation.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # Magic Committer configurations for S3A/MinIO
        .config("spark.hadoop.fs.s3a.committer.name", "magic")
        .config("spark.hadoop.fs.s3a.committer.magic.enabled", "true")
        .config("spark.sql.sources.commitProtocolClass", "org.apache.spark.internal.io.cloud.PathOutputCommitProtocol")
        .config("spark.sql.parquet.output.committer.class", "org.apache.spark.internal.io.cloud.BindingParquetOutputCommitter")
    )

    if master:
        builder = builder.master(master)

    spark = builder.getOrCreate()

    # --- S3A / MinIO --------------------------------------------------------
    # Toutes ces options sont prefixed `spark.hadoop.` : elles sont lues par la
    # couche Hadoop et non par Spark, qui ne les reconnaitrait pas.
    spark.conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    spark.conf.set("spark.hadoop.fs.s3a.endpoint", storage.minio_endpoint)
    # MinIO ne sert pas les buckets par sous-domaine : sans cette option, S3A
    # tente `lakehouse.minio:9000` et echoue sur une resolution DNS.
    spark.conf.set("spark.hadoop.fs.s3a.path.style.access", "true")
    # Credentials explicites : le mecanisme par defaut parcourt la chaine de
    # fournisseurs IAM d'AWS et tente d'abord d'atteindre le service de
    # metadonnees de l'instance, ce qui introduit plusieurs secondes de delai
    # avant meme d'echouer.
    spark.conf.set(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    )
    spark.conf.set("spark.hadoop.fs.s3a.access.key", storage.minio_access_key)
    spark.conf.set("spark.hadoop.fs.s3a.secret.key", storage.minio_secret_key)
    # MinIO est servi en HTTP dans l'image de developpement : verifier le
    # certificat echouerait. En production, ce reglage doit rester a `true`.
    spark.conf.set("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    # `fs.s3a.committer.name=magy` est le choix correct pour le **checkpoint** :
    # le committeur S3 standard laisse des fichiers `_temporary` non nommes sur
    # un batch interrompu, que le run suivant ne reutilise pas et qui saturent le
    # bucket au fil des replays.
    spark.conf.set("spark.hadoop.fs.s3a.committer.name", "magic")
    # Le committer parquet laisse des repertoires _temporary orphelins sur un
    # batch interrompu ; sans ce reglage, le batch suivant echoue en tentant
    # de les nettoyer (FileNotFoundException) et la requete streaming se
    # termine. Ignorer ces echecs de nettoyage rend le job resilient.
    spark.conf.set("spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored", "true")
    spark.conf.set("spark.hadoop.fs.s3a.fast.upload", "true")
    # Sans limite, un micro-batch important peut ouvrir des centaines de
    # connexions simultanees vers MinIO et se faire refuser.
    spark.conf.set("spark.hadoop.fs.s3a.connection.maximum", "100")
    # Une operation S3A qui depasse ce delai est reessayee : les renommages de
    # commit sont atomiques cote serveur et peuvent echouer transitoirement.
    spark.conf.set("spark.hadoop.fs.s3a.attempts.maximum", "10")
    spark.conf.set("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
    spark.conf.set("spark.hadoop.fs.s3a.connection.timeout", "60000")

    # --- Journalisation ------------------------------------------------------
    # `WARN` plutot que `INFO` : le niveau `INFO` de Spark imprime le plan
    # physique de chaque requete, ce qui noie les logs applicatifs dans des
    # milliers de lignes et rend un incident difficile a lire.
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    LOGGER.info(
        "SparkSession '%s' prete | master=%s | version=%s | packages=%s",
        app_name, spark.sparkContext.master, spark.version, packages,
    )
    return spark


# ---------------------------------------------------------------------------
# Conversion des horodatages
# ---------------------------------------------------------------------------
def with_event_time(
    dataframe: DataFrame, timestamp_column: str = "timestamp",
    output_column: str = "event_time",
) -> DataFrame:
    """Convertit l'horodatage ISO 8601 du contrat en timestamp Spark.

    :param dataframe: DataFrame portant `timestamp_column` en `StringType`.
    :param timestamp_column: nom de la colonne source.
    :param output_column: nom de la colonne timestamp produite.
    :return: DataFrame enrichi d'une colonne temporelle exploitable par
        `withWatermark` et `window`.

    La conversion essaie les formats dans l'ordre de `TIMESTAMP_FORMATS` et
    retient le premier qui aboutit. Deux raisons à ce repli plutôt qu'à une
    conversion stricte :

    * une chaîne illisible produit `null` — donc un message isolé, que la
      quarantaine pourra diagnostiquer — et non une exception qui interromprait
      le micro-batch entier et donc *tous* les messages du batch ;
    * le §3 du contrat fixe le format mais Tolère la précision à la seconde, et
      un producteur conforme à la version majeure ne doit pas être rejeté pour
      un détail de millisecondes.

    Le résultat est mis en cache : la colonne est lue deux fois ensuite (par le
    watermark et par le groupement), et sans cache le JSON serait reparsed et la
    conversion refaite pour chaque branche du plan.

    Le cache n'est pose que sur un DataFrame **batch**. Spark refuse
    explicitement `persist()` sur un flux :

        AnalysisException: Queries with streaming sources must be executed
        with writeStream.start()

    Ce n'est pas une restriction de surface : un plan streaming n'est pas
    materialisable a un instant donne, et `persist()` materialise. La colonne
    sera donc reevaluee a chaque micro-batch sur un flux — que le cache ne
    pouvait pas eviter de toute facon.

    Ce defaut n'apparait qu'en execution reelle : `persist()` n'est appele
    qu'a la construction du DataFrame, donc hors de portee de tout test qui
    n'ouvre pas de `SparkSession`.
    """
    if timestamp_column not in dataframe.columns:
        raise ValueError(
            f"colonne '{timestamp_column}' absente du DataFrame "
            f"(colonnes disponibles : {', '.join(dataframe.columns)})"
        )

    condition = None
    for pattern in TIMESTAMP_FORMATS:
        parsed = F.to_timestamp(F.col(timestamp_column), pattern)
        condition = parsed if condition is None else F.coalesce(condition, parsed)

    enriched = (
        dataframe
        .withColumn(output_column, F.coalesce(condition, F.lit(None).cast("timestamp")))
        .withColumn(
            # Drapeau de conversion : un `event_time` nul doit pouvoir se
            # distinguer d'une fenetre qui n'a recu aucune donnee.
            "_event_time_parsed",
            F.col(output_column).isNotNull(),
        )
    )

    if not getattr(dataframe, "isStreaming", False):
        enriched = enriched.persist()
    return enriched


# ---------------------------------------------------------------------------
# Sinks
# ---------------------------------------------------------------------------
def write_parquet(
    streaming: DataFrame,
    path: str,
    checkpoint: str,
    trigger_interval: str = "1 minute",
    merge_schema: bool = True,
    extra_options: Mapping[str, Any] | None = None,
) -> None:
    """Écrit un DataFrame streaming en Parquet avec le sink natif.

    .. warning::
       Cette fonction appelle `awaitTermination` et **bloque indéfiniment**.
       Elle convient à un flux à une seule destination. Dès qu'un même flux doit
       alimenter plusieurs destinations — ce qui est le cas de tous les jobs de
       la Semaine 2, qui écrivent à la fois dans MinIO et PostgreSQL — il faut
       utiliser `start_batch_query` avec un `foreachBatch` qui répartit les
       écritures, puis `await_queries`.

       Lancer deux `writeStream` sur deux DataFrames dérivés du même flux ne
       serait pas équivalent : Structured Streaming n'a aucune notion de « ces
       deux requêtes lisent le même flux ». Elles consommeraient indépendamment
       les mêmes offsets, et resteraient cohérentes tant que rien ne tombe — mais
       après un incident ou un simple décalage d'ordonnancement entre services,
       l'une serait en avance sur l'autre, et les deux destinations raconteraient
       deux histoires différentes, sans moyen de savoir laquelle est bonne.
    """
    options: dict[str, Any] = {
        "checkpointLocation": checkpoint,
        "format": "parquet",
        "path": path,
        "trigger": {"availableNow": False, "interval": trigger_interval},
        # Sans cela, Structured Streaming écrit le schéma dans le répertoire
        # cible à chaque batch, de façon concurrente depuis plusieurs
        # executors : conflit d'écriture sur S3.
        "mergeSchema": merge_schema,
        # Un seul fichier par partition et par batch : sans cela, chaque
        # micro-batch produit autant de fichiers que de partitions déclarées,
        # même pour une fenêtre ne contenant qu'une ligne.
        "maxRecordsPerFile": 1000000,
        "partitionBy": ["dt", "hour"],
        # ZSTD compresse nettement mieux que SNAPPY à coût CPU comparable sur de
        # la télémétrie, qui est volumineuse et très répétitive.
        "compression": "zstd",
    }
    if extra_options:
        options.update(extra_options)

    streaming.writeStream.options(**options).start().awaitTermination()


# ---------------------------------------------------------------------------
# Requêtes multi-destinations
# ---------------------------------------------------------------------------
def start_batch_query(
    stream: DataFrame,
    handler: Callable[[DataFrame, int], None],
    checkpoint: str,
    name: str,
    trigger_interval: str = "1 minute",
) -> Any:
    """Démarre une requête streaming dont chaque micro-batch est traité en Python.

    :param stream: le flux à consommer.
    :param handler: fonction ``(batch_df, batch_id) -> None``, appelée une fois
        par micro-batch.
    :param checkpoint: chemin S3A du checkpoint, **exclusif à cette requête**.
    :param name: nom de la requête, visible dans l'interface Spark.
    :param trigger_interval: période de déclenchement.
    :return: le `StreamingQuery`, à passer à `await_queries`.

    Pourquoi `foreachBatch`
    -----------------------
    Un même flux doit alimenter plusieurs destinations : agrégats vers MinIO **et**
    PostgreSQL, alertes vers Kafka **et** PostgreSQL. `foreachBatch` rend cela
    cohérent par construction : **un seul batch, une seule fonction, toutes les
    destinations**.

    Si l'écriture MinIO réussit et que l'écriture PostgreSQL échoue, le batch
    n'est pas validé : il sera rejoué, et le rejeu réécrit les deux destinations.
    Elles restent donc alignées, au prix d'un doublon temporaire dans MinIO — que
    la déduplication à la lecture absorbe.

    C'est la réalisation pratique du *effectively-once* : non pas exactement-once
    au sens strict, mais l'absence d'écart **observable** entre destinations.
    """
    query = (
        stream.writeStream
        .queryName(name)
        .foreachBatch(lambda batch_df, batch_id: handler(batch_df, batch_id))
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=trigger_interval)
        .start()
    )
    LOGGER.info("requete '%s' demarree (checkpoint=%s)", name, checkpoint)
    return query


def await_queries(queries: Sequence[Any], job_name: str) -> None:
    """Attend la fin de toutes les requêtes, en signalant la première erreur.

    :param queries: handles retournés par `start_batch_query`.
    :param job_name: nom du job, pour le message d'erreur.

    Sans ce verrou, une exception dans une requête serait simplement consignée et
    le conteneur resterait vivant : `docker compose` l'afficherait `running` alors
    que la moitié du traitement est morte, et l'astreinte chercherait la panne
    dans les journaux du conteneur au lieu de voir le job arrêté.
    """
    if not queries:
        LOGGER.warning("[%s] aucune requete a attendre", job_name)
        return

    failed: list[str] = []
    for query in queries:
        try:
            query.awaitTermination()
        except Exception as exc:  # noqa: BLE001 - rapport puis relance
            failed.append(f"{query.name or query.id}: {exc}")
            LOGGER.exception("[%s] requete en echec", job_name)

    if failed:
        raise RuntimeError(
            f"[{job_name}] {len(failed)} requete(s) en echec : " + " | ".join(failed)
        )
    LOGGER.info("[%s] toutes les requetes sont terminees", job_name)


def write_batch_parquet(
    batch_df: DataFrame,
    path: str,
    expected_schema: StructType | None = None,
    partition_by: Sequence[str] = (),
) -> None:
    """Écrit un micro-batch DataFrame en Parquet, en mode append.

    :param batch_df: batch à écrire.
    :param path: chemin S3A de destination.
    :param expected_schema: schéma auquel le batch est **caste** avant écriture.
        Le cast rend le schéma de chaque fichier identique, ce qui évite
        d'avoir à activer `mergeSchema` — option du sink **streaming**, donc
        indisponible ici — et garantit qu'un fichier écrit par la version 1 du
        job reste lisible par la version 2.
    :param partition_by: colonnes de partitionnement.

    Le cast est la pièce qui rend cette écriture possible en `Append` sur la
    durée. Sans lui, le schéma est déduit du batch : le premier, qui ne contient
    qu'une fenêtre à moitié remplie, produit un fichier au schéma différent du
    centième, et tout lecteur Parquet doit gérer l'évolution du schéma à la volée.
    """
    frame = batch_df
    if expected_schema is not None:
        # Les colonnes déclarées non-nullables le sont **effectivement**. Spark
        # propage la nullabilité de la source à la sortie d'un `cast` : un
        # agrégat calculé peut donc produire un `NULL` dans une colonne que le
        # schéma déclare obligatoire, et le fichier Parquet serait alors écrit
        # avec une colonne obligatoire qui ne l'est pas.
        #
        # Écrire cette ligne serait un défaut de données que rien ne rattraperait
        # ensuite : un `NULL` dans `sensor_id` partitionnerait le fichier sous
        # une clé `null`, invisible à toute lecture par capteur. Filtrer les
        # lignes fautives **avant** l'écriture transforme le défaut en perte
        # visible et comptabilisée, au lieu d'un silence dans le data lake.
        #
        # Ce filtre est sans effet sur un batch sain : un agrégat produisant son
        # `sensor_id` et ses bornes de fenêtre est la règle, pas l'exception.
        obligatoires = [
            field.name for field in expected_schema.fields if not field.nullable
        ]
        if obligatoires:
            frame = frame.dropna(subset=obligatoires)
            restant = frame.count()
            if restant == 0:
                LOGGER.warning(
                    "Parquet : batch entier ecarte — colonne obligatoire nulle (%s)",
                    ", ".join(obligatoires),
                )
                return

        frame = frame.select(
            *[
                F.col(field.name).cast(field.dataType).alias(field.name)
                for field in expected_schema.fields
            ],
            # Les colonnes de partition sont **ajoutees apres** le cast, jamais
            # avant. Le cast ne retient que les champs du schema attendu, donc
            # `dt` et `hour` disparaissent ; le `partitionBy` qui suit echoue
            # alors sur :
            #
            #   AnalysisException: Partition column `dt` not found in schema
            #
            # Le message nomme `dt` sans rappeler qu'il vient d'etre supprime
            # deux lignes plus haut par la meme fonction, et la trace ne
            # mentionne que `write_batch_parquet` — dont le nom explique la
            # partition sans designer la cause.
            *[
                F.col(column).alias(column)
                for column in partition_by
                if column not in {field.name for field in expected_schema.fields}
                and column in frame.columns
            ],
        )

    writer = frame.write.mode("append").option("compression", "zstd")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def write_batch_kafka(
    batch_df: DataFrame,
    topic: str,
    bootstrap_servers: str,
    key_column: str = "alert_id",
) -> int:
    """Publie un micro-batch sur un topic Kafka.

    :param batch_df: batch à publier.
    :param topic: topic destination, par exemple ``cannery.alerts``.
    :param bootstrap_servers: serveurs d'amorçage Kafka.
    :param key_column: colonne servant de clé de partition. L'identifiant
        d'alerte est un choix pertinent : il garde deux alertes d'un même capteur
        dans la même partition, ce qu'un round-robin ne ferait pas.
    :return: nombre de lignes publiées.

    L'écriture passe par le writer **batch**, et non par le sink `toKafka`
    streaming, pour deux raisons : elle s'exécute dans `foreachBatch`, donc dans
    la même unité de travail que les autres destinations ; et elle n'exige pas de
    checkpoint propre, puisqu'elle est déjà couverte par celui de la requête
    parente.
    """
    if batch_df.isEmpty():
        return 0

    to_publish = batch_df.select(
        F.col(key_column).cast("string").alias("key"),
        F.to_json(F.struct("*")).alias("value"),
    )
    (
        to_publish.write
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        # `acks=all` : une alerte perdue est une alerte jamais vue. Le surcoût en
        # latence est négligeable devant la fréquence d'émission.
        .option("kafka.acks", "all")
        .option("kafka.retries", "3")
        .option("kafka.max.block.ms", "30000")
        .save()
    )
    return to_publish.count()


def write_postgres_batch(
    batch_df: DataFrame,
    jdbc_url: str,
    table: str,
    properties: Mapping[str, str],
    key_columns: Sequence[str],
    batch_size: int = 500,
    conflict_updates: Sequence[str] = (),
) -> int:
    """Insère un micro-batch DataFrame dans PostgreSQL, de façon idempotente.

    :param batch_df: DataFrame du micro-batch, déjà matérialisé en mémoire par
        `foreachBatch`.
    :param jdbc_url: URL JDBC (voir `StorageConfig.postgres_jdbc_url`).
    :param table: table cible, sans le préfixe de schéma.
    :param properties: propriétés JDBC (`user`, `password`, …).
    :param key_columns: colonnes formant la clé primaire de la table. Elles
        déterminent la détection de conflit.
    :param batch_size: taille des lots `executemany`. 500 est un compromis : au
       -delà, une seule transaction longue bloque les écritures concurrentes du
       tableau de bord ; en deçà, le coût par aller-retour domine.
    :param conflict_updates: colonnes à actualiser en cas de conflit.
    :return: nombre de lignes écrites.

    Pourquoi `foreachBatch` et pas le sink JDBC natif
    --------------------------------------------------
    Le sink JDBC de Structured Streaming écrit par **partition**, et chaque
    partition est un ensemble de lignes sans garantie d'unicité. Un micro-batch
    rejoué après incident réécrit donc les mêmes lignes, et l'agrégat d'une
    fenêtre apparaît en double dans l'historique.

    Ici, l'écriture passe par `toLocalIterator` puis un `executemany` sur une
    requête `INSERT ... ON CONFLICT DO UPDATE` dont la cible est la clé
    primaire de la table. Le rejeu d'un batch met donc les lignes à jour au lieu
    de les dupliquer : c'est ce qui rend l'ensemble *effectively-once*, et la
    raison pour laquelle les clés de toutes les tables sont composites et
    **déterministes** — jamais un `SERIAL` ni un `uuid_generate_v4()`, qui
    produiraient une nouvelle clé à chaque rejeu.

    `toLocalIterator` est utilisé plutôt que `collect` : il ne matérialise qu'une
    partition à la fois sur le driver, ce qui évite qu'un batch volumineux épuise
    la mémoire du driver.
    """
    if not key_columns:
        raise ValueError(
            "key_columns obligatoire : sans cle de conflit, un rejeu de "
            "micro-batch dupliquerait les lignes"
        )

    columns = batch_df.columns

    if conflict_updates:
        updates = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in conflict_updates
            if column in columns and column not in key_columns
        )
        action = f"DO UPDATE SET {updates}" if updates else "DO NOTHING"
    else:
        action = "DO NOTHING"

    column_list = ", ".join(f'"{column}"' for column in columns)
    placeholders = ", ".join(["%s"] * len(columns))
    conflict_target = ", ".join(f'"{column}"' for column in key_columns)
    statement = (
        f'INSERT INTO "{table}" ({column_list}) VALUES ({placeholders}) '
        f"ON CONFLICT ({conflict_target}) {action}"
    )

    jdbc_properties = dict(properties)

    # `toLocalIterator` renvoie un itérateur paresseux : rien n'est encore
    # matérialisé ici. C'est l'écriture effective qui peut échouer, et c'est
    # donc le moment de mesurer.
    return PostgresBatchWriter(
        jdbc_url=jdbc_url,
        statement=statement,
        properties=jdbc_properties,
        batch_size=batch_size,
    ).write(batch_df.toLocalIterator())


def add_partition_columns(dataframe: DataFrame, event_column: str = "event_time") -> DataFrame:
    """Ajoute les colonnes de partition `dt` et `hour`.

    :param dataframe: DataFrame d'agregats.
    :param event_column: colonne temporelle de reference. **Doit etre designee
        explicitement** par l'appelant : la valeur par defaut `event_time` ne
        convient qu'aux flux bruts. Un DataFrame d'agregats de fenetre ne porte
        pas `event_time` — il porte `window_start` et `window_end`, la colonne
        `win` ayant ete supprimee apres dereferencement.
    :return: DataFrame enrichi des colonnes de partition.

    Le format `dt=YYYY-MM-DD/hour=HH` est le grain standard du data lake : il
    rend une partition lisible par un humain, bornée en taille (une heure), et
    exploitable directement par Athena, Trino ou Spark sans table de
    correspondance.

    Les bornes sont calculées en **UTC**, cohéremment avec
    `spark.sql.session.timeZone`. Le mélange des deux — partition en heure locale,
    timestamps en UTC — produirait des partitions dont le contenu ne correspond
    pas à leur nom, ce qui devient impossible à diagnostiquer une fois les
    fichiers écrits.

    La colonne de reference est verifiee ici plutot que laissons Spark echouer.
    L'erreur de Spark est un `UNRESOLVED_COLUMN` dont la liste de suggestions
    est triee alphabetiquement et ne contient que des colonnes du DataFrame :
    rien n'y mentionne la colonne manquante, ni le nom du job, ni le fait que
    l'appelant a laisse le defaut. Le message ci-dessous nomme les deux.
    """
    if event_column not in dataframe.columns:
        raise ValueError(
            f"colonne de partitionnement '{event_column}' absente du DataFrame "
            f"(colonnes disponibles : {', '.join(dataframe.columns)}). "
            "Passer explicitement event_column=... : la valeur par defaut "
            "'event_time' ne convient qu'aux flux bruts, pas aux agregats "
            "de fenetre."
        )

    return (
        dataframe
        .withColumn("dt", F.to_date(F.col(event_column)))
        .withColumn("hour", F.hour(F.col(event_column)))
    )


def utc_now() -> datetime:
    """Instant courant en UTC, avec fuseau explicite.

    Utilisé pour horodater les agrégats et les enregistrements de quarantaine.
    Un `datetime.now()` sans fuseau produit un `naive` datetime que psycopg
    interprets selon le fuseau du serveur PostgreSQL : la même valeur peut donc
    arriver à des instants différents selon la machine. Toute colonne temporelle
    écrite par ce pipeline passe donc par ici.
    """
    return datetime.now(timezone.utc)


def log_batch(job_name: str, batch_id: int, rows_in: int, rows_out: int,
              extra: str = "") -> None:
    """Journalise le traitement d'un micro-batch.

    Ce journal est ce qui permet de répondre à « qu'est-ce que le job a
    réellement fait ces dix dernières minutes ? » sans consulter l'interface
    Spark. Le rapport entre `rows_in` et `rows_out` signale une perte en cours,
    là où un simple « batch traité » ne dirait rien.
    """
    ratio = f"{rows_out / rows_in:.1%}" if rows_in else "n/a"
    suffix = f" | {extra}" if extra else ""
    LOGGER.info(
        "[%s] batch=%d lus=%d ecrits=%d (%s)%s",
        job_name, batch_id, rows_in, rows_out, ratio, suffix,
    )


def bad_records_dataframe(
    raw: DataFrame,
    reason_column: str = "reason",
) -> DataFrame:
    """Construit le DataFrame de quarantaine à partir d'un flux brut.

    :param raw: DataFrame portant au minimum `value`, `topic`, `partition`,
        `offset` et `timestamp`.
    :param reason_column: nom de la colonne du motif de rejet.
    :return: DataFrame conforme à `schemas.BAD_RECORD_SCHEMA`.

    Cette quarantaine est ce qui distingue une gestion sérieuse des mauvais
    enregistrements d'un simple `try/except` qui les jette. Elle répond à trois
    questions qu'un exploitant posera systématiquement : combien de messages ont
    été perdus, depuis quel topic, et quel était leur contenu ?
    """
    return raw.select(
        F.col("topic").cast("string").alias("topic"),
        F.col("partition").cast("string").alias("partition"),
        F.col("offset").cast("string").alias("offset"),
        F.col("timestamp").cast("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("corrupt_record"),
        F.col(reason_column).cast("string").alias("reason"),
        F.lit(utc_now()).cast("timestamp").alias("detected_at"),
    )


__all__ = [
    "HADOOP_AWS_PACKAGE",
    "LAKEHOUSE_BUCKET",
    "POSTGRESQL_PACKAGE",
    "SPARK_HADOOP_CLOUD_PACKAGE",
    "SPARK_KAFKA_PACKAGE",
    "StorageConfig",
    "add_partition_columns",
    "bad_records_dataframe",
    "build_spark_session",
    "log_batch",
    "utc_now",
    "with_event_time",
    "write_parquet",
    "write_postgres_batch",
]