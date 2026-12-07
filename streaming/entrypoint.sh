#!/usr/bin/env bash
# =============================================================================
# Point d'entree de l'image Spark — Smart Cannery Pipeline (Semaine 2)
#
# Un seul point d'entree pour quatre usages differents, choisis par le premier
# argument. Cette approche evite d'embarquer quatre images quasi identiques
# alors qu'elles ne different que par une ligne de commande.
#
#   master                       lance le standalone Master Spark
#   worker spark://host:7077     lance un Worker rattache au Master
#   submit [options] <job.py>    execute un job PySpark
#   python  <script.py> [args]    execute un script Python (tests, outils)
#   shell                        ouvre un shell, pour diagnostic
#
# `set -e` fait stopper la construction du conteneur des qu'une commande echoue,
# plutot que de laisser l'image se construire en silence et d echouer au premier
# demarrage, beaucoup plus loin de sa cause.
# =============================================================================
set -eo pipefail

SPARK_HOME="${SPARK_HOME:-/opt/spark}"
STREAMING_HOME="${STREAMING_HOME:-/opt/streaming}"

log() {
    printf '[entrypoint] %s\n' "$*"
}

# Memoire du driver : Spark lit cette variable pour le heap du processus qui
# execute le job. Defaut Spark = 1 Go, insuffisant des qu'une fenetre glissante
# et un `collect` de batch sont en jeu.
export SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-2g}"

# Le journal Spark ecrit sur stderr ; le distinguer du journal applicatif rend
# les diagnostics beaucoup plus lisibles dans `docker compose logs`.
log "SPARK_HOME=${SPARK_HOME}"
log "STREAMING_HOME=${STREAMING_HOME}"
log "java : $(java -version 2>&1 | head -1)"
log "python : $(python3 --version 2>&1)"

if [ "$#" -eq 0 ]; then
    log "aucun argument : bascule sur le role 'master'"
    set -- master
fi

ROLE="$1"
shift

case "${ROLE}" in

    master)
        # L'hote advertise est explicite. Sans lui, le Master annonce au worker
        # une adresse resolue depuis l'interieur du container (`172.x.x.x`),
        # que le worker ne peut pas joindre depuis le sien : le cluster se forme
        # en apparence mais aucun bloc n'est deplace.
        SPARK_MASTER_HOST="${SPARK_MASTER_HOST:-spark-master}"
        log "demarrage du Master sur ${SPARK_MASTER_HOST}:7077"
        exec "${SPARK_HOME}/bin/spark-class" \
            org.apache.spark.deploy.master.Master \
            --host "${SPARK_MASTER_HOST}" \
            --port 7077 \
            --webui-port 8080 \
            "$@"
        ;;

    worker)
        if [ "$#" -eq 0 ]; then
            log "ECHEC : le role 'worker' exige l'URL du Master (spark://host:7077)"
            exit 64
        fi
        MASTER_URL="$1"
        shift
        # Le nombre de coeurs est deduit de la CPU disponible sur la machine
        # hote. Sans ce reglage, chaque worker annonce le nombre de coeurs de la
        # machine entiere, se croyant surdimensionne : le planificateur
        # repartit alors des taches sur un seul worker et laisse les autres
        # inoccupes.
        CORES="${SPARK_WORKER_CORES:-$(nproc)}"
        MEMORY="${SPARK_WORKER_MEMORY:-2g}"
        log "demarrage du Worker sur ${MASTER_URL} (${CORES} coeurs, ${MEMORY})"
        exec "${SPARK_HOME}/bin/spark-class" \
            org.apache.spark.deploy.worker.Worker \
            --cores "${CORES}" \
            --memory "${MEMORY}" \
            "${MASTER_URL}" \
            "$@"
        ;;

    submit)
        if [ "$#" -eq 0 ]; then
            log "ECHEC : le role 'submit' exige au moins un script PySpark"
            exit 64
        fi
        # Un job Spark Submission a besoin d'un Master. `local[*]` reste
        # possible pour un test rapide, mais depuis le conteneur `[*` designe
        # les coeurs de la VM Docker Linux, pas ceux de la machine.
        MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
        log "soumission du job sur ${MASTER}"
        log "job : $*"

        # --- Packages Java --------------------------------------------------
        # Les dependances absentes de l'image (connecteur Kafka, `hadoop-aws`,
        # pilote JDBC PostgreSQL) doivent etre declarees **ici**, sur la ligne de
        # commande de `spark-submit`, et non depuis
        # `SparkSession.builder.config("spark.jars.packages", ...)`.
        #
        # Raison, observee et non theorisee : `spark.jars.packages` lu depuis le
        # code applicatif est applique au SparkContext **apres** qu'il ait ete
        # cree, donc apres que le classloader du driver soit fige. Aucun artefact
        # n'est resolu, aucun journal Ivy n'est emis, et le job echoue sur :
        #     AnalysisException: Failed to find data source: kafka.
        # Le message ne mentionne ni Ivy ni `spark.jars.packages`, et accuse a
        # tort le deploiement. Les constantes restent declarees dans
        # `streaming/utils.py` ; `SPARK_PACKAGES` doit en rester le miroir exact,
        # ce que verifie `scripts/check_spark_packages.py`.
        PACKAGES_OPT=()
        if [ -n "${SPARK_PACKAGES:-}" ]; then
            log "packages : ${SPARK_PACKAGES}"
            PACKAGES_OPT=(--packages "${SPARK_PACKAGES}")
        fi

        # `spark.jars.ivy` est pousse dans le repertoire de checkpoint partage :
        # sans cela, chaque conteneur re-telecharge les memes artefacts a chaque
        # redemarrage, ce qui retarde chaque batch de plusieurs dizaines de
        # secondes et fait dependsre le temps de demarrage du reseau.
        IVY_OPT=()
        if [ -n "${SPARK_IVY_DIR:-}" ]; then
            mkdir -p "${SPARK_IVY_DIR}"
            IVY_OPT=(--conf "spark.jars.ivy=${SPARK_IVY_DIR}")
        fi

        # --- Configuration S3A / MinIO ----------------------------------------
        # Ces options doivent etre passees par `--conf` sur la ligne de commande
        # de `spark-submit`, et **non** posees par `spark.conf.set(...)` dans
        # `streaming/utils.py`. C'est la meme famille de piege que
        # `spark.jars.packages` decrit plus haut, et la raison est la meme : le
        # prefixe `spark.hadoop.` n'est lu qu'a la **creation** du SparkContext.
        # Un `spark.conf.set` posterieur reconstruit bien la Configuration
        # Hadoop du driver, mais trop tard — et surtout il ne la propage pas aux
        # executeurs, qui doivent eux aussi savoir ecrire dans MinIO.
        #
        # Ce que produit l'absence de ces options, observe et non suppose :
        #   1. S3A interroge le fournisseur de credentials AWS par defaut, qui
        #      tente `IAMInstanceCredentialsProvider` ;
        #   2. celui-ci appelle le service de metadonnees de l'instance EC2
        #      (169.254.169.254), port ferme sous Docker : `Connection refused` ;
        #   3. le curseur se replie sur `EnvironmentVariableCredentialsProvider`,
        #      qui ne trouve ni AWS_ACCESS_KEY_ID ni AWS_SECRET_ACCESS_KEY ;
        #   4. echec final sur le tout premier acces :
        #         java.nio.file.AccessDeniedException: s3a://checkpoints/...
        #         NoAuthWithAWSException: No AWS Credentials provided by
        #         TemporaryAWSCredentialsProvider SimpleAWSCredentialsProvider
        #         EnvironmentVariableCredentialsProvider IAMInstanceCredentialsProvider
        #
        # Le message accuse les credentials AWS, alors que le projet n'utilise
        # AWS que comme **protocole** : MinIO parle S3, et S3A n'a donc aucune
        # raison de trouver de credentials AWS. Le nom de l'exception est ce qui
        # envoie chercher au mauvais endroit ; la cause est l'absence des
        # options ci-dessous.
        #
        # `path.style.access` est obligatoire avec MinIO : il n'expose pas de
        # sous-domaine par bucket, et sans cette option S3A tente
        # `lakehouse.minio:9000`, qui ne resout pas. Le TLS est desactive parce
        # que le service `minio` est servi en HTTP dans ce developpement ; en
        # production, le repasser a `true` **et** servir MinIO en HTTPS.
        #
        # Les valeurs viennent des memes variables d'environnement que le
        # service `minio`, donc d'une source unique : impossible que le job
        # cherche les credentials d'un serveur qui n'est pas celui qui tourne.
        S3A_OPTS=(
            --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"
            --conf "spark.hadoop.fs.s3a.endpoint=${MINIO_ENDPOINT:-http://minio:9000}"
            --conf "spark.hadoop.fs.s3a.path.style.access=true"
            --conf "spark.hadoop.fs.s3a.connection.ssl.enabled=${MINIO_SSL_ENABLED:-false}"
            --conf "spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
            --conf "spark.hadoop.fs.s3a.access.key=${MINIO_ACCESS_KEY:-canneryadmin}"
            --conf "spark.hadoop.fs.s3a.secret.key=${MINIO_SECRET_KEY:-cannerysecret123}"
            # --- Committer S3A : ne PAS activer le committeur `magic` ---------
            # Le committeur "magique" est le bon choix pour un **checkpoint**,
            # dont les chemins ne sont pas partitionnes. Il est en revanche
            # incompatible avec une ecriture a partitions dynamiques
            # (`partitionBy: dt, hour`) sur `hadoop-aws:3.3.4` : le format de
            # sortie cree ses repertoires de partition lui-meme, alors que le
            # committeur magique les considere deja existants et tente d'y
            # ecrire directement. L'ecriture echoue alors sur :
            #     java.io.FileNotFoundException: No such file or directory:
            #     s3a://lakehouse/machine_vibration_5m/aggregates/_temporary/0/
            #       task_.../dt=2026-10-05/hour=15
            # ce qui fait echouer le micro-batch entier apres son having deja
            # ecrit la premiere partition.
            #
            # Le committeur par defaut est donc conserve. Son defaut connu — laisser
            # des repertoires `_temporary` orphans apres un batch interrompu — est
            # ici le compromis acceptable : ces residus sont bornes par le bucket
            # et seidentifient aisement, alors que le committeur magique empeint
            # purement et simplement le data lake de s'ecrire.
            --conf "spark.hadoop.fs.s3a.fast.upload=true"
            --conf "spark.hadoop.fs.s3a.connection.maximum=100"
            --conf "spark.hadoop.fs.s3a.attempts.maximum=10"
        )

        # Meme credentials, exposes aussi comme variables d'environnement.
        # Elles ne sont pas la voie principale — `SimpleAWSCredentialsProvider`
        # lit les options ci-dessus — mais elles permettent a n'importe quel
        # client S3 tiers lance dans le conteneur (un `aws` du SDK, un script de
        # verification) de joindre MinIO sans redemander la configuration.
        export AWS_ACCESS_KEY_ID="${MINIO_ACCESS_KEY:-canneryadmin}"
        export AWS_SECRET_ACCESS_KEY="${MINIO_SECRET_KEY:-cannerysecret123}"

        exec "${SPARK_HOME}/bin/spark-submit" \
            --master "${MASTER}" \
            --conf "spark.driver.memory=${SPARK_DRIVER_MEMORY}" \
            --conf "spark.executor.memory=${SPARK_EXECUTOR_MEMORY:-1g}" \
            "${PACKAGES_OPT[@]}" \
            "${IVY_OPT[@]}" \
            "${S3A_OPTS[@]}" \
            "$@"
        ;;

    python)
        exec python3 "$@"
        ;;

    shell)
        exec /bin/bash
        ;;

    *)
        log "role inconnu : '${ROLE}'"
        log "roles acceptes : master | worker | submit | python | shell"
        exit 64
        ;;
esac
