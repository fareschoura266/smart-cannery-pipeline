# =============================================================================
# Smart Cannery Pipeline — image d'exécution PySpark (Semaine 2)
#
# Pourquoi une image propre plutôt que `apache/spark:3.5.x-python3` ?
# -------------------------------------------------------------------------
# L'image officielle embarque Python **3.8**, dont le support est terminé depuis
# octobre 2024. Épingler la Semaine 2 sur un interpréteur hors maintenance
# obligerait à écrire un code contraint (pas de `str.removeprefix`, pas de
# fusion `dict |`, pas de `functools.cache`) et àJUver la montée de version
# plus tard. Cette image part d'un Python **3.11** maintenu et installe
# Spark 3.5.3 par-dessus : le langage est moderne, la version de Spark est
# celle demandée, et le résultat est reproductible.
#
# Spark est téléchargé **et vérifié** (somme SHA-512 publiée par Apache) : sans
# cette vérification, une réponse tronquée ou un miroir corrompu produirait une
# image qui démarre puis plante à l'exécution, bien plus tard et bien plus
# obscurément qu'un échec de construction.
#
# Usage :
#   docker build -f streaming/Dockerfile -t cannery-spark:3.5.3 .
#   docker run --rm cannery-spark:3.5.3 master
#   docker run --rm cannery-spark:3.5.3 worker spark://spark-master:7077
#   docker run --rm cannery-spark:3.5.3 submit --master spark://... job.py
# =============================================================================

# --- Etape 1 : runtime Java + Python -----------------------------------------
FROM python:3.11-slim-bookworm

ARG SPARK_VERSION=3.5.3

# `USER` : Spark refuse de tourner en root et le signale par un avertissement
#   qui masque d'autres messages. On crée donc un compte dédié.
#   `curl` : sert au téléchargement de Spark, retiré après usage.
#   `netcat` : le test de disponibilité du master par l'image officielle en a
#   besoin ; on le conserve car `spark-submit` l'utilise pour attendre le master.
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends \
        "openjdk-17-jre-headless" \
        "curl" \
        "netcat-openbsd" \
        "procps" \
        "tini"; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd --gid 185 spark; \
    useradd --uid 185 --gid 185 --create-home --shell /bin/bash spark

# --- Etape 2 : Spark ---------------------------------------------------------
# Le tarball est téléchargé une fois, vérifié, puis extrait. La vérification
# précède l'extraction : extraire une archive corrompue produit des fichiers
# tronqués silencieusement exploitables.
ARG SPARK_VERSION=3.5.3

# Les arguments de build declares AVANT le `FROM` appartiennent a l'etape de
# metadonnees : ils ne sont pas visibles dans les instructions `RUN`. Le nom de
# l'archive est donc ecrit en dur plutot que parametrise — c'est le seul moyen
# de pouvoir l'utiliser, et une variable non visible qui duplique une variable
# lisible a l'usage.
ENV SPARK_HOME=/opt/spark
ENV SPARK_VERSION=${SPARK_VERSION}
ENV PATH="${SPARK_HOME}/bin:${PATH}"

RUN set -eux; \
    ARCHIVE="spark-${SPARK_VERSION}-bin-hadoop3"; \
    URL="https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${ARCHIVE}.tgz"; \
    curl -fsSL --retry 5 --retry-delay 5 -o "/tmp/spark.tgz" "${URL}"; \
    curl -fsSL --retry 5 --retry-delay 5 -o "/tmp/spark.tgz.sha512" "${URL}.sha512"; \
    cd /tmp; \
    # Le fichier de somme contient le nom du fichier puis la somme : on isole la
    # somme, sinon `sha512sum -c` echoue sur un nom de fichier absent du disque.
    SHA="$(awk '{print $1}' /tmp/spark.tgz.sha512)"; \
    ACTUAL="$(sha512sum /tmp/spark.tgz | awk '{print $1}')"; \
    if [ "${SHA}" != "${ACTUAL}" ]; then \
        echo "ECHEC d'integrite de ${ARCHIVE}"; \
        echo "  attendu : ${SHA}"; \
        echo "  obtenu  : ${ACTUAL}"; \
        exit 1; \
    fi; \
    mkdir -p "${SPARK_HOME}"; \
    tar -xzf /tmp/spark.tgz -C /opt; \
    mv "/opt/${ARCHIVE}"/* "${SPARK_HOME}/"; \
    rmdir "/opt/${ARCHIVE}"; \
    rm -f /tmp/spark.tgz /tmp/spark.tgz.sha512; \
    "${SPARK_HOME}/bin/spark-submit" --version

# --- Etape 3 : environnement Python du worker -------------------------------
# PySpark execute le code Python **sur chaque worker**, via un interpreteur
# lance separement. Sans `PYSPARK_PYTHON`, le worker chercherait un executable
# nomme `python3` dans son PATH et pourrait aboutir a un interpreteur different
# de celui du driver, avec des versions incompatibles.
ENV PYSPARK_PYTHON=/usr/local/bin/python3
ENV PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Le paquet Python de Spark vit dans `$SPARK_HOME/python` et n'est **pas** sur
# le `sys.path` d'un interpreteur ordinaire : `spark-submit` l'y ajoute lui-même,
# au moment du lancement. Un `python3` lance directement — c'est-à-dire
# precisely le cas de `pytest`, d'un script de diagnostic, ou d'un test
# d'import de schema — ne le trouverait pas, et `import pyspark` echouerait
# avec un `ModuleNotFoundError` qui ne mentionne ni Spark ni l'image.
#
# Le declarer ici rend l'image **coherente** : le meme code s'execute de la meme
# facon, que ce soit par `spark-submit`, par `pytest`, ou par une session
# interactive de diagnostic.
#
# La version de py4j est celle livree avec Spark 3.5.3. Elle doit correspondre a
# celle du moteur : un py4j different provoque un `ModuleNotFoundError: py4j`
# au demarrage du driver, sans autre indication.
# Le code applicatif doit etre importable par les executors. Ils le chargesent
# depuis le checkpoint ou depuis `--py-files`; sans cela, `from streaming import
# sources` ne resoudrait que sur le driver.
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip:/opt/streaming

# --- Etage 4 : code applicatif -----------------------------------------------
WORKDIR /opt/streaming

# Les dependances sont installees avant le code : une modification de module ne
# declenche alors pas la reinstallation des bibliotheques, ce qui ramene toutes
# les reconstructions ulterieures a quelques secondes.
COPY streaming/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir --requirement requirements.txt

COPY streaming/ ./streaming/
COPY warehouse/init.sql ./warehouse/init.sql

# --- Etage 5 : point d'entree -----------------------------------------------
COPY streaming/entrypoint.sh /usr/local/bin/cannery-entrypoint

# `/opt/spark-checkpoints` doit exister dans l'image **et** appartenir a
# l'utilisateur 185. Docker initialise un volume nomme en copiant le contenu du
# point de montage declare dans l'image : si le repertoire n'existe pas, le
# volume est cree `root:root`, et le conteneur — qui tourne en 185 — s'y voit
# refuser toute ecriture. Le symptome est trompeur : l'echec porte sur un
# `mkdir` de sous-repertoire, sans jamais mentionner le volume ni ses
# permissions.
RUN mkdir -p /opt/spark-checkpoints \
    && chown 185:185 /opt/spark-checkpoints

RUN chmod +x /usr/local/bin/cannery-entrypoint \
    && chown -R 185:185 /opt/streaming /opt/spark

USER 185

# `tini` assure la transmission correcte de SIGTERM : sans elle, un `docker stop`
# tue le processus JVM sans lui laisser de vider ses verrous, et le checkpoint
# S3A peut rester dans un etat invalide pour le redemarrage suivant.
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/cannery-entrypoint"]
CMD ["master"]
