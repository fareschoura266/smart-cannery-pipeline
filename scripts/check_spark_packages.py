#!/usr/bin/env python3
"""Coherence des packages Java Spark entre le code et docker-compose.yml.

Pourquoi ce controle existe
---------------------------
La Semaine 2 a livre un pipeline qui ne demarrait pas, avec un message :

    pyspark.errors.exceptions.captured.AnalysisException:
    Failed to find data source: kafka. Please deploy the application as per the
    deployment section of Structured Streaming + Kafka Integration Guide.

La cause n'etait ni Kafka, ni le deploiement, ni le code : les packages Java
etaient declares par `SparkSession.builder.config("spark.jars.packages", ...)`,
c'est-a-dire **apres** la creation du SparkContext. Le classloader du driver etait
deja fige, aucun artefact n'etait resolu, et aucun journal Ivy n'etait emis. La
resolution doit passer par `spark-submit --packages`.

La correction place donc les coordonnees dans `docker-compose.yml`. Cela cree un
risque neuf et symetrique : deux declarations qui peuvent diverger. C'est ce que
ce script empeche.

Il compare, sans les executer :
  * les constantes de `streaming/utils.py` (SPARK_KAFKA_PACKAGE,
    HADOOP_AWS_PACKAGE, POSTGRESQL_PACKAGE) ;
  * la valeur `SPARK_PACKAGES` du `docker-compose.yml`.

Il verifie en outre que la version du connecteur Kafka suit la version de Spark
construite par `streaming/Dockerfile` : c'est la coherence demandee, et sa
violation ne se revele qu'a l'execution, par une `NoSuchMethodError` sur une
methode interne de `S3AFileSystem` — tres loin de sa cause.

Usage :  python scripts/check_spark_packages.py
Code de sortie : 0 si tout est coherent, 1 sinon.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

COMPOSE = PROJECT_ROOT / "docker-compose.yml"
UTILS = PROJECT_ROOT / "streaming" / "utils.py"
DOCKERFILE = PROJECT_ROOT / "streaming" / "Dockerfile"


def _fail(problem: str, consequence: str) -> None:
    print(f"  [ECHEC] {problem}")
    print(f"          {consequence}")


def lire_packages_dans_utils() -> dict[str, str]:
    """Relit les trois constantes de package declarees dans `utils.py`."""
    source = UTILS.read_text(encoding="utf-8")
    trouves: dict[str, str] = {}
    for nom in ("SPARK_KAFKA_PACKAGE", "HADOOP_AWS_PACKAGE", "SPARK_HADOOP_CLOUD_PACKAGE", "POSTGRESQL_PACKAGE"):
        motif = re.compile(rf'^{nom}\s*=\s*"([^"]+)"', re.MULTILINE)
        trouve = motif.search(source)
        if not trouve:
            _fail(
                f"constante {nom} introuvable dans streaming/utils.py",
                "le code ne declare plus ses dependances Java ; "
                "le contournement de la resolution des packages pourrait revenir.",
            )
            continue
        trouves[nom] = trouve.group(1)
    return trouves


def lire_packages_dans_compose() -> str | None:
    """Relit la valeur `SPARK_PACKAGES` du docker-compose.yml.

    La valeur par defaut est lue telle qu'elle apparait apres `${SPARK_PACKAGE:-`
    : c'est celle qui s'applique en l'absence de `.env`, donc celle qui doit
    rester alignee sur le code.
    """
    source = COMPOSE.read_text(encoding="utf-8")
    motif = re.compile(r'SPARK_PACKAGES:\s*"\$\{SPARK_PACKAGES:-(?P<valeur>[^}]+)\}"')
    trouve = motif.search(source)
    if not trouve:
        _fail(
            "SPARK_PACKAGES absent de docker-compose.yml",
            "les jobs Spark seront soumis sans package : la source Kafka echouera "
            "sur 'Failed to find data source: kafka'.",
        )
        return None
    return trouve.group("valeur")


def lire_version_spark() -> str | None:
    """Relit la version de Spark construite par le Dockerfile."""
    source = DOCKERFILE.read_text(encoding="utf-8")
    motif = re.compile(r"^ARG SPARK_VERSION=(\S+)", re.MULTILINE)
    trouve = motif.search(source)
    if not trouve:
        _fail(
            "ARG SPARK_VERSION introuvable dans streaming/Dockerfile",
            "impossible de verifier que le connecteur Kafka suit la version de Spark.",
        )
        return None
    return trouve.group(1)


def main() -> int:
    print("=" * 70)
    print("Coherence des packages Java Spark")
    print("=" * 70)

    print("\n[1] Constantes declarees dans streaming/utils.py")
    utils = lire_packages_dans_utils()
    for nom, valeur in utils.items():
        print(f"  {nom:<24} {valeur}")
    if len(utils) != 4:
        print(f"\nCONTRAT INCOHERENT : {len(utils)}/3 constantes trouvees.")
        return 1

    print("\n[2] Valeur reellement soumise par docker-compose.yml")
    compose = lire_packages_dans_compose()
    if compose is None:
        return 1
    print(f"  {compose}")

    print("\n[3] Comparaison code <-> compose")
    compose_set = {p.strip() for p in compose.split(",") if p.strip()}
    utils_set = set(utils.values())
    ecarts = utils_set ^ compose_set
    if ecarts:
        for coordonnee in sorted(ecarts):
            origine = (
                "dans utils.py seulement"
                if coordonnee in utils_set
                else "dans compose seulement"
            )
            _fail(
                f"coordonnee presente {origine} : {coordonnee}",
                "le job s'executera avec un jeu de dependances different de celui "
                "que le code annonce.",
            )
        print("\nCONTRAT INCOHERENT.")
        return 1
    print("  [OK]   les 4 coordonnees sont identiques des deux cotes")

    print("\n[4] Version du connecteur Kafka vs version de Spark")
    version_spark = lire_version_spark()
    if version_spark is None:
        return 1
    print(f"  Spark construit par l'image : {version_spark}")
    kafka = utils["SPARK_KAFKA_PACKAGE"]
    version_kafka = kafka.rsplit(":", 1)[-1]
    if version_kafka != version_spark:
        _fail(
            f"connecteur Kafka en {version_kafka} pour un Spark {version_spark}",
            "le connecteur sera charge dans un moteur de version differente ; "
            "l'echec se manifestera par une NoSuchMethodError sur une methode "
            "interne, sans lien apparent avec sa cause.",
        )
        print("\nCONTRAT INCOHERENT.")
        return 1
    print(f"  [OK]   connecteur Kafka aligne sur Spark {version_spark}")

    print("\n" + "=" * 70)
    print("CONTRAT COHERENT")
    print("Les packages Java sont declares au meme endroit, dans la meme version,")
    print("et par le mecanisme qui fonctionne reellement (spark-submit --packages).")
    print("=" * 70)
    return 0


if __name__ == "__main__":
    sys.exit(main())