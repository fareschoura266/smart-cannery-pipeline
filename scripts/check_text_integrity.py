#!/usr/bin/env python
"""Détection des corruptions de caractères dans les sources — CI.

Ce contrôle existe parce que le projet en a été victime à plusieurs reprises.
Lors des réécritures successives de la documentation et des commentaires, des
fragments de caractères asiatiques se sont glissés dans des phrases françaises,
ainsi que des mots coupés au mauvais endroit lors d'un collage.

Ces deux défauts sont **invisibles à la relecture** et **invisibles aux tests** :

* un caractère CJK dans un commentaire est parfaitement valide pour Python, et
  le fichier s'exécute sans le moindre avertissement ;
* un mot coupé (`maisGonflerait` pour `mais gonflerait`) reste un identifiant
  syntaxiquement valide dans la plupart des contextes.

Ils sont donc invisibles jusqu'à la relecture attentive d'un humain, c'est-à-dire
jusqu'au moment où quelqu'un lit la documentation et remarque une incongruité —
ou ne la remarque jamais. C'est le pire moment pour le découvrir.

Le contrôle est **statique** et ne dépend d'aucune dépendance du projet : il
fonctionne sur Python 3.8 comme sur 3.13, ce qui permet de l'exécuter avant
l'installation de quoi que ce soit.

Utilisation :
    python scripts/check_text_integrity.py streaming tests warehouse docs

Code de sortie : 0 si aucun défaut, 1 sinon.
"""

from __future__ import annotations

import re
import sys
import unicodedata
from pathlib import Path

#: Identifiants et abréviations `camelCase` réellement employés par le projet :
#: API Spark et Java, unités de physique, noms d'outils. La liste est
#: **explicite** plutôt qu'héduite : elle est courte, vérifiable à l'œil, et ne
#: laisse passer aucun mot étranger que l'on ne puisse nommer. Un mot absent
#: d'ici **et** non reconnu comme tel est signalé.
ALLOWED_CAMEL = {
    # --- API Spark et Java -------------------------------------------------
    "foreachBatch", "groupBy", "toLocalIterator", "sparkSession", "dataType",
    "corruptColumn", "withWatermark", "readStream", "writeStream",
    "foreachPartition", "withColumn", "isNotNull", "getLogger", "appName",
    "timeZone", "timeParserPolicy", "coalescePartitions", "getOrCreate",
    "sparkContext", "setLogLevel", "mergeSchema", "partitionBy",
    "checkpointLocation", "availableNow", "maxRecordsPerFile",
    "awaitTermination", "reWriteBatchedInserts", "queryName",
    "processingTime", "isEmpty", "toJSON", "toKafka", "unpersist",
    "basicConfig", "startingOffsets", "endOffsets", "maxOffsetsPerTrigger",
    "maxTriggerDelay", "failOnDataLoss", "columnNameOfCorruptRecord",
    "timestampType", "get_json_object", "map_from_entries", "collect_list",
    "unix_timestamp", "to_timestamp", "coalesce", "from_json",
    "unionByName", "allowMissingColumns", "isNull", "countDistinct",
    "createDataFrame", "asDict", "mapGroupsWithState", "collect",
    "simpleString", "fieldNames", "printSchema", "mapKeyDedupPolicy",
    "timeStringAsMs", "timeStringAs", "isStreaming",
    "commitProtocolClass",
    # --- Fragments de motifs de date et d'options d'outils -------------------
    # Ce ne sont pas des mots : le test ne peut pas les distinguer d'un collage,
    # et ils sont tous vérifiés à l'œil.
    "ssXXX", "dT", "fZ", "fsSL", "zA",
    # --- Diagrammes et formats de documentation ------------------------------
    "stateDiagram", "sequenceDiagram", "erDiagram", "flowchart",
    # --- Unités de physique et abréviations métier --------------------------
    "mmHg", "kW", "kHz", "ksqlDB", "macOS", "Scala",
    # --- Noms de produits ---------------------------------------------------
# `pgAdmin` est la capitalisation officielle de l'outil (pgAdmin 4). Elle est
    # donc attendue dans les commentaires et dans le compose, au meme titre que
    # `ksqlDB`. L'ajouter evite d'avoir a reecrire le nom partout en `pgadmin`
    # pour satisfaire le controle, c'est-a-dire d'imposer une graphie fausse.
    "pgAdmin",
}

#: Plages de points de code correspondant aux écritures non latines. Toute
#: présence d'un caractère de ces blocs dans un projet industriel francophone est
#: un défaut, jamais une intention.
SUSPICIOUS_RANGES = (
    (0x2E80, 0x2EFF, "CJK radicals"),
    (0x3000, 0x303F, "punctuation CJK"),
    (0x3040, 0x309F, "hiragana"),
    (0x30A0, 0x30FF, "katakana"),
    (0x3100, 0x312F, "bopomofo"),
    (0x3130, 0x318F, "compatibilite hangul"),
    (0x3400, 0x4DBF, "CJK etendu A"),
    (0x4E00, 0x9FFF, "CJK unifie"),
    (0xA960, 0xA97F, "hangul jamo etendu"),
    (0xAC00, 0xD7AF, "hangul syllabaire"),
    (0xF900, 0xFAFF, "compatibilite CJK"),
    (0xFFFD, 0xFFFD, "caractere de remplacement U+FFFD"),
)

#: Fichiers et répertoires ignorés.
#:
#: `.github` n'en **est pas** un : les workflows sont du code, et ils se sont
#: déjà révélés porteurs de défauts d'indentation et de caractères corrompus.
SKIP_DIRECTORIES = {
    ".git", "__pycache__", ".pytest_cache", ".venv", "venv",
    "node_modules", ".mypy_cache", ".ruff_cache", "htmlcov", "data-lake",
}
SKIP_SUFFIXES = {
    ".pyc", ".pyo", ".pyd", ".so", ".class", ".jar", ".parquet",
    ".png", ".jpg", ".svg", ".ico", ".woff", ".woff2",
}

#: Ce fichier est exempté de son propre contrôle. Sa documentation **cite**
#: volontairement des exemples de défauts (`maisGonflerait`, `camelCase`), qui
#: seraient sinon signalés à chaque exécution. Les exempter est plus fiable que
#: d'ajouter à l'allowlist les mots qui n'existent que dans ses commentaires —
#: ces mots disparaîtraient du contrôle réel au premier nettoyage de
#: documentation.
SELF = Path(__file__).resolve()

#: Un mot en minuscules contenant une majuscule interne. En Python, un nom de
#: classe commence par une majuscule et les noms `camelCase` sont rares et
#: listés ci-dessus : tout le reste est un collage accidentel.
#:
#: Le regard négatif sur l'antislash exclut les **séquences d'échappement**. La
#: chaîne littérale `"\nUn ecart est..."` contient la paire de caractères
#: `nU`, que le test prendrait pour un mot collé — sans quoi toute ligne
#: affichant un saut de ligne suivi d'une majuscule serait signalée à tort, et
#: le contrôle perdrait sa crédibilité sur les faux positifs.
GLUED_WORD = re.compile(r"(?<!\\)\b[a-z]+[A-Z][a-zA-Z]*")


def iter_source_files(roots: list[Path]) -> list[Path]:
    """Énumère les fichiers texte à contrôler."""
    found: list[Path] = []
    for root in roots:
        if root.is_file():
            found.append(root)
            continue
        for path in sorted(root.rglob("*")):
            if not path.is_file():
                continue
            if any(part in SKIP_DIRECTORIES for part in path.parts):
                continue
            if path.suffix in SKIP_SUFFIXES:
                continue
            found.append(path)
    return found


def scan_file(path: Path) -> list[str]:
    """Contrôle un fichier et retourne la liste des défauts trouvés."""
    findings: list[str] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except UnicodeDecodeError as exc:
        return [f"{path}: fichier illisible en UTF-8 ({exc.reason})"]

    for number, line in enumerate(lines, 1):
        for character in line:
            code = ord(character)
            if code < 0x2E80 and code != 0xFFFD:
                continue
            for low, high, label in SUSPICIOUS_RANGES:
                if low <= code <= high:
                    # Le caractère n'est pas imprimé : la console Windows en
                    # cp1252 échouerait dessus. Son code suffit à le retrouver.
                    findings.append(
                        f"{path}:{number}: caractere non latin U+{code:04X} ({label})"
                    )
                    break

        for match in GLUED_WORD.finditer(line):
            word = match.group(0)
            if word not in ALLOWED_CAMEL:
                findings.append(
                    f"{path}:{number}: collage suspect '{word}' "
                    f"(minuscule suivie d'une majuscule interne)"
                )
    return findings


def main(argv: list[str]) -> int:
    roots = [Path(argument) for argument in argv[1:]] or [Path(".")]
    files = iter_source_files(roots)

    if not files:
        print(f"Aucun fichier a controler dans {', '.join(str(r) for r in roots)}")
        return 0

    findings: list[str] = []
    for path in files:
        if path.resolve() == SELF:
            continue
        findings.extend(scan_file(path))

    print(f"{len(files)} fichier(s) controle(s)")

    if not findings:
        print("Integrite du texte : aucune anomalie.")
        return 0

    print(f"\n{len(findings)} anomalie(s) :\n")
    for finding in findings[:80]:
        print(f"  {finding}")
    if len(findings) > 80:
        print(f"  ... et {len(findings) - 80} autre(s)")

    print(
        "\nCes anomalies sont invisibles a Python et aux tests : elles ne se "
        "reperent qu'a la relecture. Les corriger avant fusion."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
