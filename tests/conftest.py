"""Fixtures partagées de la suite de tests — Smart Cannery Pipeline.

Deux choix structurent la façon dont cette suite est écrite.

**Aucun test n'importe PySpark, Kafka ni PostgreSQL.**

Les règles d'alerte vivent dans `streaming/alerts.py` et les formules de TRS
dans `streaming/oee.py`, tous deux écrits en Python pur *exprès*. La suite les
exerce donc directement. Conséquences :

* la CI ne démarre ni conteneur, ni cluster, ni base : `pytest tests/` s'exécute
  en quelques secondes ;
* un échec de test désigne une règle métier fausse, et non une dépendance de
  l'infrastructure — ce qui est la seule situation dans laquelle un test rouge
  est vraiment informatif.

**`sys.path` est ajusté dans `conftest.py`, pas dans chaque fichier de test.**

Un `sys.path.append` répété dans trois fichiers ferait dépendre l'ordre
d'exécution de la possibilité qu'un test passe : pytest collecte les fichiers
dans l'ordre alphabétique, mais un `pytest tests/test_oee.py` seul doit aussi
fonctionner. Le `conftest.py` est chargé avant toute collecte de test, quelle que
soit la commande.

Les tests qui **exigeraient** une dépendance absente sont ignorés explicitement
via `pytest.importorskip`. Ils vérifient alors la cohérence entre le moteur de
règles et les schémas Spark, ce qui ne peut se faire sans PySpark ; dans la CI
ils sont reportés, et le job s'exécute dans l'image où PySpark est présent.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

# --- Chemin d'import --------------------------------------------------------
# `streaming/` est un paquet ; il faut que sa racine soit importable. Le
# calcul par `parents[1]` plutôt qu'un chemin en dur rend la suite exécutable
# depuis n'importe quel répertoire de travail.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# `streaming/jobs` n'est pas nécessaire aux tests : il importe PySpark. Il est
# cepandant utile de pouvoir vérifier la cohérence de `parse_window_duration`,
# qui est la seule fonction d'un job qui ne dépende pas de Spark.


# --- Temps de référence -----------------------------------------------------
#: Instant de référence unique pour toute la suite. Les tests doivent être
#: **déterministes** : utiliser `datetime.now()` ferait échouer une assertion
#: sur la forme ISO 8601 deux fois par an, à chaque changement d'heure.
REFERENCE_TIME = datetime(2026, 10, 1, 12, 0, 0, tzinfo=timezone.utc)

#: Chaîne ISO 8601 équivalente, telle que le contrat la transporte (§3).
REFERENCE_TIMESTAMP = "2026-10-01T12:00:00.000Z"


def _make_message(
    sensor_type: str,
    payload: dict,
    sensor_id: str = "TEST-01",
    message_id: str = "b6f1c0a4-7d2e-4f3a-9c58-1e0a2b7d4c11",
    location: str = "Batiment A - Zone de test",
    timestamp: str = REFERENCE_TIMESTAMP,
    status: str = "OK",
    anomaly: bool = False,
    anomaly_code: str | None = None,
    schema_version: str = "1.0.0",
) -> dict:
    """Construit un message conforme au contrat v1.0.0.

    Cette fabrique est le **point d'entrée unique** des données de test. Écrire
    les dictionnaires à la main dans chaque test les rendrait longs, et surtout
    ferait diverger le contrat réel du contrat testé : le premier changement dans
    `docs/data_dictionary.md` passerait les tests verts, parce qu'ils
    valideraient une copie figée de l'ancien contrat.

    Exposée aux tests par la fixture `make_message`.

    :param sensor_type: famille de capteur.
    :param payload: bloc `payload` de la famille.
    :return: message prêt à passer aux règles.
    """
    return {
        "schema_version": schema_version,
        "message_id": message_id,
        "timestamp": timestamp,
        "sensor_type": sensor_type,
        "sensor_id": sensor_id,
        "location": location,
        "payload": payload,
        "quality": {
            "status": status,
            "anomaly": anomaly,
            "anomaly_code": anomaly_code,
        },
    }


@pytest.fixture
def make_message():
    """Fabrique de messages du contrat v1.0.0, exposée en fixture.

    Elle est fournie en **fixture** et non importée directement par les tests
    depuis ``tests.conftest``. L'import direct serait cassant : un paquet
    ``tests`` installé dans l'environnement (et il en existe un dans plusieurs
    distributions Python) entre en conflit avec le répertoire local, et
    ``from tests.conftest import make_message`` échoue alors sur un fichier qui
    n'a rien à voir avec le projet. Le symptôme est trompeur — un `ImportError`
    sur un module qui existe visiblement — et la fixture le évite par
    construction, puisque pytest résout ``conftest.py`` par chemin et non par
    nom de paquet.
    """
    return _make_message


@pytest.fixture
def cold_chain_message():
    """Fabrique de messages `cold_chain`.

    Retourne une fonction, non un message : chaque test a besoin de varier une
    ou deux grandeurs, et un message unique l'obligerait à le reconstruire.
    """
    def _build(temperature: float, humidity: float, **kwargs) -> dict:
        return _make_message(
            "cold_chain",
            {"temperature": temperature, "humidity": humidity},
            **kwargs,
        )
    return _build


@pytest.fixture
def autoclave_message():
    """Fabrique de messages `autoclave`."""
    def _build(temperature: float, pressure: float, cycle_status: str,
               **kwargs) -> dict:
        return _make_message(
            "autoclave",
            {
                "temperature": temperature,
                "pressure": pressure,
                "cycle_status": cycle_status,
            },
            **kwargs,
        )
    return _build


@pytest.fixture
def production_line_message():
    """Fabrique de messages `production_line`."""
    def _build(units_processed: int, defective_units: int, machine_status: str,
               **kwargs) -> dict:
        return _make_message(
            "production_line",
            {
                "units_processed": units_processed,
                "defective_units": defective_units,
                "machine_status": machine_status,
            },
            **kwargs,
        )
    return _build
