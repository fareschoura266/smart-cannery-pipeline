"""Tests du chemin d'ecriture PostgreSQL — Semaine 2.

Ces tests existent parce qu'un defaut **reel** de production a passe sous la
suite de tests : `_jdbc_to_dsn` produisait un DSN a schema double, et aucun des
160 tests ne l'attrapait. Le module `streaming/postgres.py` n'etait couvert par
aucun fichier de test.

Pourquoi ce defaut etait invisible
----------------------------------
La suite n'exerce que du Python pur, ce qui est la bonne discipline pour les
regles metier. Mais `postgres.py` est justement l'un des rares modules dont la
logique est du Python pur : la conversion d'URL n'a aucune raison de n'etre pas
testee. L'absence de test n'etait donc pas un choix raisonne, c'est un oubli.

Le piege que ces tests evitent
-----------------------------
Un DSN malforme **n'est pas refuse** par psycopg2. Il se connecte, et c'est
l'hote qui n'existe pas :

    OperationalError: could not translate host name "postgresql" to address

Le message nomme un service qui n'est declare nulle part dans le projet, et
renvoie vers une panne DNS alors que la base est parfaitement saine. Seul un
test qui verifie le DSN *produit* — et non la connexion — rattrape cela.
"""

from __future__ import annotations

from urllib.parse import urlparse

import pytest

from streaming.postgres import PostgresBatchWriter, _jdbc_to_dsn

#: URL telle que `StorageConfig.postgres_jdbc_url` la produit : meme format,
#: memes deux parametres JDBC sans equivalent pour psycopg2.
JDBC_URL = (
    "jdbc:postgresql://postgres:5432/cannery"
    "?reWriteBatchedInserts=true&stringtype=unspecified"
)


# -----------------------------------------------------------------------------
# Conversion JDBC -> DSN
# -----------------------------------------------------------------------------
def test_jdbc_url_becomes_native_dsn():
    """Une URL JDBC se convertit en DSN psycopg2 de schema unique.

    Echoue avant correction : le prefixe `jdbc:` seul etait retire, laissant
    `postgresql://postgres:5432/cannery` en tete de chaine, et le decoupage
    sur `/` isolait `postgresql:` comme nom d'hote.
    """
    assert _jdbc_to_dsn(JDBC_URL) == "postgresql://postgres:5432/cannery"


def test_dsn_contains_exactly_one_scheme():
    """Le DSN ne contient qu'un seul `://`.

    Test de forme, plus large que le precedent : il attrape toute variante du
    defaut, y compris le cas ou la chaine resterait syntaxiquement analysable
    par psycopg2 — ce qui est justement le cas here, et ce qui rendait le
    defaut si peu visible.
    """
    assert _jdbc_to_dsn(JDBC_URL).count("://") == 1


def test_dsn_host_is_the_compose_service_name():
    """Le nom d'hote du DSN est celui du service `postgres`.

    C'est le test qui reproduit l'erreur observee : psycopg2 annonçait un hote
    `postgresql`, inexistant, au lieu de `postgres`.
    """
    assert urlparse(_jdbc_to_dsn(JDBC_URL)).hostname == "postgres"


def test_dsn_port_and_database_are_preserved():
    """Port et base survivent a la conversion."""
    parsed = urlparse(_jdbc_to_dsn(JDBC_URL))
    assert parsed.port == 5432
    assert parsed.path == "/cannery"


def test_jdbc_only_options_are_dropped():
    """Les options JDBC sans equivalent psycopg2 sont retirees.

    Elles seraient sinon transmises comme parametres de session, et PostgreSQL
    les refuserait par un message sans rapport avec leur origine.
    """
    dsn = _jdbc_to_dsn(JDBC_URL)
    assert "?" not in dsn
    assert "reWriteBatchedInserts" not in dsn
    assert "stringtype" not in dsn


def test_fragment_is_stripped():
    """Un fragment `#...` est retire comme un parametre de requete."""
    dsn = _jdbc_to_dsn("jdbc:postgresql://postgres:5432/cannery#section")
    assert dsn == "postgresql://postgres:5432/cannery"


def test_url_without_database_is_accepted():
    """Une URL sans base donne un DSN sans portion de base."""
    assert _jdbc_to_dsn("jdbc:postgresql://postgres:5432") == "postgresql://postgres:5432"


def test_native_dsn_is_returned_unchanged():
    """Un DSN deja natif traverse la fonction sans etre modifie.

    Le writer accepte les deux formes : le doivent pouvoir etre passees
    indistinctement.
    """
    native = "postgresql://postgres:5432/cannery"
    assert _jdbc_to_dsn(native) == native


# -----------------------------------------------------------------------------
# Writer
# -----------------------------------------------------------------------------
def test_writer_stores_a_parsable_dsn():
    """Le writer construit son DSN a la construction, sans connexion.

    Verifier ici plutot qu'a l'ecriture evite qu'un DSN malforme ne se revele
    qu'au premier micro-batch, en cours d'incident.
    """
    writer = PostgresBatchWriter(
        jdbc_url=JDBC_URL,
        statement="INSERT INTO t VALUES (%s)",
        properties={"user": "cannery", "password": "cannery"},
        batch_size=10,
    )
    assert writer.dsn == "postgresql://postgres:5432/cannery"


def test_writer_rejects_non_positive_batch_size():
    """Un `batch_size` nul ou negatif est refuse a la construction.

    Avec `batch_size = 0`, `_chunks` ne produirait aucun lot et le batch serait
    declare ecrit sans qu'une seule ligne ne le soit.
    """
    for invalid in (0, -1):
        with pytest.raises(ValueError, match="batch_size"):
            PostgresBatchWriter(
                jdbc_url=JDBC_URL,
                statement="INSERT INTO t VALUES (%s)",
                properties={},
                batch_size=invalid,
            )