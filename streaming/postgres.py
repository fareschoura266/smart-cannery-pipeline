"""Écriture PostgreSQL par lots — Smart Cannery Pipeline (Semaine 2).

Ce module encapsule le seul point du pipeline qui parle directement au serveur
PostgreSQL. Il est séparé de `streaming/utils.py` pour une raison de
testabilité : la construction de la requête et la formation des lots s'exercent
sans base de données, alors qu'un test de la connexion exigerait un conteneur.

`psycopg2` est importé **au moment de l'appel** plutôt qu'au chargement du
module. Deux raisons :

* `streaming/tests/` importe `streaming/utils.py` pour tester la construction
  des requêtes sans avoir besoin du pilote installé ;
* le pilote n'est nécessaire que sur l'exécuteur qui écrit réellement. Dans un
  cluster, les autres n'en ont pas besoin, et les imports au chargement
  échoueraient sur un nœud où il serait absent.

Le curseur est ouvert en `autocommit=False`. Une transaction explicite par lot
et non par ligne est la condition pour que le rejeu d'un micro-batch reste
atomique : soit toutes ses lignes sont écrites, soit aucune ne l'est. En
`autocommit`, un incident au milieu d'un lot laisserait un agrégat à moitié
écrit, que le run suivant — qui rejoue le batch complet — ne réparerait pas.
"""

from __future__ import annotations

import logging
from typing import Any, Iterable, Iterator, Mapping, Sequence

LOGGER = logging.getLogger("streaming.postgres")


class PostgresBatchWriter:
    """Écrit un itérateur de lignes dans PostgreSQL par lots transactionnels.

    :param jdbc_url: URL JDBC, fournie pour permettre l'usage du writer depuis
        un autre chemin que `utils.write_postgres_batch`. Le writer utilise en
        réalité une URL PostgreSQL native (`postgresql://…`) et non l'URL JDBC :
        psycopg2 et le pilote JDBC ont deux grammaires distinctes, et les
        confondre produit une erreur d'authentification sans rapport avec sa
        cause. `jdbc_url` est donc converti si besoin.
    :param statement: requête `INSERT … ON CONFLICT …` paramétrée par `%s`.
    :param properties: propriétés de connexion (`user`, `password`, …).
    :param batch_size: nombre de lignes par transaction.
    """

    def __init__(
        self,
        jdbc_url: str,
        statement: str,
        properties: Mapping[str, str],
        batch_size: int = 500,
    ) -> None:
        if batch_size <= 0:
            raise ValueError(
                f"batch_size invalide : {batch_size} (doit etre strictement positif)"
            )
        self.statement = statement
        self.properties = dict(properties)
        self.batch_size = batch_size
        self.dsn = _jdbc_to_dsn(jdbc_url)

    def write(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Écrit toutes les lignes et retourne leur nombre.

        La connexion est ouverte ici, et non au constructeur : un job de
        streaming écrit un batch toutes les minutes, et garder une connexion
        PostgreSQL ouverte en permanence entre deux batches la ferait expirer
        silencieusement par le serveur — le `idle_session_timeout` du
        conteneur vaut quelques minutes.
        """
        try:
            import psycopg2
        except ImportError as exc:  # pragma: no cover - dependance d'execution
            raise RuntimeError(
                "psycopg2 absent : le sink PostgreSQL ne peut pas s'executer. "
                "Verifier streaming/requirements.txt."
            ) from exc

        written = 0
        connection = psycopg2.connect(dsn=self.dsn, **self.properties)
        try:
            connection.autocommit = False
            cursor = connection.cursor()
            try:
                for batch in _chunks(rows, self.batch_size):
                    cursor.executemany(self.statement, batch)
                    connection.commit()
                    written += len(batch)
                if written:
                    LOGGER.info(
                        "PostgreSQL : %d ligne(s) ecrite(s) en %d transaction(s)",
                        written, -(-written // self.batch_size),
                    )
            except Exception:
                # Annulation explicite : sans elle, la transaction reste ouverte
                # et verrouille les lignes jusqu'à la fermeture de la connexion,
                # ce qui bloque le tableau de bord et les autres jobs.
                connection.rollback()
                raise
            finally:
                cursor.close()
        finally:
            connection.close()
        return written


def _jdbc_to_dsn(jdbc_url: str) -> str:
    """Convertit une URL JDBC PostgreSQL en DSN natif.

    :param jdbc_url: par exemple
        ``jdbc:postgresql://postgres:5432/cannery?reWriteBatchedInserts=true``
    :return: un DSN ``postgresql://utilisateur:motdepasse@hote:port/base``.

    Les paramètres JDBC sans équivalent (`reWriteBatchedInserts`) sont
    **supprimés** : ils ne significent rien pour psycopg2 et seraient
    interprets comme des parametres de session invalides.

    Le nom d'utilisateur et le mot de passe ne viennent **pas** de l'URL : ils
    sont transmis par `properties`. Les lire dans la chaîne de connexion
    obligerait à les encoder dans une URL, où un `@` ou un `/` dans le mot de
    passe casserait silencieusement l'analyse.

    Le prefixe retire est `jdbc:postgresql://` **en entier**. Ne retirer que
    `jdbc:` laisse `postgresql://` en tête de chaîne, et le découpage sur `/`
    isole alors `postgresql:` comme nom d'hôte :

        postgresql://postgresql://postgres:5432/cannery

    psycopg2 accepte cette chaine sans la refuser, se connecte a un hote
    appele `postgresql`, et echoue sur :

        OperationalError: could not translate host name "postgresql" to address

    Le message accuse un service inexistant alors que la base fonctionne : le
    defaut ne se voit qu'a l'execution, contre un conteneur.
    """
    prefix = "jdbc:postgresql://"
    if not jdbc_url.startswith(prefix):
        return jdbc_url

    remainder = jdbc_url[len(prefix):]
    without_query = remainder.split("?", 1)[0]
    without_query = without_query.split("#", 1)[0]
    host_part, _, database = without_query.partition("/")
    return f"postgresql://{host_part}/{database}" if database else f"postgresql://{host_part}"


def _chunks(rows: Iterable[Any], size: int) -> Iterator[Sequence[Any]]:
    """Découpe un itérable en tranches de taille `size`, sans le matérialiser.

    Matérialiser l'itérateur entier avant écriture annulerait le bénéfice de
    `toLocalIterator`, qui ne tient qu'une partition en mémoire. La découpe se
    fait donc par accumulation et la fonction ne conserve qu'une tranche à la
    fois.
    """
    chunk: list[Any] = []
    for row in rows:
        chunk.append(row)
        if len(chunk) >= size:
            yield chunk
            chunk = []
    if chunk:
        yield chunk


__all__ = ["PostgresBatchWriter"]
