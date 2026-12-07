"""Outils de vérification de la couche streaming.

Ce paquet regroupe les scripts exécutables **dans l'image Spark** et lancés par
la CI. Ils ne font pas partie du pipeline : ils vérifient que le pipeline
fonctionne.

* `selfcheck` — valide les schémas et l'importabilité des jobs.
* `pipeline_selftest` — exécute le pipeline Spark complet sur un jeu de données
  statique, sans Kafka ni MinIO.

Ils vivent dans le paquet plutôt que dans `tests/` parce qu'ils **requièrent
PySpark** : ils ne peuvent donc pas s'exécuter dans l'environnement de la CI
légère, seulement dans l'image où le moteur existe. C'est cette contrainte qui
justifie un poste de CI distinct.
"""
