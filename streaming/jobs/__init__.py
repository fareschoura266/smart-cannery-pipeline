"""Jobs Structured Streaming du Smart Cannery Pipeline (Semaine 2).

Chaque module de ce paquet est un point d'entrée autonome : il s'exécute par
`spark-submit` et ne reçoit d'autres arguments que ceux de sa ligne de commande.

Un fichier par capteur, et non un job paramétré, est un choix de lisibilité.
Chaque capteur a des règles, des fenêtres et des destinations différentes ; les
réunir derrière une table de configuration produirait un job dont le graphe
d'exécution dépend de la valeur d'un paramètre, donc impossible à lire sans
l'exécuter. Trois fichiers de deux cents lignes valent mieux qu'un de six cents
dont on ne sait pas ce qu'il fait.
"""
