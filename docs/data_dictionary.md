# Dictionnaire de données — Smart Cannery Pipeline

**Version du schéma :** `1.0.0`
**Phase :** Semaine 1 — Fondations & Données
**Périmètre :** télémétrie brute émise par le simulateur, transportée par MQTT, réacheminée à l'identique vers Kafka.

---

## 1. Vue d'ensemble de l'architecture

```mermaid
flowchart LR
    SIM[Simulateur Python<br/>simulator/] -->|MQTT QoS1| MOSQ[(Mosquitto<br/>:1883)]
    MOSQ -->|cannery/#| BRIDGE[Bridge Ingestion<br/>ingestion/]
    BRIDGE -->|cannery.*| KAFKA[(Kafka<br/>:9092)]
    KAFKA -->|console consumer| CTRL[Contrôle / Analyse]
```

**Principe de contrat de données :** le bridge MQTT → Kafka est *transparent*. Il réémet la charge utile MQTT **octet pour octet identique** dans la valeur du record Kafka. Il n'ajoute, n'enlève et ne renomme aucun champ métier. La provenance est portée par les **en-têtes Kafka** (voir §5.3), jamais dans le corps du message. Conséquence : le dictionnaire de données ci-dessous est la source de vérité unique, valable pour le producteur (simulateur) comme pour tous les consommateurs en aval.

---

## 2. Conventions transverses

| Convention | Règle appliquée |
|---|---|
| **Horodatage** | Chaîne **ISO 8601 en UTC**, suffixe `Z`, précision **milliseconde** : `2026-09-30T15:23:26.123Z`. Jamais d'horodatage local, jamais d'entier epoch dans le corps du message. |
| **Encodage** | JSON UTF-8, sérialisé de façon compacte (séparateurs `,` et `:` sans espace), un objet par message. |
| **Encodage MQTT** | `application/json; charset=utf-8` (le pont fait désormais le `bytes.decode("utf-8")` à réception). |
| **Nombres** | `float` pour toute grandeur physique, `int` pour les compteurs. Aucun `NaN`/`Infinity` — JSON les interdit, une valeur manquante se déclare `null`. |
| **Booléens** | JSON natif `true`/`false`. |
| **Énumérations** | Chaînes `UPPER_SNAKE_CASE`, jamais de codes numériques : un topic mort est lisible sans dictionnaire. |
| **Noms de champs** | `snake_case` anglais (interopérabilité avec Spark/Trino/Avro). |
| **Unités** | Portées par la clé du champ lui-même (`temperature`, `pressure`, ...) et documentées dans ce dictionnaire. Pas de champ d'unité dans le JSON : cela dupliquerait l'information et créerait un risque de désynchronisation. |
| **Nullité** | Un capteur déconnecté cesse d'émettre (pas de message) plutôt que d'émettre des `null`. L'absence de donnée est un trou temporel, jamais un enregistrement vide. |
| **Clé de partition Kafka** | `sensor_id` (voir §5.3) : tous les messages d'un même capteur physique sont ordonnés dans une même partition. |

### 2.1 Plages de valeurs — tableau récapitulatif

Plage **saine** = ensemble des valeurs pour lesquelles le producteur publie `quality.status = "OK"`. Elle est définie par les seuils ci-contre, **et non par une enveloppe choisie a priori** : c'est le seul découpage qu'un consommateur puisse reproduire à l'identique.
Plage **physique** = bornes de mesure du capteur, au-delà desquelles la valeur n'est plus credible.

> **Attention, `machine_vibration.frequency`.** Sa plage saine est la plage de **régime sain**, où le pic spectral dominant est la fréquence d'arbre (~24,67 Hz). En sortir n'est **jamais** une anomalie de mesure : c'est toujours la signature d'une cause codée, et le `anomaly_code` correspondant est le seul signal sur lequel s'appuyer. Voir §4.4 pour les trois régimes et leurs fréquences.

| Champ | Unité | Plage saine (`OK`) | Plage physique | Seuil WARNING | Seuil CRITICAL |
|---|---|---|---|---|---|
| `cold_chain.temperature` | °C | ≤ -18.0 (consigne -20,0 ± 0,5) | -28.0 … -5.0 | > -18.0 | > -15.0 |
| `cold_chain.humidity` | %HR | 40.0 … 85.0 (consigne 75,0) | 40.0 … 99.0 | > 85.0 | > 92.0 |
| `autoclave.temperature` | °C | selon la phase : ambiante (~21) au repos, palier 115.0 … 135.0 | 5.0 … 140.0 | < 115.0 (en `STERILIZING`) | > 135.0 |
| `autoclave.pressure` | bar abs. | selon la phase : ~1.013 au repos, palier 2.50 … 3.60 | 0.50 … 4.00 | < 2.50 (en `STERILIZING`) | > 3.60 |
| `production_line.units_processed` | unités | ≥ 0, monotone ↑ | 0 … 2 147 483 647 | — (contrôle de monotonie) | — |
| `production_line.defective_units` | unités | ≥ 0, monotone ↑, taux fenêtre ≤ 5 % | 0 … 2 147 483 647 | taux fenêtre > 5 % | taux fenêtre > 10 % |
| `production_line.machine_status` | enum | `RUNNING`, `CLEANING`, `MAINTENANCE` (arrêts **planifiés**) | 5 valeurs | `IDLE` | `FAULT` |
| `machine_vibration.vibration_amplitude` | mm/s RMS | 0.0 … 2.8 | 0.0 … 11.0 | > 2.8 (ISO 10816-3 zone C) | > 4.5 (zone D) |
| `machine_vibration.frequency` | Hz | pic d'arbre, ~24.67 | 5.0 … 200.0 | — (toujours porté par un `anomaly_code`) | — |
| `machine_vibration.temperature` | °C | 5.0 … 75.0 (consigne 45,0) | 5.0 … 120.0 | > 75.0 | > 95.0 |

**Deux précisions sur ce tableau :**

- **Aucun seuil de déviation basse n'est évalué sur `cold_chain.humidity`.** Une chambre très sèche est un risque réel (dessiccation, marquage illisible), mais le simulateur n'évalue pas cette branche : une valeur < 60 %HR reste `OK`. C'est une lacune assumée, à combler en Semaine 2 ; tant qu'elle n'est pas codée, un consommateur ne doit pas en déduire un seuil.
- **Le taux de rebut surveillé est un taux de fenêtre glissante, pas un taux cumulé.** Le taux cumulé (`defective_units / units_processed`) est un rendement sur toute la vie de la ligne : sur 1,28 M de boîtes, une rafale de plusieurs dizaines de boîtes ne le déplace que de quelques millièmes de point, et aucun seuil ne serait jamais franchi. Le producteur évalue donc le taux sur les **100 dernières unités produites** (`defect_rate_window_units`), ce que le contrôle statistique appelle une carte p. Le taux cumulé reste disponible dans les payloads pour le rendement de lot ; seul le taux de fenêtre pilote `quality.status`.

---

## 3. Enveloppe commune (tous types de capteurs)

Chaque message, quel que soit le capteur, est un objet JSON portant les 8 champs suivants. Le bloc `payload` porte la grandeur propre au capteur.

> **Portée exacte de la validation d'ingestion.** Le pont `ingestion/mqtt_to_kafka.py` contrôle la **présence** des 8 champs, le type de `payload` et de `quality`, l'appartenance de `quality.status` à `{OK, WARNING, CRITICAL}`, le type booléen de `quality.anomaly`, la reconnaissance de `sensor_type`, et le fait que `sensor_id` soit une chaîne non vide. Les autres contraintes de ce tableau (format UUID de `message_id`, expression régulière de `sensor_id`, format de `timestamp`, longueurs de chaîne, sémantique de `schema_version`) sont des **règles de contrat** : elles s'imposent au producteur, mais le pont ne les vérifie pas encore. Un consommateur qui doit les faire respecter doit les réimplémenter — voir §6.4.

```json
{
  "schema_version": "1.0.0",
  "message_id": "b6f1c0a4-7d2e-4f3a-9c58-1e0a2b7d4c11",
  "timestamp": "2026-09-30T15:23:26.123Z",
  "sensor_type": "cold_chain",
  "sensor_id": "CC-CHAMBER-01",
  "location": "Batiment A - Chambre froide 1 (surgeles)",
  "payload": { "temperature": -19.87, "humidity": 74.31 },
  "quality": {
    "status": "OK",
    "anomaly": false,
    "anomaly_code": null
  }
}
```

| Champ | Type | Plage / Format | Description métier |
|---|---|---|---|
| `schema_version` | `string` | Sémantique `MAJEUR.MINEUR.PATCH`, ex. `"1.0.0"` | Version du dictionnaire de données décrivant ce message. Permet aux consommateurs de rejeter les changements incompatibles et de router vers la bonne branche de parsing. Incrémenter `MINEUR` pour tout ajout de champ optionnel, `MAJEUR` pour suppression ou changement de sens. |
| `message_id` | `string` (UUIDv4) | 36 caractères, `xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx` | Identifiant unique et non réutilisable du message. Sert à l'idempotence de l'ingestion (déduplication bout-en-bout en cas d'at-least-once MQTT) et au traçage bout-en-bout d'un produit de la ligne jusqu'à l'entrepôt. |
| `timestamp` | `string` | ISO 8601 UTC, ms, suffixe `Z` | **Horodatage de mesure**, capturé au moment où le capteur a produit la valeur — pas l'heure d'émission réseau. C'est cette horloge qui sert au calcul des fenêtre analytiques (OEE, excursions de température) ; l'heure d'arrivée est portée par l'en-tête Kafka `bridge-timestamp`. |
| `sensor_type` | `string` (enum) | `cold_chain` \| `autoclave` \| `production_line` \| `machine_vibration` | Discriminant du type de capteur. Autorise le routage direct vers un topic Kafka et une table de référence en entrepôt. |
| `sensor_id` | `string` | 1 … 64 caractères, `[A-Z0-9\-_]+` | Identifiant physique et traçable de l'équipement (asset tag). Clé de partition Kafka. Condition d'unicité : (site, `sensor_id`). Ne jamais réutiliser un `sensor_id` après le démantèlement d'un équipement. |
| `location` | `string` | 1 … 128 caractères | Localisation physique dans le site (site + zone + ligne). Permet le filtrage géographique et le rattachement d'un incident à un périmètre. Valeur émise par le producteur : `Batiment A - Chambre froide 1 (surgeles)`. |
| `payload` | `object` | Voir §4 | Grandeurs métier spécifiques au capteur. Le contenu est gelé par `sensor_type`. |
| `quality.status` | `string` (enum) | `OK` \| `WARNING` \| `CRITICAL` | Verdict analytique calculé **par le producteur** au moment de la mesure, selon les seuils du §2.1. `OK` = conforme, `WARNING` = dérive ou déviation à surveiller, `CRITICAL` = dépassement de seuil, action requise. Centraliser le verdict chez le producteur garantit que l'alerte ne dépende jamais d'un consommateur en retard ou absent. |
| `quality.anomaly` | `boolean` | `true` \| `false` | `true` uniquement lorsque le message **résulte d'une anomalie injectée ou détectée** par le capteur (panne simulée, fuite, dérive de palier, défect en rafale…). Permet de jouer les scénarios d'incident en rejeu et d'étiqueter les jeux de données ML. |
| `quality.anomaly_code` | `string` \| `null` | Code `UPPER_SNAKE_CASE` du §4 de chaque capteur | Code machine de l'anomalie. `null` quand `anomaly = false`. C'est le code que les règles d'alerte (Semaine 3) doivent matcher, jamais le champ `status` seul. |

---

## 4. Types de capteurs

### 4.1 `cold_chain` — Chambre froide (conservation)

**Équipement :** chambre froide positive/négative, groupe froid, porte, circuit de dégivrage.
**Topic MQTT :** `cannery/cold_chain` — **Topic Kafka :** `cannery.cold_chain`
**Intérêt métier :** conformité de la chaîne du froid. Toute excursion non maîtrisée entraîne un rappel produit ; l'empreinte d'excursion (durée cumulée hors consigne) est un indicateur qualité contractuel.

```json
{
  "schema_version": "1.0.0",
  "message_id": "0b1f7a52-3c8d-4e91-a5f6-0d3e91b7c842",
  "timestamp": "2026-09-30T15:23:26.118Z",
  "sensor_type": "cold_chain",
  "sensor_id": "CC-CHAMBER-01",
  "location": "Batiment A - Chambre froide 1 (surgeles)",
  "payload": {
    "temperature": -19.87,
    "humidity": 74.31
  },
  "quality": { "status": "OK", "anomaly": false, "anomaly_code": null }
}
```

| Champ | Type | Unité | Plage saine | Plage physique | Description métier |
|---|---|---|---|---|---|
| `temperature` | `float` | °C | ≤ -18.0 | -28.0 … -5.0 | Température de l'air à l'emplacement du capteur. La consigne de stockage des produits surgelés est fixée par la réglementation sanitaire ; le simulateur travaille autour de **-20 °C**, avec un bruit de mesure de 0,12 °C et un gain de régulation de 0,04. Une valeur > -15 °C signifie que la chaîne du froid est rompue et que la marchandise est déclassée. La résolution de la sonde Pt100 est de 0.01 °C, d'où l'arrondi à 2 décimales. |
| `humidity` | `float` | %HR | 40.0 … 85.0 | 40.0 … 99.0 | Humidité relative de l'air. > 85 % : condensation sur le produit et sur les parois, risque de perte d'intégrité des emballages et de développement microbiologique. La mesure est corrélée à la température : le simulateur fait varier l'humidité par bruit autour d'une consigne de 75 %HR, et l'ouverture de porte produit une hausse nette des deux grandeurs. |

**Physique simulée :** marche aléatoire à **moyenne stationnaire** (processus d'Ornstein-Uhlenbeck discret) vers la consigne — c'est le comportement réel d'une chambre froide, où le groupe froid corrige en boucle de régulation et où la température ne dérive pas indéfiniment. Trois événements décrivent la réalité de l'exploitation :

1. **Ouverture de porte** (`door_open`) — la température monte par paliers pendant l'ouverture, l'humidité grimpe nettement (air chaud et humide de l'atelier), puis les deux reviennent à la consigne.
2. **Dégivrage** (`defrost_cycle`) — cycle périodique, montée rapide de température jusqu'à ~-8 °C sans que ce soit une panne ; le simulateur le marque `WARNING` et non `CRITICAL`.
3. **Panne du groupe froid** (`compressor_failure`) — anomalie majeure : la température dérive continuellement vers le haut et franchit les seuils. L'épisode est **borné** (40 à 90 échantillons, soit 80 à 180 s à cadence nominale) puis le groupe redémarre et la chambre revient à sa consigne. Un état absorbant rendrait la chambre définitivement condamnée après le premier incident, et tous les échantillons suivants seraient identiques : la simulation deviendrait inexploitable pour l'entraînement d'un modèle de détection.

**Codes d'anomalie :** `COLD_CHAIN_TEMP_HIGH`, `COLD_CHAIN_TEMP_CRITICAL`, `COLD_CHAIN_HUMIDITY_HIGH`, `COLD_CHAIN_DOOR_OPEN`, `COLD_CHAIN_DEFROST_CYCLE`, `COLD_CHAIN_COMPRESSOR_FAILURE`.

---

### 4.2 `autoclave` — Stérilisation

**Équipement :** autoclave à vapeur (retort), cycle de stérilisation des conserves.
**Topic MQTT :** `cannery/autoclave` — **Topic Kafka :** `cannery.autoclave`
**Intérêt métier :** la stérilisation est le **point critique de contrôle (CCP)** de la sécurité alimentaire. Un couple temps/température non tenu invalide le lot entier. C'est le capteur le plus exigeant en fiabilité : l'état du cycle est une donnée de sécurité, pas de confort.

```json
{
  "schema_version": "1.0.0",
  "message_id": "5a2c9e17-4b83-4d60-9f21-6c8e0b3d5a94",
  "timestamp": "2026-09-30T15:23:26.121Z",
  "sensor_type": "autoclave",
  "sensor_id": "AC-AUTOCLAVE-01",
  "location": "Batiment B - Atelier sterilisation - Retort 1",
  "payload": {
    "temperature": 121.34,
    "pressure": 3.04,
    "cycle_status": "STERILIZING"
  },
  "quality": { "status": "OK", "anomaly": false, "anomaly_code": null }
}
```

| Champ | Type | Unité | Plage saine | Plage physique | Description métier |
|---|---|---|---|---|---|
| `temperature` | `float` | °C | ambiante ~21 au repos ; palier 115.0 … 135.0 | 5.0 … 140.0 | Température de la vapeur dans la cuve. La consigne de stérilisation industrielle des conserves est **121 °C** (palier F0 de référence 3 minutes pour les aliments à pression de vapeur). La valeur est mesurée par thermocouple type K, à l'emplacement du plus froid de la charge. Le simulateur la fait évoluer par paliers de phase (montée, palier, descente) et non par bruit autour d'une consigne, car la dynamique thermique d'un cycle est principalement **déterministe**. En phase `STERILIZING`, une valeur < 115 °C signifie que le temps de référence n'est pas tenu ; > 135 °C déclenche l'arrêt de sécurité. |
| `pressure` | `float` | **bar absolu** | ~1.013 au repos ; palier 2.50 … 3.60 | 0.50 … 4.00 | Pression de vapeur **absolue** (et non différentielle/manométrique) : c'est la convention des capteurs industriels de procédé et elle est non ambiguë. Valeurs de référence : **~1.013 bar** au repos (atmosphère), **~3.0 bar** en palier de stérilisation (soit ~2.0 bar de pression relative). Le simulateur déduit la pression de la température via la **loi de saturation de l'eau** (équation d'Antoine, deux jeux de coefficients 1–100 °C et 99–374 °C), plus la composante d'air retenue en cuve. Une pression qui décroît pendant le palier à 121 °C est le signe d'une **fuite** : c'est l'anomalie critique de cet équipement. |
| `cycle_status` | `string` (enum) | — | voir ci-dessous | 7 valeurs | État de la machine dans sa machine à états. Valeurs : `IDLE` (prêt, vapeur évacuée), `HEATING` (montée en température), `STERILIZING` (palier de maintien, c'est la phase qui compte), `COOLING` (refroidissement sous pression), `VENTING` (évacuation de la vapeur, retour à l'ambiante), `FAULT` (cycle interrompu, sécurité déclenchée), `MAINTENANCE` (consignation pour intervention). Les transitions sont exclusives : une seule valeur par message. |

**Machine à états simulée :**

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> HEATING : démarrage de cycle
    HEATING --> STERILIZING : température >= 121 °C
    HEATING --> FAULT : surchauffe / surpression
    STERILIZING --> COOLING : palier terminé
    STERILIZING --> FAULT : fuite de pression
    COOLING --> VENTING : température <= 60 °C
    VENTING --> IDLE : température <= 35 °C
    VENTING --> MAINTENANCE : fin de cycle planifié
    MAINTENANCE --> IDLE : intervention terminée
    FAULT --> IDLE : acquittement
```

**Codes d'anomalie :** `AUTOCLAVE_LEAK_PRESSURE_DROP`, `AUTOCLAVE_OVERTEMPERATURE`, `AUTOCLAVE_OVERPRESSURE`, `AUTOCLAVE_CYCLE_ABORTED`, `AUTOCLAVE_HOLD_UNDERRUN`.

> **Codes émis et codes de garde — à lire avant d'écrire une règle d'alerte.**
> Le catalogue d'événements du simulateur n'injecte que des **fuites** en palier. En conséquence, sur un flux amont, seuls deux de ces cinq codes apparaissent réellement :
>
> | Code | Émis par le simulateur ? | Nature |
> |---|---|---|
> | `AUTOCLAVE_LEAK_PRESSURE_DROP` | **Oui**, fréquent | Fuite d'étanchéité en palier, puis arrêt sur sécurité |
> | `AUTOCLAVE_CYCLE_ABORTED` | **Oui**, fréquent | Conséquence de l'arrêt sur sécurité ci-dessus |
> | `AUTOCLAVE_OVERTEMPERATURE` | Non | Garde de sécurité évaluée à chaque échantillon ; la régulation du chauffage bride la cuve à 121 °C, et aucun événement injecté ne la pousse au-delà de 135 °C |
> | `AUTOCLAVE_OVERPRESSURE` | Non | Garde de sécurité évaluée à chaque échantillon ; la pression, déduite de la température, plafonne autour de 3,05 bar en palier, sous le seuil de 3,60 bar |
> | `AUTOCLAVE_HOLD_UNDERRUN` | Non | Garde redondante : la seule cause qui fasse tomber le palier sous 115 °C / 2,50 bar est la fuite, déjà captée en amont par `AUTOCLAVE_LEAK_PRESSURE_DROP` |
>
> Les trois derniers ne sont pas pour autant du code mort : ce sont des **assertions de sécurité** évaluées sur chaque échantillon, qui protègent le point critique de contrôle si le modèle d'injection évolue ou si l'ordre des vérifications change. Un consommateur doit les traiter comme des erreurs de plus-value et non comme des valeurs attendues — lesurnaliser une alerte sur un code jamais émis revient à installer une alerte morte.

---

### 4.3 `production_line` — Ligne de mise en boîte

**Équipement :** ligne de mise en boîte / ensachage, peseuse, remplisseuse, sertisseuse.
**Topic MQTT :** `cannery/production_line` — **Topic Kafka :** `cannery.production_line`
**Intérêt métier :** **compteurs, pas mesures.** Ce sont des valeurs monotones croissantes. Toute non-monotonie d'un compteur est un défaut de données, jamais un fait industriel — la règle de qualité de la Semaine 2 (règle d'or) consiste à rejeter ou corriger un tel message.

```json
{
  "schema_version": "1.0.0",
  "message_id": "9c4e7a02-6d15-4b3e-8f70-1a2b3c4d5e6f",
  "timestamp": "2026-09-30T15:23:26.125Z",
  "sensor_type": "production_line",
  "sensor_id": "PL-LINE-01",
  "location": "Batiment C - Ligne de mise en boite 1",
  "payload": {
    "units_processed": 1284637,
    "defective_units": 15822,
    "machine_status": "RUNNING"
  },
  "quality": { "status": "OK", "anomaly": false, "anomaly_code": null }
}
```

| Champ | Type | Unité | Plage saine | Plage physique | Description métier |
|---|---|---|---|---|---|
| `units_processed` | `int` | unités | ≥ 0, **monotone croissante** | 0 … 2 147 483 647 | **Compteur cumulatif** de boîtes conformes produites depuis la mise en service du compteur (et non depuis le début de l'heure). Incrémenté du nombre de boîtes réellement produites durant l'intervalle d'échantillonnage. Ne jamais réinitialiser ni décrémenter : une remise à zéro doit se faire par un nouvel `sensor_id` ou un changement de `schema_version`, jamais silencieusement. `int32` signé, d'où la borne 2 147 483 647 (~82 mois à 3600 boîtes/h) ; au-delà, prévoir une bascule en `int64`. |
| `defective_units` | `int` | unités | ≥ 0, **monotone croissante** | 0 … 2 147 483 647 | **Compteur cumulatif** de boîtes rejetées (non conforme, hors tolérance de masse, tordue, etc.) sur la même période de référence. Le rendement cumulé se calcule en aval : `defective_units / units_processed`. Il ne doit jamais dépasser `units_processed` (inviolable) ni décroître. |
| `machine_status` | `string` (enum) | — | `RUNNING`, `CLEANING`, `MAINTENANCE` | 5 valeurs | État de la ligne. Valeurs : `RUNNING` (en production, cadence nominale), `IDLE` (à l'arrêt, en attente matière ou de consigne), `CLEANING` (rince-ligne CIP entre deux séries), `FAULT` (arrêt sur incident, appel maintenance), `MAINTENANCE` (consignation planifiée, ligne hors service). C'est la seule donnée d'état de ce capteur ; le calcul d'**OEE** (disponibilité × performance × qualité) se fait en Semaine 3 à partir de ce champ et des deux compteurs. |

> **Statuts planifiés ≠ anomalies.** `CLEANING` (rince-ligne CIP) et `MAINTENANCE` (consignation) sont des arrêts **prévus** : l'équipement fonctionne normalement, il est simplement indisponible. Le producteur les publie donc en `status = "OK"` avec `anomaly = false`. Seul `IDLE` (arrêt subi, en attente matière ou de consigne) est `WARNING`, et seul `FAULT` est `CRITICAL`. Confondre arrêt planifié et incident gonflerait artificiellement le taux d'alerte de la ligne. À ce jour, le simulateur n'émet pas `MAINTENANCE` pour cette famille : la valeur reste réservée au vocabulaire d'état.

**Codes d'anomalie :** `PRODUCTION_DEFECT_BURST` (rafale de rebuts), `PRODUCTION_MACHINE_FAULT`, `PRODUCTION_UNPLANNED_STOP`, `PRODUCTION_COUNTER_REGRESSION` (défaut de données, émis par la règle qualité amont, pas par le simulateur).

> Note de conception : le compteur `units_processed` n'avance que lorsque `machine_status = "RUNNING"`. C'est l'invariant qui permet de reconstruire l'**historique de production** sans information supplémentaire.
>
> Note de conception : la cadence est une cadence **moyenne**, pas un pas constant. Le producteur calcule une expectation réelle par échantillon (3600 boîtes/h ramenées à l'intervalle, modulées par un bruit de ±4 %), puis n'impute que sa part entière et reporte la fraction résiduelle à l'échantillon suivant. Sans ce report, l'arrondi absorberait entièrement la variation — le compteur avancerait de 2 à chaque échantillon, sans la moindre irrégularité — et, dès que l'intervalle d'échantillonnage descend sous la seconde, il **gèlerait** complètement. Le débit moyen reste exact à l'identique quelle que soit la fréquence d'échantillonnage.
>
> Le verdict de qualité sur les rebuts porte sur le **taux de la fenêtre glissante des 100 dernières unités produites** (§2.1), pas sur le taux cumulé. Une rafale est donc signalée `WARNING` dès son apparition (par son code) puis escaladée `CRITICAL` quand la fenêtre elle-même s'imprègne, ce qui reproduit la temporisation réelle d'une carte de contrôle.

> ⚠️ **Les compteurs ne sont monotones qu'à l'intérieur d'une session.** Le simulateur repart à chaque lancement des valeurs `initial_units_processed` / `initial_defective_units` du fichier de configuration, ce qui produit un **décrochement aux jointures de sessions** dans un topic Kafka de longue rétention. C'est un artefact du simulateur, pas un comportement industriel : sur une ligne réelle, le compteur vit dans l'automate ou la passerelle et ne repart jamais à zéro.
>
> Conséquence directe pour les consommateurs : une règle de monotonie §6.3 appliquée à l'échelle du topic échouera à chaque redémarrage du simulateur. Elle doit être évaluée **par fenêtre temporelle d'observation** (une session = une plage d'horodatages), ou être portada par le `message_id` d'une instance de producteur versionnée. C'est la traduction(stream) de l'invariance temporelle, et c'est exactement ce que le moteur de streaming de la Semaine 2 devra faire.

---

### 4.4 `machine_vibration` — Maintenance prédictive

**Équipement :** machine de conditionnement / groupe de pompage / convoyeur, Capteur accéléromètre ou vélocimètre piezo.
**Topic MQTT :** `cannery/machine_vibration` — **Topic Kafka :** `cannery.machine_vibration`
**Intérêt métier :** **maintenance prédictive**. L'objectif n'est pas de détecter une panne mais de **déclencher une intervention avant la casse**. L'ISO 10816-3 (évaluation par vitesse vibration RMS pour les machines de 15 kW à 300 kW) fournit la référence de seuils utilisée ici.

```json
{
  "schema_version": "1.0.0",
  "message_id": "e8b1d4c7-2a59-4f86-b0d3-7e6c5a4b3f21",
  "timestamp": "2026-09-30T15:23:26.131Z",
  "sensor_type": "machine_vibration",
  "sensor_id": "VIB-MOTEUR-LIGNE1",
  "location": "Batiment C - Conditionneur de la ligne 1",
  "payload": {
    "vibration_amplitude": 1.24,
    "frequency": 24.67,
    "temperature": 46.82
  },
  "quality": { "status": "OK", "anomaly": false, "anomaly_code": null }
}
```

| Champ | Type | Unité | Plage valide | Plage physique | Description métier |
|---|---|---|---|---|---|
| `vibration_amplitude` | `float` | mm/s RMS | 0.0 … 2.8 | 0.0 … 11.0 | **Vitesse de vibration RMS globale** de la machine sur bande 10 Hz – 10 kHz. Le simulateur travaille autour de **1.2 mm/s** (zone A ISO 10816-3, machine saine). Seuils : **2.8** entrée en zone C (redondance à programmer), **4.5** entrée en zone D (intervention immédiate). La valeur est fortement **auto-corrélée** dans le temps : c'est ce qui la rend prévisible. Arrondi à 2 décimales. |
| `frequency` | `float` | Hz | pic d'arbre, ~24.67 | 5.0 … 200.0 | **Fréquence dominante** (pic du spectre) de la signature vibratoire, et non la fréquence d'échantillonnage. La valeur est **toujours** le reflet d'une cause codée ; le producteur n'évalue aucun seuil de fréquence en propre, et `anomaly = false` si la fréquence est dans le régime de l'arbre. Les trois régimes simulés sont : **~24.67 Hz** en régime sain (rotation d'arbre, 1480 tr/min ÷ 60) ; **~79.2 Hz** en cas de dérive de roulement, où l'énergie spectrale migre progressivement vers la fréquence caractéristique de défaut (BPFO, rapport 3,2 × l'arbre) ; **~49.3 Hz** en cas de désalignement d'arbre, où apparaît un pic marqué au double de la fréquence d'arbre. La détection précoce repose sur ce déplacement, pas sur le niveau d'amplitude. |
| `temperature` | `float` | °C | 5.0 … 75.0 | 5.0 … 120.0 | Température du **roulement** (sonde de palier), et non de l'air ambiant. Valeur saine autour de **45 °C**. Seuils `WARNING` à 75 °C, `CRITICAL` à 95 °C — tous deux effectivement évalués par le producteur. En lubrification par graisse, un palier qui dépasse 80 °C dégrade le lubrifiant et réduit drastiquement la durée de vie : c'est le levier d'action le plus précoce, avant la vibration elle-même. |

**Physique simulée :** les trois grandeurs sont **corrélées**, ce qui est le point clé de ce capteur. L'injection d'une anomalie `bearing_degradation` applique simultanément :
- une **rampe** sur `vibration_amplitude` (de 1.2 vers > 4.5 mm/s),
- une **migration** de `frequency` vers le pic de défaut BPFO (~79.2 Hz),
- une **rampe** sur `temperature` du palier (de 45 °C vers > 95 °C),
et le `anomaly_code` passe à `VIBRATION_BEARING_DEGRADATION`. Un modèle de données qui décorrèle ces trois champs n'est pas exploitable pour la maintenance prédictive ; un modèle ML entraîné sur ces données décorrélées serait inapplicable en production.

L'escalade de la température du palier est graduée, et non binaire : le franchissement de **75 °C** produit `WARNING` avec le code `VIBRATION_BEARING_OVERHEAT`, et seul le dépassement de **95 °C** produit `CRITICAL` avec ce même code. C'est ce palier intermédiaire qui donne au consommateur un temps de réaction utile avant intervention.

**Codes d'anomalie :** `VIBRATION_BEARING_DEGRADATION`, `VIBRATION_IMBALANCE`, `VIBRATION_MISALIGNMENT`, `VIBRATION_BEARING_OVERHEAT`.

---

## 5. Transport

### 5.1 MQTT (Mosquitto)

| Élément | Valeur |
|---|---|
| Broker | `mosquitto:1883` (réseau Docker `cannery-net`) / `localhost:1883` (hôte) |
| Authentification | Aucune (`allow_anonymous true`) — **usage de développement uniquement** |
| QoS | `1` (au moins une fois) pour les deux modules |
| Topics publiés | `cannery/cold_chain`, `cannery/autoclave`, `cannery/production_line`, `cannery/machine_vibration` |
| Filtre souscrit par le pont | `cannery/#` |

### 5.2 Règle de correspondance topic MQTT → topic Kafka

```text
cannery/<sensor_type>   →   cannery.<sensor_type>
```

La transformation est mécanique : suppression du préfixe `cannery/`, remplacement de `/` par `.`, préfixage par `cannery.`. Chaque capteur a donc **son propre topic Kafka** (indépendance de consommation, parallélisme, et évolution d'un seul contrat sans casser les autres).

| Topic MQTT | Topic Kafka | Partitions |
|---|---|---|
| `cannery/cold_chain` | `cannery.cold_chain` | 3 |
| `cannery/autoclave` | `cannery.autoclave` | 3 |
| `cannery/production_line` | `cannery.production_line` | 6 |
| `cannery/machine_vibration` | `cannery.machine_vibration` | 6 |
| _(invalide)_ | `cannery.dlq` | 1 |

### 5.3 Record Kafka produit par le pont

```text
Clé    : <sensor_id>            (UTF-8)
Valeur : <payload MQTT brut, octet pour octet identique>
En-têtes :
    mqtt-topic        cannery/cold_chain
    mqtt-qos          1
    bridge            mqtt-to-kafka/1.0.0
    bridge-timestamp  2026-09-30T15:23:26.130Z
```

**Clé de partition = `sensor_id`** : l'ordre des messages d'un même capteur est garanti. C'est indispensable pour l'auto-corrélation de la vibration, la reconstruction d'un cycle d'autoclave, et le calcul de deltas de compteurs. Sans clé, le partitionneur round-robin casserait ces propriétés.

**Le pont est idempotent sur le transport** : la configuration `enable.idempotence=true` de librdkafka garantit l'absence de doublon au niveau du broker, mais ne supprime pas les doublons issus d'une reconnexion MQTT. La déduplication métier par `message_id` reste obligatoire en aval (Semaine 2).

---

## 6. Règles de qualité transverses

### 6.1 Contraintes structurelles

1. Un message = **un objet JSON unique** (pas de lot, pas de tableau).
2. Le champ `payload` contient **uniquement** les champs déclarés pour le `sensor_type` correspondant. Aucun champ additionnel, aucun champ imbriqué.
3. Les 8 champs d'enveloppe sont **obligatoires** sur tout message. Un message auquel il en manque au moins un est rejeté. Un champ surnuméraire, en revanche, n'est pas rejeté par le pont : il appartient au contrôle de schéma du consommateur (§6.4).
4. `sensor_type` ∈ {`cold_chain`, `autoclave`, `production_line`, `machine_vibration`}. Toute autre valeur → file morte `cannery.dlq`.

### 6.2 Messages invalides

Le pont rejette vers le topic `cannery.dlq` (avec, en clé, le topic d'origine) tout message :
- dont le `payload` est **vide** ;
- non décodable en UTF-8, ou JSON syntaxiquement invalide ;
- JSON valide mais qui n'est pas un objet ;
- auquel il manque au moins un des 8 champs d'enveloppe obligatoires ;
- dont `payload` ou `quality` n'est pas un objet ;
- dont le `quality.status` n'est pas `OK`, `WARNING` ou `CRITICAL`, ou dont `quality.anomaly` n'est pas un booléen ;
- dont le `sensor_type` n'est pas reconnu ;
- dont le `sensor_id` est absent, vide ou non textuel ;
- publié sur un topic qui ne commence pas par `cannery/` et n'a donc aucune correspondance Kafka.

Le motif de rejet voyage dans l'en-tête Kafka `rejected-reason` du message de file morte : `make kafka-consume-dlq` est le moyen de l'exploiter.

Un message rejeté est **signalé mais jamais bloquant** : l'ingestion ne doit pas s'arrêter sur une donnée corrompue.

### 6.3 Règles métier de cohérence (applicables dès la Semaine 2)

| Règle | Condition de rejet |
|---|---|
| Compteur monotone | `units_processed` ou `defective_units` ≤ valeur précédente du même `sensor_id`, **à l'intérieur d'une même session de production** (voir l'avertissement §4.3 sur les jointures de sessions) |
| Cohérence des rebuts | `defective_units > units_processed` |
| Isolation de l'enveloppe | `payload.sensor_id ≠ sensor_id` (interdit d'identifier un capteur dans le payload : la source de vérité est l'enveloppe) |
| Cohérence de phase | `cycle_status = STERILIZING` avec `temperature < 115` ou `pressure < 2.5` |

### 6.4 Contrôles non appliqués par le pont d'ingestion

Le pont valide la **forme** de l'enveloppe (§6.2), pas le respect de toutes les contraintes du §3. Les contrôles suivants sont exigés par le contrat mais **relèvent du consommateur** ; tant qu'ils ne sont pas implémentés quelque part dans la chaîne, ils ne sont garantis nulle part :

| Contrôle | Statut actuel |
|---|---|
| Format UUID v4 de `message_id` | Non appliqué — déduplication aval sur le champ, sans garantie de forme |
| Expression régulière `[A-Z0-9\-_]+` et longueur ≤ 64 de `sensor_id` | Non appliqué — le pont exige seulement une chaîne non vide |
| Format ISO 8601 UTC milliseconde de `timestamp` | Non appliqué — le pont ne relit pas le champ |
| Longueur ≤ 128 de `location` | Non appliqué |
| Format sémantique `MAJEUR.MINEUR.PATCH` de `schema_version` | Non appliqué |
| Absence de champ surnuméraire dans `payload` | Non appliqué — §6.1 l'exige, le pont ne le contrôle pas |
| Cohérence `anomaly_code` non nul ⟺ `anomaly = true` | Non appliqué |

Ces contrôles sont de deux ordres. Les **contraintes de forme** (UUID, expression régulière, ISO 8601) se vérifient sans état et sont de loin les moins coûteuses : elles sont prioritaires. Les **règles de monotonie** (§6.3) exigent de connaître la valeur précédente du même `sensor_id` et ne sont donc pas vérifiables message par message : elles supposent un état, et relèvent du moteur de streaming (Semaine 2) plutôt que du pont.

---

## 7. Cycle de vie d'un message

```mermaid
sequenceDiagram
    participant S as Simulateur
    participant M as Mosquitto
    participant B as Bridge
    participant K as Kafka

    S->>S: sample() → payload + évaluation qualité
    S->>S: horodatage ISO 8601 UTC (ms)
    S->>M: PUBLISH cannery/cold_chain QoS1
    Note over S,M: retain=false
    M-->>S: PUBACK
    M->>B: message reçu (QApplication/QoS1)
    B->>B: validation (§6.2)
    alt message invalide
        B->>K: cannery.dlq
    else message valide
        B->>K: cannery.cold_chain (clé = sensor_id)
    end
    B->>B: compteur "reemis"++
```

**Horloge et latence :** `timestamp` (mesure) < `bridge-timestamp` (réception par le pont) < heure d'écriture Kafka. Le delta entre les deux est le **latent d'ingestion**, indicateur opérationnel à surveiller dès la Semaine 1.

---

## 8. Exemple complet multi-capteurs (une seconde d'acquisition)

```json
{"schema_version":"1.0.0","message_id":"0b1f7a52-3c8d-4e91-a5f6-0d3e91b7c842","timestamp":"2026-09-30T15:23:26.118Z","sensor_type":"cold_chain","sensor_id":"CC-CHAMBER-01","location":"Batiment A - Chambre froide 1 (surgeles)","payload":{"temperature":-19.87,"humidity":74.31},"quality":{"status":"OK","anomaly":false,"anomaly_code":null}}
{"schema_version":"1.0.0","message_id":"5a2c9e17-4b83-4d60-9f21-6c8e0b3d5a94","timestamp":"2026-09-30T15:23:26.121Z","sensor_type":"autoclave","sensor_id":"AC-AUTOCLAVE-01","location":"Batiment B - Atelier sterilisation - Retort 1","payload":{"temperature":121.34,"pressure":3.04,"cycle_status":"STERILIZING"},"quality":{"status":"OK","anomaly":false,"anomaly_code":null}}
{"schema_version":"1.0.0","message_id":"9c4e7a02-6d15-4b3e-8f70-1a2b3c4d5e6f","timestamp":"2026-09-30T15:23:26.125Z","sensor_type":"production_line","sensor_id":"PL-LINE-01","location":"Batiment C - Ligne de mise en boite 1","payload":{"units_processed":1284637,"defective_units":15822,"machine_status":"RUNNING"},"quality":{"status":"OK","anomaly":false,"anomaly_code":null}}
{"schema_version":"1.0.0","message_id":"e8b1d4c7-2a59-4f86-b0d3-7e6c5a4b3f21","timestamp":"2026-09-30T15:23:26.131Z","sensor_type":"machine_vibration","sensor_id":"VIB-MOTEUR-LIGNE1","location":"Batiment C - Conditionneur de la ligne 1","payload":{"vibration_amplitude":1.24,"frequency":24.67,"temperature":46.82},"quality":{"status":"OK","anomaly":false,"anomaly_code":null}}
```
