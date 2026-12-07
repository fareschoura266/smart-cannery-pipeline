# Smart Cannery Pipeline

![Dashboard](docs/screenshot.png)

Pipeline de donnees temps reel pour une conserverie intelligente — de la telemetrie MQTT aux tableaux de bord operationnels.

---

## Architecture

```
[Simulateur] -> [Mosquitto MQTT] -> [Bridge MQTT->Kafka] -> [Kafka]
                                                             |
                                    +------------------------+------------------------+
                                    |                        |                        |
                              [Spark Cold Chain]        [Spark Autoclave]        [Spark OEE]
                              [Spark Vibration]         [MinIO (Parquet)]        [PostgreSQL]
```

- **Semaine 1** : Infrastructure (Zookeeper, Kafka, Mosquitto) + Bridge MQTT->Kafka + Simulateur
- **Semaine 2** : Traitement temps reel (Spark Structured Streaming) + MinIO + PostgreSQL + 4 jobs

---

## Etat du pipeline

### Tables PostgreSQL (schéma `cannery`)

| Table | Description | Lignes (approx) | Statut |
|-------|-------------|-----------------|--------|
| `realtime_cold_chain` | Aggregats 5 min temperature/humidite chambre froide | ~787 | ✅ Actif |
| `realtime_autoclave` | Aggregats 5 min temperature/pression autoclave | ~1 | ⚠️ Lent (watermark 15 min) |
| `realtime_oee` | TRS / OEE ligne de production | ~537 | ✅ Actif |
| `realtime_vibration` | Aggregats 5 min vibration machine | ~120/batch | ✅ Actif |
| `alerts_log` | Journal des alertes temps reel | ~33 389 | ✅ Actif |

### Interfaces web

| Outil | URL | Acces |
|-------|-----|-------|
| **pgAdmin** | http://localhost:5080 | admin@cannery.example / CanneryPg2026 |
| **MinIO Console** | http://localhost:9001 | canneryadmin / cannerysecret123 |
| **Spark Master UI** | http://localhost:8080 | — |
| **Spark Job Cold Chain** | http://localhost:4040 | — |
| **Spark Job Autoclave** | http://localhost:4041 | — |
| **Spark Job OEE** | http://localhost:4042 | — |
| **Spark Job Vibration** | http://localhost:4043 | — |

### Commandes de verification

```bash
# Compteurs de toutes les tables (nouveau)
make monitor

# Verification detaillee par table
make postgres-count-alerts    # Alertes par gravite
make postgres-count-oee       # Fenetres OEE par classification

# Logs des jobs
make spark-submit-logs        # Les 3 jobs (cold_chain, autoclave, oee)
make streaming-logs           # Infrastructure temps reel

# Kafka
make kafka-count              # Messages par topic
make kafka-consume-alerts     # Alertes en direct

# Estat du cluster
make spark-cluster-state      # Workers, coeurs, memoire
```

---

## Demarrage rapide

### Semaine 1 (infrastructure seulement)
```bash
make infra-up          # Zookeeper + Kafka + Mosquitto + topics
make bridge-docker-up  # Pont MQTT->Kafka
make sim-docker-up     # Simulateur de capteurs
make kafka-consume     # Verifier les messages
```

### Semaine 2 (pipeline complet)
```bash
make streaming-full    # Tout demarrer (infra + 4 jobs Spark)
make monitor           # Verifier les tables PostgreSQL
```

### Arret
```bash
make clean             # Arrete applicatifs, garde l'infrastructure
make clean-all         # Arrete tout et supprime les volumes
```

---

## Tests

```bash
make test              # Regles metier + formules TRS (sans Docker)
make test-spark        # Pipeline Spark complet (dans l'image)
make test-contract     # Coherence dictionnaire / code
```

---

## Structure du projet

```
.
├── docker-compose.yml          # Orchestration complete
├── Makefile                    # Commandes d'orchestration
├── ingestion/                  # Bridge MQTT -> Kafka
│   ├── Dockerfile
│   ├── mqtt_to_kafka.py
│   └── requirements.txt
├── simulator/                  # Simulateur de capteurs
├── streaming/                  # Jobs Spark Structured Streaming
│   ├── Dockerfile
│   ├── schemas.py              # Schemas du contrat de donnees
│   ├── alerts.py               # Moteur de regles d'alertes
│   ├── sources.py              # Lecture/parsing Kafka
│   ├── utils.py                # Ecriture MinIO/PostgreSQL
│   ├── entrypoint.sh
│   └── jobs/
│       ├── stream_cold_chain.py
│       ├── stream_autoclave.py
│       ├── stream_oee.py
│       └── stream_machine_vibration.py
├── mqtt/                       # Config Mosquitto
├── warehouse/                  # Schema PostgreSQL (init.sql)
├── tests/                      # Tests unitaires
├── scripts/                    # Scripts de verification
└── docs/                       # Documentation (dictionnaire de donnees)
```

---

## Variables d'environnement principales

| Variable | Defaut | Description |
|----------|--------|-------------|
| `SPARK_MASTER` | `local[2]` | Mode execution Spark (`local[2]` ou `spark://spark-master:7077`) |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Brokers Kafka |
| `MINIO_ENDPOINT` | `http://minio:9000` | Endpoint MinIO |
| `POSTGRES_HOST` | `postgres` | Host PostgreSQL |

Surchargeables via `.env` a la racine du projet.

---

## Contrat de donnees

Version **v1.0.0** — voit `docs/data_dictionary.md` pour le detail complet.

- 4 familles de capteurs : `cold_chain`, `autoclave`, `production_line`, `machine_vibration`
- Enveloppe commune : `schema_version`, `message_id`, `timestamp`, `sensor_type`, `sensor_id`, `location`, `payload`, `quality`
- Topics Kafka : `cannery.<type>` (ex: `cannery.cold_chain`)
- File morte : `cannery.dlq`
- Alertes : `cannery.alerts`

---

## Licence

Projet pedagogique — Smart Cannery Pipeline.

---

## Dashboard Cannery SmartPulse

Le dashboard Flask se trouve dans `dashboard_backend/` et est accessible sur `http://localhost:5050`.

### Authentification

Une page de login protege l'acces au dashboard :

- `GET /login` — page de connexion (design glassmorphism, 2 colonnes)
- `POST /api/login` — verification des identifiants + creation de session
- `GET /api/logout` — suppression de la session
- `GET /api/me` — infos utilisateur connecte (email, role, nom)

Comptes par défaut :

| Email | Mot de passe | Role |
|-------|-------------|------|
| `admin@cannery.com` | `admin123` | admin |
| `technicien@cannery.com` | `tech123` | technicien |
| `fares.choura@email.com` | `12345678` | admin |

Le role `technicien` masque les boutons "Acquitter" et "Maintenance effectuee" dans le dashboard.

### API Alertes (pagination)

`GET /api/alertes?limit=10&offset=0`

| Param | Default | Max | Description |
|-------|---------|-----|-------------|
| `limit` | 10 | 100 | Nombre d'alertes retournées |
| `offset` | 0 | — | Décalage pour la pagination |

Réponse :

```json
{
  "alertes": [...],
  "total": 121474,
  "limit": 10,
  "offset": 0,
  "has_more": true
}
```

Lancement du dashboard :

```bash
cd dashboard_backend
pip install -r requirements.txt
python app.py
# Puis ouvrir http://localhost:5050
```
