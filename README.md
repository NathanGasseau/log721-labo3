# log721-labo3

LOG721 — Labo 3 : traitement par flux en temps réel des positions d'autobus de la STM (GTFS-RT) avec Apache Flink 1.20 (Java 17), Redis et MQTT.

## Architecture du pipeline (DAG)

```
FileSource → Decode → Split → Extract ─┬─→ Redis (historique des positions)
                                       └─→ keyBy(vehicleId) → Détection d'arrêt → MQTT alerts/<vehicleId>
```

| Opérateur | Rôle | État |
|---|---|---|
| FileSource | Lit un fichier `.bin` toutes les `INTERVAL_MS` ms, en ordre chronologique | ✅ |
| Decode | Protobuf → JSON (`FeedMessage.parseFrom` + `JsonFormat`) | ✅ |
| Split | 1 trace → 1 tuple par véhicule (≈ 500), via Jackson | ✅ |
| Extract | `{timestamp, vehicleId, lat, lon}` | à faire |
| Redis / Alertes MQTT | Branches de sortie | à faire |

## Structure

```
.
├── docker-compose.yml        # Cluster Flink (jobmanager + taskmanager)
├── .env.example              # Paramètres (INTERVAL_MS, GTFS_DATA_DIR)
├── data/                     # Données GTFS-RT (non versionnées)
└── pipeline/                 # Job Flink (Maven)
    ├── Dockerfile            # Build Maven → image Flink avec notre jar
    ├── pom.xml
    └── src/main/java/ca/etsmtl/log721/labo3/
        ├── PipelineJob.java          # Point d'entrée, construction du DAG
        ├── JobConfig.java            # Paramètres (arguments > variables d'env > défauts)
        ├── model/RawTrace.java       # Trace brute {timestamp, fichier, payload protobuf}
        ├── model/DecodedTrace.java   # Trace décodée {timestamp, json}
        ├── model/VehicleEntity.java  # Un véhicule {timestamp, json de l'entité}
        ├── source/GtfsTraceFileSource.java   # Opérateur FileSource
        ├── operators/DecodeFunction.java     # Opérateur Decode
        └── operators/SplitFunction.java      # Opérateur Split
```

## Lancer

Prérequis : Docker Desktop. Les données doivent être dans `data/gtfs_data/` (voir `data/README.md`).

```bash
cp .env.example .env              # optionnel, pour changer l'intervalle
docker compose up --build
docker compose logs -f taskmanager   # dans un autre terminal : sortie console du pipeline
```

- Interface Flink : http://localhost:8081
- Intervalle rapide pour la démo : `INTERVAL_MS=200` dans `.env`, puis `docker compose up --build` (les conteneurs sont recréés).
- Arrêter : `docker compose down`

Sortie attendue dans les logs du taskmanager :

```powershell
docker compose logs -f taskmanager | Select-String "Split :"   # résumé : une ligne par trace
docker compose logs -f taskmanager | Select-String "Split>"    # détail : une ligne par véhicule
```

```
Split : trace 1742156037 → 505 véhicules
Split> VehicleEntity{timestamp=1742156037, json={"id":"39075","vehicle":{"trip":{...},"position":{"latitude":45.655834,...
```

Structure d'une entité véhicule dans le JSON (environ 500 par trace) :

```json
{
  "id": "39075",
  "vehicle": {
    "trip": { "tripId": "281530821", "routeId": "43", ... },
    "position": { "latitude": 45.655834, "longitude": -73.569824, "bearing": 234.0, "speed": 15.00012 },
    "timestamp": "1742156021",
    "vehicle": { "id": "39075" },
    ...
  }
}
```

## Lancer sans Docker (IntelliJ)

Classe principale `ca.etsmtl.log721.labo3.PipelineJob`, arguments : `--data-dir ../data/gtfs_data --interval-ms 1000`.
Dans la configuration d'exécution, cocher **« Add dependencies with "provided" scope to classpath »** (Flink est en scope `provided`).
