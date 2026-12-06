# Smart Parking: Real-time Big Data Analytics

A real-time Big Data pipeline that tracks parking space availability and analyzes parking demand using **Kafka, NiFi, Spark Structured Streaming and MongoDB**.

## Project Description

The system tracks parking space availability in real time using sensor-style events: occupied/free spaces, entry/exit times, and stay duration for every parking spot. The analytics answer five questions:

1. How many spaces are free and how many are occupied?
2. At what times of day is parking demand highest (peak hours)?
3. Which parking sections do drivers rarely use?
4. How long do cars typically stay in each section?
5. How many cars enter and leave during each hour?

## Architecture

```text
CSV Dataset (data/raw/parking_events.csv)
  -> Python Producer (host)       -> Kafka topic: parking.raw
  -> Apache NiFi (ETL)            -> Kafka topic: parking.clean
  -> Spark Structured Streaming   -> analytics -> MongoDB
  -> Streamlit dashboard          (reads MongoDB)
```

| Step | Tool | What happens |
|---|---|---|
| 1 | Python producer | Reads the CSV and publishes every row as JSON (raw strings) to `parking.raw` |
| 2 | Kafka | Buffers the raw and the clean streams (`parking.raw`, `parking.clean`) |
| 3 | NiFi | Consumes `parking.raw`, cleans and type-converts, publishes to `parking.clean` |
| 4 | Spark Structured Streaming | Consumes `parking.clean`, processes each micro-batch |
| 5 | MongoDB | Stores the cleaned events and the analytics results |
| 6 | Streamlit | Displays the analytics |

## Team Responsibilities

| Member(s) | Part | Where the work lives |
|---|---|---|
| Alaa + Abdullah | Producer: read `parking_events.csv`, send records to `parking.raw`; Database: MongoDB setup and collections; Dashboard: Streamlit app | `producer/`, `dashboard/`, MongoDB in `docker-compose.yml` |
| Arwa + Mohamed | NiFi: consume `parking.raw`, clean/transform, publish `parking.clean` | `nifi/` (exported flow) |
| Shrouk | Spark Structured Streaming: read `parking.clean`, build DataFrames | `spark_mongo/` |
| Ali | Spark analytics: free/occupied, peak hours, rarely used sections, typical duration, entries/exits per hour | `spark_mongo/` |

## Project Structure

```text
data/raw/parking_events.csv   source dataset (5,000 rows, intentionally dirty)
producer/producer.py          Kafka producer
nifi/Parking_ETL.json         exported NiFi flow (NiFi 2.13.0)
spark_mongo/streaming.py      Spark Structured Streaming job (Kafka -> foreachBatch)
spark_mongo/analytics.py      cleaning, de-duplication and all analytics
spark_mongo/Dockerfile        Spark 4.0.2 image with pymongo
spark_mongo/mongo_smoke.py    MongoDB connectivity test
dashboard/app.py              Streamlit dashboard
docker-compose.yml            Kafka, MongoDB, NiFi, Spark
.env.example                  template for credentials
```

## Dataset

File: `data/raw/parking_events.csv`

| Column | Type | Notes |
|---|---|---|
| `Timestamp` | datetime | snapshot time |
| `Parking_Spot_ID` | int | 1-50, not unique alone |
| `Parking_Lot_Section` | string | Zone A / B / C / D |
| `Occupancy_Status` | string | Occupied / Vacant |
| `Parking_Duration` | int | 0-10 (stay duration in hours) |
| `Entry_Time` | int | hour of day, 0-23 |
| `Exit_Time` | int | hour of day, 0-23; can be smaller than `Entry_Time` (overnight stay) |

- 5,000 rows, 7 columns.
- The data is intentionally **dirty** (about 4% bad rows): missing values, mixed timestamp formats (`05-01-2021 10:00`, `2021/01/05 10:00:00`, `unknown`), inconsistent casing and whitespace in section and status, invalid sections (`Lot 7`, `Zone Z`, `Unknown`), invalid status (`Broken`, `Unknown`), negative or non-numeric numbers, and duplicates.
- Each row is a snapshot of a parking spot, not an entry/exit event.
- Use (`Parking_Lot_Section`, `Parking_Spot_ID`) as the composite spot identifier.
- Vacant rows have `Parking_Duration = 0` and `Entry_Time = Exit_Time`; they are not cars.
- `Exit_Time < Entry_Time` is valid (overnight stay); do not drop those rows.

## ETL (NiFi)

Flow: `parking.raw` -> ConsumeKafka -> UpdateRecord -> EvaluateJsonPath -> DetectDuplicate -> QueryRecord -> PublishKafka -> `parking.clean`

Cleaning rules (details in `nifi/README.md`):

- Trim whitespace in section and status; normalize section casing (`zone b` -> `Zone B`) and status (`OCCUPIED` -> `Occupied`).
- Drop rows with an invalid or empty timestamp, section not in Zone A-D, status not Occupied/Vacant, `Parking_Spot_ID <= 0`, negative duration, or entry/exit hour outside 0-23.
- Normalize timestamps to ISO-8601 UTC with milliseconds.
- Duplicate records (same timestamp + section + spot) are routed to `/tmp/nifi-duplicates`.
- Records that fail processing (for example `abc` in a numeric field) are routed to `/tmp/nifi-failures`.

## Spark Analytics

`streaming.py` reads `parking.clean` from Kafka, parses the JSON with a fixed schema and calls `analyze_parking` for every micro-batch (`foreachBatch`). For each batch `analytics.py`:

1. Cleans and types the data again (`clean_batch`) and removes duplicates.
2. Appends only new events to `parking_status` (`left_anti` join against what is already stored).
3. Reads the full history back from MongoDB and recomputes all analytics collections (`overwrite` mode).

| # | Question | Collection | How it is computed |
|---|---|---|---|
| 1 | Free vs occupied spaces | `parking_analytics` | Latest reading per spot per (date, hour) using a window `row_number`; then counts occupied/vacant and `Occupancy_Pct` per (date, hour) |
| 2 | Peak hours | `peak_hours_analytics` | Occupied spots per (date, hour); the dashboard sums them by hour of day across all dates to find the busiest hour |
| 3 | Rarely used sections | `section_analytics` | Occupancy % per section; `Rare_Usage_Rank` (1 = least used) |
| 4 | Typical stay duration | `section_analytics` | `Avg_Duration` of occupied records per section |
| 5 | Cars entering / leaving per hour | `traffic_analytics` | Occupied sessions only (`Parking_Duration > 0`), counted by `Entry_Time` (entered) and `Exit_Time` (exited), full-joined on (date, hour) |

Spark transformations used: narrow (`select`, `filter`, `withColumn`, `drop`, `fillna`) and wide (`groupBy().agg()`, `dropDuplicates`, `join`, `Window` functions).

## MongoDB Collections (database `smart_parking`)

| Collection | Fields |
|---|---|
| `parking_status` | `Timestamp`, `Parking_Spot_ID`, `Parking_Lot_Section`, `Occupancy_Status`, `Parking_Duration`, `Entry_Time`, `Exit_Time` (cleaned events) |
| `parking_analytics` | `Date`, `Hour`, `Total_Spots`, `Occupied_Spots`, `Vacant_Spots`, `Occupancy_Pct`, `Updated_At` |
| `peak_hours_analytics` | `Date`, `Hour`, `Occupied_Spot_Readings`, `Updated_At` |
| `section_analytics` | `Section`, `Occupied`, `Vacant`, `Occupancy_Pct`, `Avg_Duration`, `Rare_Usage_Rank`, `Updated_At` |
| `traffic_analytics` | `Date`, `Hour`, `Cars_Entered`, `Cars_Exited`, `Updated_At` |

## Requirements (Windows)

1. Virtualization enabled.
2. WSL2 installed and enabled.
3. Docker Desktop using the WSL2 backend.
4. Git installed.
5. Python 3 (for the producer and the dashboard).
6. 16 GB RAM recommended.

## Quick Start

Clone the repository:

```powershell
git clone https://github.com/mohamed1-0/Smart_Parking.git
cd Smart_Parking
```

> The folder name you clone into sets the Compose project name (it prefixes the Docker volumes). Keep the same folder name across machines.

Configure environment variables:

```powershell
Copy-Item .env.example .env
```

> **Do not commit `.env`.** Each member copies `.env.example` and uses local credentials. Never paste the output of `docker compose config` into chat or issues because it prints the passwords. The passwords in `.env.example` are throwaway values for local use only.

Start the infrastructure:

```powershell
docker compose up -d
docker compose ps -a
```

Wait until Kafka and MongoDB report healthy. `kafka-init` is a one-shot container and is expected to show `Exited (0)`.

### Run the pipeline

1. **NiFi:** open `https://localhost:8443/nifi` (accept the certificate warning, log in with the user/password from `.env`), import `nifi/Parking_ETL.json`, and start the flow.
2. **Spark streaming job:**

```powershell
docker exec spark /opt/spark/bin/spark-submit --master local[*] `
  --conf spark.jars.ivy=/tmp/ivy `
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2,org.mongodb.spark:mongo-spark-connector_2.13:11.2.0 `
  /opt/app/streaming.py
```

The `spark` container only stays alive (`sleep infinity`); jobs are started with the command above.

3. **Producer** (new terminal):

```powershell
py -m pip install kafka-python
py producer/producer.py
```

Expected report: 5000 messages sent, 0 failed.

4. **Dashboard:**

```powershell
pip install -r dashboard/requirements.txt
$env:MONGO_URI="mongodb://admin:<password>@localhost:27017/?authSource=admin"
streamlit run dashboard/app.py
```

Open `http://localhost:8501` and press **Refresh**.

## Services

| Service | Address | Notes |
|---|---|---|
| Kafka (host) | `localhost:9092` | External applications / producer |
| Kafka (containers) | `kafka:19092` | Internal communication |
| MongoDB | `localhost:27017` | Credentials in `.env` |
| NiFi | `https://localhost:8443/nifi` | Accept the certificate warning |
| Spark | container `spark` | Submit jobs with `docker exec` |
| Dashboard | `http://localhost:8501` | Streamlit |

## Verify your setup

```powershell
docker compose ps -a                                                                       # kafka + mongo healthy, nifi + spark up, kafka-init Exited (0)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092   # parking.clean, parking.raw
docker exec spark python3 -c "import os,pymongo; c=pymongo.MongoClient(os.environ['MONGO_URI'],serverSelectionTimeoutMS=5000); print(c.admin.command('ping'))"   # {'ok': 1.0}
docker exec spark /opt/spark/bin/spark-submit --version                                    # version 4.0.2
```

Check the results in MongoDB:

```powershell
docker exec mongo mongosh -u admin -p <password> --authenticationDatabase admin --eval "db.getSiblingDB('smart_parking').getCollectionNames()"
```

## Useful Commands

```powershell
docker compose down          # stop services, keep data
docker compose up -d         # start services
docker compose logs -f nifi  # NiFi logs
docker compose logs -f kafka # Kafka logs
docker stats --no-stream     # resource usage
```

**Warning:** `docker compose down -v` deletes all volumes (Kafka, MongoDB, NiFi data). Use it only for a full reset.

## Troubleshooting

**Port already allocated:** another application uses 9092, 27017 or 8443. Stop it or change the host-side port in `docker-compose.yml`.

**NiFi invalid host header:** add this under `environment:` of the `nifi` service in `docker-compose.yml`:

```yaml
NIFI_WEB_PROXY_HOST: localhost:8443
```

**Containers not starting:** make sure Docker Desktop is running, check the container logs, check free RAM and disk space, and validate the configuration with `docker compose config` (do not share its output).

**Spark job sees old data after a re-run:** delete the checkpoint with `docker exec spark rm -rf /tmp/parking-checkpoint` and run the job again.