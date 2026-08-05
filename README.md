# 🚦 Jaipur Traffic Data Pipeline

A real-time traffic data pipeline for Jaipur city that streams traffic sensor data through **Kafka**, processes it with **Apache Spark**, stores it in **PostgreSQL**, and visualizes it in **Grafana** — all running in **Docker** with dynamic consumer load-balancing.

---

## 📊 Architecture

```
┌──────────────┐     ┌──────────────────────────────────────┐
│  Producer    │     │  Kafka Broker (5 partitions)         │
│  (Python)    │────▶│  topic: jaipur-traffic-data         │
│  sends data  │     │                                      │
│  every 0.5s  │     │  Partition 0 ──┐                     │
└──────────────┘     │  Partition 1 ──┤                     │
                     │  Partition 2 ──┼───▶ Consumers       │
                     │  Partition 3 ──┤      (shared load)  │
                     │  Partition 4 ──┘                     │
                     └──────────────────┬───────────────────┘
                                        │
                    ┌───────────────────▼───────────────────┐
                    │     Spark Processor (Streaming)       │
                    │  - Location analytics                 │
                    │  - Partition metrics                  │
                    └───────────────┬───────────────────────┘
                                    │
                    ┌───────────────▼─────────┐    ┌─────────┐
                    │  PostgreSQL            │    │ Data    │
                    │  (live_traffic,        │    │ Lake    │
                    │   partition_metrics)   │    │ (parquet)│
                    └───────────────┬─────────┘    └─────────┘
                                    │
                    ┌───────────────▼─────────┐
                    │  Grafana Dashboard     │
                    │  localhost:3000        │
                    └────────────────────────┘
```

### How Partition Load-Balancing Works

- The topic `jaipur-traffic-data` is created with **5 partitions**.
- The producer uses the **location as the partition key** (same location → same partition).
- Any number of consumers in the **same consumer group** automatically split the 5 partitions between them:
  - 1 consumer → gets all 5 partitions
  - 2 consumers → one gets 3, one gets 2 partitions
  - 3 consumers → 2, 2, 1 partitions
  - 5 consumers → 1 partition each
  - 6+ consumers → extra ones idle (no partitions left)
- This means the data is **divided dynamically** between however many consumers you open.

---

## 📁 Project Structure

```
jaipur-data-pipeline/
├── docker-compose.yml          # All services
├── Dockerfile.producer         # Producer image
├── Dockerfile.spark            # Spark image (apache/spark)
├── producer.py                 # Kafka producer script
├── spark-processor.py          # Spark streaming job
├── init.sql                    # PostgreSQL schema
├── .dockerignore
├── data_lake/                  # Parquet files (auto-created)
└── grafana/
    ├── provisioning/
    │   ├── datasources/
    │   │   └── datasource.yml  # PostgreSQL datasource
    │   └── dashboards/
    │       └── dashboard.yml   # Dashboard provider
    └── dashboards/
        └── traffic-dashboard.json  # Dashboard definition
```

---

## ✅ Prerequisites

| Tool | Version | Check |
|------|---------|-------|
| **Docker Desktop** | 20.10+ | `docker --version` |
| **Docker Compose** | v2+ | `docker compose version` |
| **Git** | any | `git --version` |

> On Windows, install [Docker Desktop for Windows](https://www.docker.com/products/docker-desktop/) and ensure WSL2 backend is enabled.

---

## 🚀 First-Time Setup (Step-by-Step)

### Step 1: Clone the repository
```bash
git clone https://github.com/narayandas5776/jaipur-data-pipeline.git
cd jaipur-data-pipeline
```

### Step 2: Start all services
```bash
docker compose up --build
```
> `--build` builds the producer and spark images the first time. This can take a few minutes (pulling Spark, downloading JDBC/Kafka packages).

### Step 3: Wait for services to become healthy
You'll see logs streaming. Wait until you see:
- ✅ Kafka started & healthy
- ✅ `Topic created successfully!` (kafka-setup)
- ✅ Producer sending: `[partition X] Sent: <location>`
- ✅ Spark processing: `Location Analytics:` + `Partition Metrics:`
- ✅ Grafana listens on port 3000

Check status in another terminal:
```bash
docker compose ps
```

### Step 4: Verify Kafka topic with 5 partitions
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh \
  --describe --bootstrap-server localhost:9092 --topic jaipur-traffic-data
```
You should see:
```
Topic: jaipur-traffic-data  PartitionCount: 5  ReplicationFactor: 1
    Topic: jaipur-traffic-data  Partition: 0  Leader: 1 ...
    Topic: jaipur-traffic-data  Partition: 1  Leader: 1 ...
    Topic: jaipur-traffic-data  Partition: 2  Leader: 1 ...
    Topic: jaipur-traffic-data  Partition: 3  Leader: 1 ...
    Topic: jaipur-traffic-data  Partition: 4  Leader: 1 ...
```

### Step 5: Verify producer is sending data
```bash
docker logs -f jaipur-producer
```
You should see output like:
```
[partition 2] Sent: MI Road | 42 km/h | 87 vehicles
[partition 4] Sent: Sanganer | 55 km/h | 34 vehicles
[partition 0] Sent: Tonk Phatak | 29 km/h | 121 vehicles
```

### Step 6: Verify Spark is processing
```bash
docker logs -f jaipur-spark-processor
```
You should see `Batch ID`, `Location Analytics`, `Partition Metrics`, and `Synced to PostgreSQL`.

### Step 7: Open Grafana
1. Go to **http://localhost:3000**
2. Login with:
   - **Username:** `admin`
   - **Password:** `admin`
3. The **"Jaipur Traffic Dashboard"** should be auto-loaded from provisioning.
4. If not visible, go to **Dashboards → Jaipur Traffic Dashboard**.

### ✅ Done! The pipeline is live.

---

## 🔄 Starting Again (Subsequent Runs)

### To start the pipeline again (normal):
```bash
docker compose up
```
> Or in detached (background) mode:
```bash
docker compose up -d
```

### To check what's running:
```bash
docker compose ps
```

### To stop all services:
```bash
docker compose down
```
> `down` stops containers but **keeps your PostgreSQL data and Grafana data**.

### To completely wipe everything and start fresh:
```bash
docker compose down -v
docker compose up --build
```
> `-v` removes the named volumes (PostgreSQL data, Grafana data). Only use if you want a clean slate.

---

## 👥 Adding Dynamic Consumers (Load Balancing)

Kafka automatically divides the topic's **5 partitions** among all consumers in the **same consumer group**.

### Step 1: Start a consumer (Terminal 1)
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic jaipur-traffic-data \
  --group jaipur-consumers
```

### Step 2: Start more consumers in NEW terminals (Terminal 2, 3, 4, 5...)
Open **each new terminal** and run the **exact same command** (identical group name):
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic jaipur-traffic-data \
  --group jaipur-consumers
```

> ⏳ **Wait 5–10 seconds** after each new consumer joins for Kafka to **rebalance** the partitions. Until rebalancing completes, consumers may briefly see overlapping data.

### What happens:
| Number of Consumers | Partition Assignment |
|---------------------|----------------------|
| 1 | Gets all 5 partitions (sees ALL data) |
| 2 | Consumer A: partitions 0,1,2 · Consumer B: partitions 3,4 |
| 3 | Consumer A: 0,1 · Consumer B: 2,3 · Consumer C: 4 |
| 5 | Each consumer gets exactly 1 partition |
| 6+ | Extra consumers wait idle, partitions already assigned |

> **IMPORTANT:** All consumers MUST use the **same `--group` name** (e.g. `jaipur-consumers`) for load-balancing. If you omit `--group` or use **different** group names, each consumer gets a **full copy of ALL data** (they'll all see the same messages).

### Verify the partition split (which consumer owns which partition):
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group jaipur-consumers \
  --describe
```
Output shows each partition's `CURRENT-OFFSET` / `LOG-END-OFFSET` and the consumer that owns it.

### To consume data in a separate group (each gets ALL data):
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic jaipur-traffic-data \
  --from-beginning
```
> Without `--group`, Kafka auto-generates a unique group per consumer → each sees ALL data.

---

## 🔍 How to Check What Your Producer Is Creating

### Method 1 — Live producer logs (shows topic + partition per message)
```bash
docker logs -f jaipur-producer
```
```
[partition 2] Sent: Sanganer | 51 km/h | 110 vehicles
[partition 4] Sent: Sitapura | 51 km/h | 77 vehicles
[partition 0] Sent: Tonk Phatak | 40 km/h | 39 vehicles
```

### Method 2 — Raw JSON as it's produced (use a DIFFERENT group so you don't disturb load-balanced consumers)
```bash
docker exec kafka-broker /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic jaipur-traffic-data \
  --from-beginning \
  --max-messages 10
```
```
{"location":"Sanganer","vehicle_count":110,"avg_speed":51,"timestamp":"2026-08-05 10:00:00"}
{"location":"Sitapura","vehicle_count":77,"avg_speed":51,"timestamp":"2026-08-05 10:00:01"}
```

### Method 3 — What's been processed (in PostgreSQL)
```bash
docker exec postgres-db psql -U narayan -d jaipur_traffic -c "SELECT * FROM live_traffic ORDER BY processed_at DESC LIMIT 10;"
```

---

## 📈 Viewing the Grafana Dashboard

### How to open the dashboard
1. Go to **http://localhost:3000**
2. Log in with **Username:** `admin` / **Password:** `admin`
3. The **"Jaipur Traffic Dashboard"** should auto-load. If not:
   - Click the **☰ menu** (hamburger) in the top-left
   - Go to **Dashboards**
   - Click **"Jaipur Traffic Dashboard"**
4. The dashboard **auto-refreshes every 5 seconds**. If panels show no data, check the **time range** (top-right) is set to something recent like `Last 15 minutes`.

### Dashboard panels

| Panel | What it shows |
|-------|---------------|
| **Total Messages Processed** | Total count across all partitions |
| **Partitions Active** | How many of the 5 partitions have received data |
| **Locations Monitored** | Distinct traffic locations being tracked |
| **Latest Avg Speed** | Current average speed across all locations |
| **Latest Avg Vehicle Count** | Current average vehicle count |
| **Partition Distribution (Pie)** | % of messages in each partition |
| **Traffic by Location (Bar)** | Avg vehicles per location |
| **Avg Speed by Location (Gauge)** | Speed per location with red/yellow/green thresholds |
| **Partition Message Counts (Time Series)** | Messages per partition over time |
| **Live Traffic Flow (Time Series)** | Avg speed per location over time |

---

## 💾 Database Access (PostgreSQL)

### Enter the PostgreSQL container:
```bash
docker exec -it postgres-db psql -U narayan -d jaipur_traffic
```

### Useful queries:

**See location analytics:**
```sql
SELECT * FROM live_traffic ORDER BY processed_at DESC LIMIT 10;
```

**See partition metrics:**
```sql
SELECT partition, location, message_count, avg_speed
FROM partition_metrics
ORDER BY processed_at DESC LIMIT 20;
```

**Messages per partition:**
```sql
SELECT partition, SUM(message_count) AS total_messages
FROM partition_metrics
GROUP BY partition
ORDER BY partition;
```

**Which location goes to which partition:**
```sql
SELECT partition, location, COUNT(*) AS batches
FROM partition_metrics
GROUP BY partition, location
ORDER BY partition, location;
```

---

## 🐳 Container Details

| Service | Container Name | Port | Purpose |
|---------|---------------|------|---------|
| Kafka | `kafka-broker` | 9092 (host), 29092 (internal) | Message broker |
| kafka-setup | `kafka-setup` | — | One-shot: creates topic |
| Producer | `jaipur-producer` | — | Streams traffic data |
| Spark | `jaipur-spark-processor` | — | Stream processing |
| PostgreSQL | `postgres-db` | 5432 | Storage / serving layer |
| Grafana | `grafana-dashboard` | 3000 | Dashboard / visualization |

---

## 🔧 All Useful Commands

### Docker Compose
```bash
docker compose up --build       # First time: build + start
docker compose up               # Start (subsequent)
docker compose up -d            # Start in background
docker compose ps               # Show status
docker compose down             # Stop (keep data)
docker compose down -v          # Stop + delete volumes (fresh start)
docker compose logs -f kafka    # Follow kafka logs
docker compose logs -f producer # Follow producer logs
docker compose logs -f spark-processor  # Follow spark logs
docker compose logs -f grafana  # Follow grafana logs
```

### Kafka CLI (inside container)
```bash
# List topics
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Describe topic (partitions)
docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server localhost:9092 --topic jaipur-traffic-data

# Consume with a shared group (load-balancing)
docker exec kafka-broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jaipur-traffic-data --group jaipur-consumers

# Consume with unique group (all data)
docker exec kafka-broker /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jaipur-traffic-data --from-beginning

# Produce a manual test message
docker exec -it kafka-broker /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jaipur-traffic-data
# then type JSON and press Enter, e.g.:
# {"location":"MI Road","vehicle_count":50,"avg_speed":30,"timestamp":"2026-08-05 10:00:00"}
```

### PostgreSQL
```bash
docker exec -it postgres-db psql -U narayan -d jaipur_traffic
```

### Grafana
```
URL:      http://localhost:3000
Username: admin
Password: admin
```

---

## 🧯 Troubleshooting

| Problem | Solution |
|---------|----------|
| **Port 9092 already in use** | `docker ps` to find the container using it. Or change the host port in `docker-compose.yml`. |
| **Port 3000 already in use** | Change Grafana host port in `docker-compose.yml`. |
| **Port 5432 already in use** | Stop local PostgreSQL service, or change host port to `5433:5432`. |
| **"Topic already exists" on startup** | It's fine — `--if-not-exists` is set. ✓ |
| **Producer fails: "Node -1 not available"** | Kafka not ready yet. Wait and check `docker logs -f kafka-broker`. |
| **Spark fails to download packages** | Internet connection needed on first run for Maven packages. |
| **Grafana shows no data** | 1) Verify data exists: `docker exec postgres-db psql -U narayan -d jaipur_traffic -c "SELECT count(*) FROM live_traffic;"`. 2) Ensure the datasource UID matches the dashboard: the datasource must have `uid: postgres` (see `grafana/provisioning/datasources/datasource.yml`) and the dashboard panels must reference `"uid": "postgres"`. 3) If you changed the UID, wipe the stale Grafana volume: `docker compose rm -sf grafana && docker volume rm jaipur-data-pipeline_grafana_data && docker compose up -d grafana`. |
| **Grafana logs: "Datasource provisioning error: data source not found"** | A stale datasource exists in the `grafana_data` volume. Wipe it: `docker compose rm -sf grafana && docker volume rm jaipur-data-pipeline_grafana_data && docker compose up -d grafana`. |
| **Grafana dashboard not auto-loaded** | Refresh the page. If still missing, check `docker logs -f grafana-dashboard`. |
| **PostgreSQL INIT script didn't run** | It only runs on an empty volume. Use `docker compose down -v` then `up` to re-run it. |
| **Consumers see duplicate data** | They're in **different consumer groups** (or omitted `--group`). Use the **same** `--group jaipur-consumers` in all terminals. |
| **One consumer sees all data even with group** | Only 1 consumer connected, or >5 consumers connected (extra idle). |
| **Data doesn't change in Grafana** | Check dashboard is set to `refresh: 5s` and time range is recent (`now-15m`). |

---

## 📝 Notes

- **Producer sends every 0.5 seconds** — adjust `time.sleep(0.5)` in `producer.py` to change frequency.
- **Spark processes in 5-second micro-batches** — adjust `trigger(processingTime='5 seconds')` in `spark-processor.py`.
- **Data Lake**: Raw parquet files are written to `./data_lake/traffic/` (mounted from container).
- **Partition key = location**: Same location always lands on the same partition. Great for understanding "which partition gets what data."
- **Change number of partitions**: Edit `--partitions 5` in `docker-compose.yml` under `kafka-setup`, then `docker compose down -v && docker compose up --build`.

---

## 🛡️ Credentials Summary

| Service | URL | Username | Password |
|---------|-----|----------|----------|
| Grafana | http://localhost:3000 | `admin` | `admin` |
| PostgreSQL | localhost:5432 | `narayan` | `password123` |
| Database name | `jaipur_traffic` | — | — |

---

Built with ❤️ for real-time traffic analytics in Jaipur.