# Smart Parking: Real-time Big Data Pipeline

A real-time Big Data pipeline for smart parking analytics.

## Architecture

```text
CSV Dataset (data/raw/parking_events.csv)
  -> Python Producer (host)  ->  Kafka topic: parking.raw
  -> Apache NiFi (ETL)       ->  Kafka topic: parking.clean
  -> Spark Structured Streaming  ->  analytics  ->  MongoDB
```

## Requirements (Windows)

1. Virtualization enabled.
2. WSL2 installed and enabled.
3. Docker Desktop using the WSL2 backend.
4. Git installed.
5. 16 GB RAM recommended.

## Quick Start

Clone the repository:

```powershell
git clone https://github.com/mohamed1-0/Smart_Parking.git
cd Smart_Parking
```

> The folder name you clone into sets the Compose project name (it prefixes the Docker volumes). Keep the same folder name across machines so everyone uses the same volume names.

Configure environment variables:

```powershell
Copy-Item .env.example .env
```

Edit `.env` and configure your credentials before starting the services.

> **Do not commit `.env`.** Each team member copies `.env.example` and uses their own local credentials. `.env` is listed in `.gitignore`. Never paste the output of `docker compose config` into chat or issues because it prints the passwords.

Start the infrastructure:

```powershell
docker compose up -d
docker compose ps -a
```

Wait until Kafka and MongoDB report healthy. `kafka-init` is a one-shot container and is expected to show `Exited (0)` after it creates the topics.

## Team responsibilities

| Member(s) | Part | Where the work lives |
|---|---|---|
| Alaa + Abdullah | Producer: read `parking_events.csv`, send records to `parking.raw`, load results into MongoDB | `producer/` |
| Arwa + Mohamed | NiFi: consume `parking.raw`, clean/transform, publish `parking.clean` | `nifi/` (exported flow) |
| Shrouk | Spark Structured Streaming: read `parking.clean`, build DataFrames | `spark/` |
| Ali | Spark analytics: free/occupied, peak hours, rarely used sections, typical duration, entries/exits per hour | `spark/` |

Producers running on the host use `localhost:9092`; containers use `kafka:19092`.

## Services

| Service | Address | Notes |
|---|---|---|
| Kafka (Host) | `localhost:9092` | External applications / producer |
| Kafka (Containers) | `kafka:19092` | Internal communication |
| MongoDB | `localhost:27017` | Credentials configured in `.env` |
| NiFi | `https://localhost:8443/nifi` | Accept the certificate warning |
| Spark | container `spark` | Submit jobs with `docker exec` |

Kafka topics:

- `parking.raw`
- `parking.clean`

Topics are created automatically by `kafka-init`.

Spark runs as a long-lived container (`spark`). Submit jobs with:

```powershell
docker exec spark /opt/spark/bin/spark-submit --master local[*] /opt/app/<job>.py
```

## MongoDB collections

| Collection | Fields |
|---|---|
| `parking_status` | `Timestamp`, `Parking_Spot_ID`, `Parking_Lot_Section`, `Occupancy_Status`, `Parking_Duration`, `Entry_Time`, `Exit_Time` |
| `parking_analytics` | `Hour`, `Total_Spots`, `Occupied_Spots`, `Vacant_Spots`, `Occupancy_Pct`, `Updated_At` |
| `section_analytics` | `Section`, `Occupied`, `Vacant`, `Occupancy_Pct`, `Avg_Duration`, `Updated_At` |
| `traffic_analytics` | `Hour`, `Cars_Entered`, `Cars_Exited`, `Updated_At` |

## Dataset Notes

Dataset: `data/raw/parking_events.csv`

| Column | Type | Notes |
|---|---|---|
| `Timestamp` | datetime | approximately 30 hours between records |
| `Parking_Spot_ID` | int | 1-50, not unique alone |
| `Parking_Lot_Section` | string | Zone A / B / C / D |
| `Occupancy_Status` | string | Occupied / Vacant |
| `Parking_Duration` | int | 0-10, unit to confirm |
| `Entry_Time` | int | hour of day, 0-23 |
| `Exit_Time` | int | hour of day, 0-23; can be smaller than `Entry_Time` |

- Dataset contains 1,000 rows and 7 columns.
- No missing values were found in the analyzed dataset.
- Each row represents a snapshot of a parking spot, not an entry/exit event.
- `Parking_Spot_ID` alone is not unique. Use (`Parking_Lot_Section`, `Parking_Spot_ID`) as a composite identifier.
- `Entry_Time` and `Exit_Time` represent hours of the day (0-23).
- `Exit_Time` can be smaller than `Entry_Time` (overnight stay); do not drop those rows.
- `Parking_Duration` ranges from 0 to 10; its unit needs confirmation.
- Timestamps are approximately 30 hours apart. Hourly analytics should use hour-of-day rather than assuming continuous hourly observations from `Timestamp`.

## Project Structure

- `data/raw/parking_events.csv`: the 1,000-row source dataset.
- `producer/`: Python producer that sends CSV records to `parking.raw` (put scripts here, e.g. `producer/producer.py`).
- `nifi/`: exported NiFi flow to commit so everyone uses the same flow.
- `spark/`: Spark jobs plus `Dockerfile` and `mongo_smoke.py`.
- `dashboard/`: optional dashboard.

## Useful Commands

Stop services and preserve data:

```powershell
docker compose down
```

Start services:

```powershell
docker compose up -d
```

View all containers (including stopped ones such as `kafka-init`):

```powershell
docker compose ps -a
```

View NiFi logs:

```powershell
docker compose logs -f nifi
```

View Kafka logs:

```powershell
docker compose logs -f kafka
```

Monitor resource usage:

```powershell
docker stats --no-stream
```

**Warning:** The following command deletes all Compose-managed volumes, including Kafka, MongoDB, and NiFi data:

```powershell
docker compose down -v
```

Use it only when a complete data reset is intended.

## Verify your setup

After `docker compose up -d`, run these. Expected results are in the comments.

```powershell
docker compose ps -a                                                                       # kafka + mongo healthy, nifi + spark up, kafka-init Exited (0)
docker exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092   # parking.clean, parking.raw
docker exec spark python3 -c "import os,pymongo; c=pymongo.MongoClient(os.environ['MONGO_URI'],serverSelectionTimeoutMS=5000); print(c.admin.command('ping'))"   # {'ok': 1.0}
docker exec spark /opt/spark/bin/spark-submit --version                                    # version 4.0.2
```

Then open `https://localhost:8443/nifi` and log in with the NiFi user and password from `.env`.

`kafka-init` is a one-shot container; `Exited (0)` means success, not a failure.

The passwords in `.env.example` are throwaway values for local use only. Do not reuse real passwords.

## Troubleshooting

### Port already allocated

Another application may be using ports 9092, 27017, or 8443.

Check the conflicting process or change the host-side port mapping in `docker-compose.yml`.

### NiFi invalid host header

If NiFi reports an invalid host header, add the following under the `environment:` block of the `nifi` service in `docker-compose.yml`:

```yaml
NIFI_WEB_PROXY_HOST: localhost:8443
```

### Containers not starting

1. Ensure Docker Desktop is running.
2. Check container logs.
3. Check available RAM and disk space.
4. Validate the Compose configuration:

```powershell
docker compose config
```
