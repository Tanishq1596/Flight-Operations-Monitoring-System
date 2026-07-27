# Flight Operations Monitoring System

A local, end-to-end streaming data platform for monitoring live aircraft movement across the Mumbai-Pune corridor. The system collects OpenSky state vectors, processes them with Spark Structured Streaming, and serves operational metrics through PostgreSQL and Grafana.

The project focuses on aircraft movement and airspace activity. OpenSky does not provide airline schedules, gates, passengers, or confirmed departure and arrival events.

## Live Dashboard

The Grafana dashboard refreshes every 10 seconds from the PostgreSQL serving layer. The overview combines current aircraft KPIs with five-minute regional count and average-speed windows.

![Live aircraft operations dashboard with KPIs and regional metrics](docs/screenshots/dashboard-overview.png)

Record-level panels expose the latest aircraft state, generated operational alerts, and possible takeoff or landing transitions.

![Aircraft state, operational alerts, and movement transitions](docs/screenshots/dashboard-operations.png)

## Architecture

```mermaid
flowchart LR
    A[OpenSky REST API] --> B[Python Collector]
    B --> C[Kafka]
    C --> D[Spark Bronze Stream]
    D --> E[(Bronze Parquet)]
    E --> F[Spark Silver and Gold Stream]
    F --> G[(Silver Parquet)]
    F --> H[(Gold Parquet)]
    F --> I[(PostgreSQL)]
    I --> J[Grafana]
    K[Airflow] --> L[Daily Quality and Summary Jobs]
    L --> G
    L --> I
```

## What It Does

- Polls the OpenSky API every 10 seconds with OAuth2 client credentials.
- Limits collection to a configurable Mumbai-Pune bounding box.
- Publishes one normalized Kafka event per aircraft, keyed by ICAO24.
- Stores the unmodified Kafka payload and metadata in the Bronze layer.
- Validates records against an explicit Spark schema and sends invalid records to a dead-letter topic.
- Deduplicates observations using deterministic event IDs.
- Classifies aircraft as on ground, climbing, descending, or in level flight.
- Assigns aircraft to configured geographic zones.
- Recomputes affected five-minute windows from deduplicated Silver data.
- Upserts current aircraft state, regional metrics, alerts, and movement transitions into PostgreSQL.
- Serves a nine-panel Grafana dashboard with 10-second refresh.
- Runs daily partition checks, reconciliation, reporting, and idempotent summary aggregation through Airflow.

## Processing Layers

| Layer | Purpose | Storage |
| --- | --- | --- |
| Bronze | Raw Kafka payload, topic, partition, offset, and ingestion time | Parquet |
| Silver | Validated, deduplicated, classified, and region-tagged observations | Parquet |
| Gold | Five-minute operational aggregates | Parquet and PostgreSQL |

The serving database contains:

- `current_aircraft_state`: latest known state for each ICAO24 identifier
- `regional_airspace_metrics`: aircraft count and speed/altitude metrics per five-minute window
- `aircraft_alerts`: stale signal, missing position, and unusual vertical-rate alerts
- `aircraft_transitions`: possible takeoff and landing transitions
- `daily_airspace_summary`: daily observations, distinct aircraft, average velocity, and average altitude

## Local Validation

The complete pipeline was tested locally without Docker. A live run confirmed:

- authenticated OpenSky collection for the Mumbai-Pune corridor
- new Kafka offsets on each successful polling cycle
- continuous Bronze, Silver, and Gold Parquet writes
- current-state and regional-metric updates in PostgreSQL
- Grafana dashboard refresh every 10 seconds
- Airflow DAG import and scheduler health
- checkpoint recovery after service restarts

Aircraft availability varies with OpenSky coverage and traffic in the selected area.

## Technology

- Python 3.10
- Apache Kafka 2.7
- Apache Spark 4.1 Structured Streaming
- PostgreSQL
- Apache Airflow 2.11
- Grafana 11
- OpenSky Network API

## Run Locally

This project intentionally runs each service directly on the host and does not use Docker.

### Prerequisites

- Java 17
- Python 3.10 or newer
- Apache Kafka
- Apache Spark 4.1.x
- PostgreSQL
- Apache Airflow
- Grafana

Make `spark-submit`, `airflow`, and the Kafka command-line tools available on `PATH`, or configure their locations in `.env`.

The all-in-one launcher uses the configurable `POSTGRES_HOME`, `POSTGRES_DATA_DIR`, `GRAFANA_HOME`, and `KAFKA_HOME` paths from `.env`. The defaults expect local distributions under `.local/` and a Kafka installation in your home directory.

### 1. Configure the project

```bash
cp .env.example .env
./scripts/setup_local_env.sh
```

Add your OpenSky client ID and secret to `.env`. The default coordinates cover the Mumbai-Pune corridor.

### 2. Start the complete platform

```bash
./scripts/start_all.sh
```

The launcher starts PostgreSQL, ZooKeeper, Kafka, Grafana, Airflow, both Spark streams, and the OpenSky collector. It also creates Kafka topics and initializes the PostgreSQL schema.

Open:

- Grafana: `http://localhost:3000`
- Airflow: `http://localhost:8080`

### 3. Stop the platform

```bash
./scripts/stop_all.sh
```

The shutdown script stops recorded process groups cleanly and preserves lake data and checkpoints.

## Run Components Separately

```bash
./scripts/create_topics.sh
./scripts/init_postgres.sh
./scripts/run_collector.sh
./scripts/run_bronze_stream.sh
./scripts/run_silver_gold_stream.sh
```

Rebuild derived regional metrics from deduplicated Silver data when required:

```bash
./scripts/rebuild_regional_metrics.sh
```

Build a daily summary manually:

```bash
./scripts/run_daily_airspace_summary.sh 2026-07-28
```

## Project Structure

```text
airflow/dags/          Daily orchestration and quality workflow
collector/             OpenSky polling and Kafka publishing
config/                Geographic region definitions
grafana/               Dashboard and datasource provisioning
scripts/               Setup, start, stop, and maintenance commands
spark/common/          Shared schemas and transformations
spark/jobs/            Bronze, Silver/Gold, and daily Spark jobs
sql/                   PostgreSQL schema and migration
```

## Design Notes

- Event IDs are deterministic, so repeated OpenSky observations can be deduplicated safely.
- Kafka offsets and Spark checkpoints provide restart continuity.
- Regional metrics are upserted by `(window_start, window_end, region_id)` to prevent duplicate graph points.
- The current-state upsert rejects older observations, protecting the dashboard from out-of-order updates.
- Complete affected windows are recalculated from Silver after each micro-batch, keeping aggregates accurate across retries.
- Region precedence follows the order in `config/regions.json` when rectangles overlap.

## Limitations

- Geographic zones are rectangular approximations, not controlled-airspace polygons.
- Possible takeoffs and landings are movement-state transitions, not airport-confirmed events.
- The platform is designed for a single-machine demonstration and learning environment.
- OpenSky rate limits and regional coverage can temporarily reduce incoming records.

## License

This project is available under the [MIT License](LICENSE).
