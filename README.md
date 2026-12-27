# Smart City Traffic ETL Pipeline

[![CI](https://github.com/Birhanegeb/smart-city-traffic-etl/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Birhanegeb/smart-city-traffic-etl/actions/workflows/ci.yml)

![Superset dashboard showing average speed by city, congestion levels, sampled traffic points and average incident delay](superset/sample_charts/smart-city-traffic-dashboard-2026-07-19T09-27-27.188Z.jpg)

**Key results**

- **Three cities, one pipeline:** 66 road points in Berlin, Bremen and Frankfurt are sampled every 15 minutes through the same code and schema.
- **14,092 incident records** collected over 19 batches (July–August 2026), with the same count in the raw files and in the cleaned Silver layer.
- **About 19 seconds of Spark time** to take a batch through Bronze, Silver and Gold in one measured local run ([test report](tests/README.md#8-layer-level-validation)).
- **A failed API call costs one point, not the batch:** the rest of the city is still ingested. This is [covered by a test](tests/test_ingestion_failure_isolation.py) that runs in CI.

A self-healing micro-batch ETL pipeline that ingests live traffic flow and incident data for multiple German cities (Berlin, Bremen, Frankfurt) from the TomTom Traffic API, processes it through a Bronze → Silver → Gold layered architecture using Apache Spark, orchestrates everything with Apache Airflow, persists curated results in PostgreSQL, and visualizes them in Superset. Infrastructure is containerized with Docker Compose and deployable to AWS EC2 via Terraform.

This repository is the implementation artifact for the master's thesis: *"Self-Healing Micro-Batch ETL Pipeline for Smart City Traffic Data Using Airflow, PySpark, Docker, Terraform, PostgreSQL, and Superset."*

---

## Pipeline Overview

The system is a **near-real-time / periodic micro-batch pipeline** (not true streaming), built around two independent data domains:

1. **Traffic flow data** - average speed per road segment, sampled on a grid across each city's bounding box.
2. **Incident data** - accidents, road closures, congestion events, etc.

Both domains follow a **Bronze → Silver → Gold** medallion architecture:

| Layer  | Purpose                                                                  | Storage                             |
| ------ | ------------------------------------------------------------------------ | ------------------------------------ |
| Raw    | Untouched JSONL dumps from the TomTom API, one file per batch/city       | Local filesystem (`/opt/data/raw*`) |
| Bronze | Latest-batch filtering, null checks, date partitioning                   | Parquet                             |
| Silver | Cleaning, deduplication, derived fields, append-only durable audit trail | Parquet                             |
| Gold   | Hourly aggregation, congestion classification, KPI computation           | Parquet + PostgreSQL                |

PostgreSQL is the **persistent system of record** for anything Superset needs to query. Silver Parquet acts as the durable audit trail; Gold Parquet is treated as an ephemeral computation buffer that feeds PostgreSQL.

Raw JSONL files are **never deleted** - each Spark job filters to the latest ingested data rather than removing older files, preserving a full audit trail for reproducibility and debugging.

---

## Data Flow

```
TomTom API (Flow + Incidents)
        │
        ▼
  Raw JSONL (per city, per batch, date)
        │
        ▼
   Bronze (Spark, Parquet, latest-batch filter)
        │
        ▼
   Silver (Spark, Parquet, cleaned + deduplicated + derived columns)
        │
        ▼
   Gold (Spark, 15 min/hourly aggregation, congestion levels)
        │
        ├──► PostgreSQL (traffic_kpis / traffic_points / traffic_incidents)
        │
        └──► Superset (dashboards)

Incident pipeline additionally triggers:
   Gold (incidents) ──► incident_alert_dag ──► Email alert (SMTP, accidents/closures)
```

---

## Architecture Overview

```
                        TomTom Traffic APIs
                                |
             +------------------+------------------+
             |                                     |
             v                                     v
    Traffic Flow API                       Incident API
(speed, travel time, FRC)          (accidents, closures, events)
             |                                     |
             v                                     v
   Airflow Traffic DAG                  Airflow Incident DAG
   (every 15 minutes)                   (every ingestion cycle)
             |                                     |
             v                                     v
     Raw Flow JSONL                      Raw Incident JSONL
             |                                     |
             v                                     v
      Spark Bronze                       Spark Incident Bronze
             |                                     |
             v                                     v
      Spark Silver                       Spark Incident Silver
             |                                     |
             v                                     v
  Spark Gold (every run)             Spark Incident Gold
             |                                     |
             |                                     |
             +------------------+------------------+
                                |
                                v
                        PostgreSQL Warehouse
                                |
                +---------------+---------------+
                |                               |
                v                               v
         Apache Superset                 Email Alerts
         Dashboards                      Incident Notifications
```

---

## Tech Stack

Apache Airflow · Apache Spark (PySpark) · PostgreSQL · Apache Superset · Docker Compose · Terraform · AWS EC2 · TomTom Traffic API · SMTP Email (Airflow alerting)

## Quick Start Prerequisites

- Docker & Docker Compose
- A free TomTom API key ([how to get one](docs/CONFIGURATION.md#getting-a-tomtom-api-key))
- An SMTP-capable email account for incident alerts ([setup steps](docs/CONFIGURATION.md#configuring-email-smtp-alerts))
- `postgresql-42.7.11.jar` placed under `./drivers` for Spark's JDBC writes to Postgres

---

## Setup & Running Locally

Clone the repository, fill in `.env` as described in [Configuration](docs/CONFIGURATION.md), then start the full stack:

```bash
git clone https://github.com/Birhanegeb/smart-city-traffic-etl.git
cd smart-city-traffic-etl
cp .env.example .env      # fill in your TomTom API key and credentials (see docs/CONFIGURATION.md)
docker compose up -d --build
```

Then open:

- Airflow UI → http://localhost:8080
- Superset UI → http://localhost:8088
- Spark UI → http://localhost:8081

## Testing and Benchmarking
see [testing and benchmarking](tests/README.md) note
---
## Running the Pipeline

### Manual execution

Open the Airflow UI and trigger the DAGs manually:

1. Trigger `tomtom_api_ingestion` to start the flow ingestion workflow.
2. Trigger `tomtom_incidents_pipeline` to start incident ingestion and alert processing.

### Scheduled execution

The ingestion DAGs are scheduled every 15 minutes. The Spark and alert DAGs are trigger-driven and are executed when upstream DAGs complete.

### Monitoring

The system writes observability data to PostgreSQL through the `pipeline_logs` and `pipeline_metrics` tables. These tables support runtime inspection of DAG execution, Spark task metrics, and processing status.

---

## Superset Dashboards and Incident email alerts

The project provides interactive dashboards for traffic analysis, incident monitoring, and pipeline evaluation. See Sample charts: [Sample Charts](https://github.com/Birhanegeb/smart-city-traffic-etl/blob/main/superset/sample_charts), and [smple alerts](https://github.com/Birhanegeb/smart-city-traffic-etl/blob/main/superset/sample_incident_alert).

## Self-Healing Behavior

- **Retries with backoff**: every task uses `DEFAULT_ARGS` (3 retries, exponential backoff).
- **Latest-batch filtering, not deletion**: every Spark job re-derives its working set from the max `batch_ts` in the source layer rather than assuming a clean input, so replays and backfills are safe.
- **Repeatable loads**: rerunning a batch adds no duplicate rows. Append-only Parquet layers skip cities already stored for that batch, and PostgreSQL replaces the rows of the batch (incidents) or hour (traffic flow).
- **Per-point failure isolation**: `fetch_api_data` catches exceptions per grid point so a single failed TomTom request doesn't fail the whole city's ingestion — it's counted in `records_dropped` instead.
- **Decoupled DAGs**: because ingestion, transformation, and aggregation are separate DAGs linked by `TriggerDagRunOperator`, a downstream Spark failure doesn't block the next 15-minute ingestion cycle.

---

## Thesis Research Questions Mapping

| RQ  | Focus                              | Implemented via                                                                                                                    |
| --- | ----------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| RQ1 | Infrastructure reproducibility     | `Dockerfile`, `docker-compose.yml`, Terraform (AWS EC2)                                                                              |
| RQ2 | Self-healing behavior              | Retry/backoff config, latest-batch filtering, decoupled trigger-based Airflow DAGs, `pipeline_logs`/`pipeline_metrics`              |
| RQ3 | Multi-city schema standardization  | `common/config.py` (`CITY_CONFIG`), shared PySpark schemas across Berlin/Bremen/Frankfurt.

> 📖 For full architectural detail, schema documentation, setup instructions, Terraform deployment, and configuration references, see [DETAILED_README.md](https://github.com/Birhanegeb/smart-city-traffic-etl/blob/main/DETAILED_README.md) and the [Terraform README](https://github.com/Birhanegeb/smart-city-traffic-etl/blob/main/terraform/README.md).

---

*Author: Birhane - Master's Thesis, Data Engineering*