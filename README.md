# NYC 311 Data Pipeline

[![CI](https://github.com/jakkemm/nyc-311-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/jakkemm/nyc-311-pipeline/actions/workflows/ci.yml)

Incremental ETL pipeline for NYC's 311 service requests (**4 million rows** Jan 2026 to present, updated daily). Airflow orchestrates ingestion from the Socrata API, PySpark cleans and aggregates the data, and PostgreSQL serves analytical marts to a dashboard. The whole stack runs locally with one `docker compose up`. Unit tests for the PySpark cleaning transformations, run in CI via GitHub Actions (lint, Docker build, pytest).

![Airflow DAG](docs/airflow-dag.png)

## Key features

- **Incremental sync, not full reloads.** A Postgres log table stores the newest `created_date` seen per day. Each run compares it with the API and only reprocesses days that are new or changed.
- **Lookback window for late data.** The source keeps receiving rows for recent days after they end, so the last 7 days are re-checked on every run.
- **Idempotent by design.** Every stage writes per-day output that is overwritten on rerun (raw files by date, clean Parquet by dynamic partition overwrite), so retries and backfills never create duplicates.
- **Dynamic task mapping.** Airflow creates one fetch and one clean task per stale day, so a single bad day is visible and retryable on its own.
- **Safe watermark ordering.** The log is written only after marts are built and published to Postgres, so a failed run is simply picked up again next time.
- **Spark isolated from Airflow.** Spark jobs run as separate processes.
- **Tested and linted in CI.** GitHub Actions runs ruff, builds the Docker image and runs pytest on every push, pull request and manual trigger. Unit tests cover the PySpark cleaning transformations (type casting, placeholder handling, normalization, derived fields).

## Architecture

```mermaid
flowchart TD
    A["NYC Open Data API (Socrata)"] --> B["Airflow: compare per-day latest<br/>vs. Postgres log"]
    B -->|stale days| C["Raw layer<br/>gzipped JSONL, by date"]
    C --> D["PySpark: clean"]
    D --> E["Clean layer<br/>Parquet, partitioned by day"]
    E --> F["PySpark: aggregate"]
    F --> G["Mart layer<br/>Parquet"]
    G --> H["Staging + publish"]
    H --> I[("PostgreSQL<br/>marts + fetch log")]
    I --> J["Streamlit dashboard (planned)"]
```

| Layer | Format | What happens |
| --- | --- | --- |
| **Raw** | gzipped JSONL, one folder per day | Data stored exactly as the API returned it, so any downstream bug can be fixed by re-running transformations without re-downloading. |
| **Clean** | Parquet, partitioned by `created_dt` | Types cast, placeholders turned into NULLs, borough and agency values normalized, duplicates removed, derived fields added. |
| **Mart** | Parquet, then PostgreSQL | Daily counts and resolution-time totals by complaint type and geography (borough, council district, police precinct). |

### What the clean step does

- Reads everything as strings first, then casts to the target schema, so a malformed value becomes a NULL and not a failed read.
- Converts placeholder values (`""`, `N/A`, `Unspecified`, `Unknown`) to real NULLs.
- Normalizes `agency` and borough columns to a canonical form; unknown boroughs become NULL.
- Deduplicates on `unique_key`, keeping the most recently updated version (window function, so the winner is deterministic).
- Drops only rows the pipeline cannot use (no key or no creation time). Other NULLs are kept and handled by each mart.
- Adds `response_hours` (NULL if still open or if the dates are inconsistent).

## Design decisions

**Why a log table instead of Airflow's schedule dates?** The source does not update on a fixed schedule, and records for a day keep arriving after that day ends. Tying processing to "the run's date" would either miss data or fetch incomplete days. Comparing per-day state in Postgres against the API makes correctness independent of when the DAG happens to run.

**Why store raw data untouched?** Cleaning rules change as I learn the data. Keeping the original response means a rule change is a Spark rerun, not another API crawl.

**Why partition by day, not by month?** The unit of recomputation is one day, since that is what changes. With dynamic partition overwrite, rewriting a day replaces exactly that day. A month partition fed with a few days would silently delete the rest of the month.

**Why Spark as a separate process?** A Spark session starts a JVM and holds memory. Running it inside the Airflow worker process risks starving the scheduler, so each Spark task is its own `python script.py` call, and a crash stays contained in that process.

**Why aggregate sums and counts, not averages?** Counts and totals can be re-aggregated across days and geographies. Averages cannot. The dashboard computes averages from the sums.

**Why a staging step before loading Postgres?** Loading into a staging area first and then publishing keeps the live tables consistent if a load fails halfway.

## Results

| Metric | Value |
| --- | --- |
| Rows processed | 4 million |
| Raw data size (gzipped) | 600 MB |
| Clean layer size (Parquet) | 400 MB |
| Aggregated data size (Parquet) | 20 MB |
| Full history load | 77 minutes |
| Typical incremental run | 1.5 minutes |

Results were measured on a MacBook Air M1, Docker with 4 GB RAM.

## Tech stack

| Technology | Purpose |
| --- | --- |
| Python 3.11 | Extraction, helpers, DAG code |
| Apache Airflow 2.10.5 | Orchestration (LocalExecutor, dynamic task mapping) |
| PySpark 3.5.3 | Cleaning and aggregation (local mode) |
| PostgreSQL 16 | Fetch log, analytical marts, Airflow metadata |
| Docker & Docker Compose | Reproducible local environment |
| Streamlit | Dashboard (planned) |
| JupyterLab | Data exploration |

## Running locally

Requirements: Docker and Docker Compose, with at least 4 GB of memory allocated to Docker.

```bash
git clone https://github.com/jakkemm/nyc-311-pipeline.git
cd nyc-311-pipeline
cp .env.example .env     # set passwords; optionally add a SOCRATA_APP_TOKEN
docker compose up --build -d
```

| Service | Address |
| --- | --- |
| Airflow UI | http://localhost:8080 |
| JupyterLab | http://localhost:8888 |
| PostgreSQL | `localhost:5433` |
| Streamlit dashboard | planned on http://localhost:8501 |

Then open Airflow, enable the `nyc311_daily_etl` DAG, and trigger it. On the first run the log table is empty, so every day in the lookback window is processed. Increase `LOOKBACK_DAYS` in the DAG file to load more history.

```bash
docker compose down        # stop
docker compose down -v     # stop and delete all data (Postgres + Airflow)
```

## Project structure

```
nyc-311-pipeline/
├── dags/                    # Airflow DAG
├── spark_jobs/              # Spark entry points (clean, marts, staging)
├── src/nyc311/
│   ├── extract/             # Socrata API client
│   ├── transform/           # PySpark cleaning logic
│   ├── load/                # Postgres publishing
│   ├── utils/               # Spark session, schema
│   ├── config.py
│   └── db.py                # fetch-log queries
├── dashboard/               # Streamlit app (in progress)
├── notebooks/               # Exploration
├── tests/                   # Pytest test scripts
├── postgres/init/           # DB initialization SQL
├── docker-compose.yml
└── Dockerfile
```

## Limitations and roadmap

Known trade-offs, stated plainly:

- **Changes to old records are only caught inside the lookback window.** If a request from months ago is updated, the pipeline won't notice.
- **Spark runs in local mode**, which is enough for this data size but is not a cluster deployment.
- **Marts are rebuilt from the full clean layer on each run.** Fine at this scale, and per-day incremental marts are the next optimization.

Planned next:

- [ ] Streamlit dashboard on the Postgres marts (map of complaints by borough, district, precinct)
- [ ] Data quality checks as DAG tasks (row counts, null keys, day-over-day anomalies)
- [ ] Median and percentile response-time mart

## Data source

[NYC 311 Service Requests from 2020 to Present](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9), NYC Open Data. Accessed through the Socrata SODA API.
