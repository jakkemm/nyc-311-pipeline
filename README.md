# NYC 311 Data Pipeline

A personal data engineering project built around NYC 311 service requests. The goal is to create an end-to-end ETL pipeline using a small but realistic data stack, from API ingestion and distributed data processing to analytical storage.

I'm using this project to get more hands-on experience with tools commonly found in data engineering environments, particularly **Docker, Apache Airflow, PySpark and PostgreSQL**.

The pipeline follows a medallion-inspired architecture (`raw → clean → mart`), with Airflow orchestrating the workflow and PostgreSQL serving as the final destination for aggregated data.

## Overview

The project uses the [NYC 311 Service Requests dataset](https://data.cityofnewyork.us/Social-Services/311-Service-Requests-from-2020-to-Present/erm2-nwe9), which contains service requests submitted by New York City residents.

The general workflow looks like this:

```mermaid
flowchart TD
    A["NYC Open Data API"] --> B["Apache Airflow"]
    B --> C["Raw Layer"]
    C --> D["PySpark Transformations"]
    D --> E["Clean Layer"]
    E --> F["PySpark Aggregations"]
    F --> G["Mart Layer"]
    G --> H[("PostgreSQL")]
    H --> I["Streamlit Dashboard"]
```

Airflow handles orchestration, while PySpark is responsible for data processing and aggregation. The resulting marts are stored in PostgreSQL, making them available for downstream analytics.

## Pipeline Architecture

The data is organized into three layers:

| Layer | Description |
| --- | --- |
| **Raw** | Initial data ingestion from the NYC Open Data API. Keeps the source data available before transformations. |
| **Clean** | PySpark transformations to clean and standardize the data, preparing it for analytical use. |
| **Mart** | Aggregated datasets designed around analytical use cases. The resulting tables are loaded into PostgreSQL. |

Separating these layers makes the pipeline easier to maintain and extend. Each stage has a specific responsibility, and new transformations or analytical use cases can be added without having to rewrite the entire workflow.

## Airflow DAG

Apache Airflow is used to orchestrate the ETL workflow and manage dependencies between individual processing steps.

The DAG provides a high-level view of the pipeline, making it easier to track execution and identify potential failures.

![Airflow DAG](docs/images/airflow-dag.png)

## Tech Stack

| Technology | Purpose |
| --- | --- |
| **Python 3.11** | Main programming language |
| **Docker & Docker Compose** | Containerization and local environment management |
| **Apache Airflow 2.10.5** | Workflow orchestration |
| **PySpark 3.5.3** | Distributed data processing and transformations |
| **PostgreSQL 16** | Storage for analytical marts and Airflow metadata |
| **Streamlit** | Planned interactive analytics dashboard |
| **JupyterLab** | Data exploration and development |

The environment is managed through Docker Compose, so the main services can run together without requiring a separate local installation of Airflow, Spark or PostgreSQL.

## Running Locally

### Requirements

- Docker
- Docker Compose

### 1. Clone the repository

```bash
git clone https://github.com/jakkemm/nyc-311-pipeline.git
cd nyc-311-pipeline
```

### 2. Configure environment variables

Create your local environment file:

```bash
cp .env.example .env
```

Update the values in `.env`, especially the PostgreSQL credentials and Airflow admin credentials.

A Socrata API token can also be provided through `SOCRATA_APP_TOKEN`.

**Note:** Keep `.env` local. It is excluded from Git.

### 3. Start the environment

```bash
docker compose up --build -d
```

Docker Compose builds the required images, initializes the Airflow database and starts the services.

### 4. Access the services

| Service | Address |
| --- | --- |
| Airflow UI | http://localhost:8080 |
| Streamlit Dashboard | http://localhost:8501 |
| JupyterLab | http://localhost:8888 |
| PostgreSQL | `localhost:5433` |

Airflow credentials are configured in `.env`.

The PostgreSQL instance exposes the `nyc311` database for analytical data. The separate `airflow` database is used for Airflow metadata.

To stop the environment:

```bash
docker compose down
```

To stop the environment and remove its persistent Docker volumes as well:

```bash
docker compose down -v
```

**Warning:** The second command also removes the PostgreSQL and Airflow persistent data.

## Project Structure

```text
nyc-311-pipeline/
├── dags/                   # Airflow DAG definitions
├── dashboard/              # Streamlit application
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── notebooks/              # Data exploration and development
├── postgres/
│   └── init/               # PostgreSQL initialization scripts
├── spark_jobs/             # PySpark processing jobs
├── src/
│   └── nyc311/             # Shared Python application code
├── .env.example
├── Dockerfile              # Airflow image configuration
├── docker-compose.yml
└── requirements.txt
```

## What's Next?

The next major addition is an interactive Streamlit dashboard connected to the PostgreSQL marts.

The idea is to explore NYC service requests through a few different dimensions:

- **Time:** incident counts and trends over days, months and years.
- **Incident type:** distribution of requests across different categories.
- **Geography:** comparisons between boroughs, community districts and police precincts.

The dashboard will query the aggregated PostgreSQL tables rather than working directly with the raw data. This keeps the data processing and presentation layers separate.
