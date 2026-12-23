# Real-Time Stock Analysis Pipeline

An end-to-end AAPL stock data pipeline that ingests market data, streams it through Apache Kafka, generates next-price predictions with scikit-learn and Apache Spark, stores predictions in MongoDB, and exposes both a Dash visualization and an Ollama-powered MongoDB query agent.

**License:** MIT

## Table of Contents

- [Architecture](#architecture)
- [Features](#features)
- [Technology Stack](#technology-stack)
- [Repository Layout](#repository-layout)
- [Prerequisites](#prerequisites)
- [Installation](#installation)
- [Running the Pipeline](#running-the-pipeline)
- [MongoDB Data Schema](#mongodb-data-schema)
- [Dash Dashboard](#dash-dashboard)
- [Natural Language MongoDB Agent](#natural-language-mongodb-agent)
- [Apache Airflow](#apache-airflow)
- [Configuration](#configuration)
- [Screenshots](#screenshots)
- [Troubleshooting](#troubleshooting)
- [Limitations and Future Improvements](#limitations-and-future-improvements)
- [License](#license)

## Architecture

![System Architecture](project_image/kafka.jpg)

```mermaid
flowchart LR
    YF[Yahoo Finance] -->|1-minute AAPL bars| KP[Kafka producer]
    KP -->|JSON, topic: kap| K[Apache Kafka]
    K -->|Kafka source stream| S[Spark structured streaming]
    M[Linear regression model\nmodel.pkl] -->|predict_price| S
    S -->|insert_one| DB[(MongoDB\nstock_db.predictions)]
    DB --> DASH[Dash candlestick dashboard]
    DB --> AGENT[Streamlit + Ollama agent]
    AF[Apache Airflow DAG] -. manages .-> KP
    AF -. manages .-> TM[Model training]
    AF -. manages .-> S
```

## Features

- Polls Yahoo Finance once per minute for the latest one-minute AAPL record.
- Publishes OHLCV records as JSON to the Kafka `kap` topic.
- Trains a scikit-learn `LinearRegression` model on historical one-minute AAPL data.
- Applies the model to Kafka micro-batches and writes enriched records to MongoDB.
- Provides configurable 1-minute-to-all-time candlestick windows in a Dash app.
- Provides a Streamlit chat interface that asks a local Ollama model to generate MongoDB aggregation pipelines.
- Includes a Docker Compose definition for the Apache Airflow 3 Celery executor stack.
- Includes Windows commands and notes for local Kafka, ZooKeeper, Spark, and MongoDB setup.

## Technology Stack

| Area | Technology |
|---|---|
| Language | Python |
| Data source | Yahoo Finance via `yfinance` |
| Streaming broker | Apache Kafka |
| Stream processing | PySpark Structured Streaming |
| Machine learning | scikit-learn `LinearRegression` |
| Storage | MongoDB and PyMongo |
| Dashboard | Dash and Plotly |
| Natural-language queries | Ollama, LangChain Ollama integration, Streamlit |
| Orchestration | Apache Airflow |
| Local infrastructure | Docker Compose, PostgreSQL, Redis |

## Repository Layout

| Path | Purpose |
|---|---|
| `kafka_producer/producer.py` | Downloads the latest AAPL minute and publishes it to Kafka. |
| `spark_app/train_model.py` | Downloads six days of one-minute AAPL history, trains a linear model, and writes `model.pkl`. |
| `spark_app/streaming_job.py` | Reads `kap`, predicts a price, and inserts records into MongoDB. |
| `spark_app/model.pkl` | Pretrained model artifact checked into the repository. |
| `real_time_dashboard/dashboard.py` | Dash candlestick dashboard on port `8050`. |
| `mongodb_agent/agent_streamlit.py` | Streamlit natural-language MongoDB interface on Streamlit's default port. |
| `mongodb_agent/query_aget.py` | Terminal-based MongoDB natural-language query client. |
| `dags/stock_analysis_dag.py` | Airflow DAG and service/topic sensors. |
| `docker-compose.yaml` | Apache Airflow 3 infrastructure with PostgreSQL and Redis. |
| `requirements.txt` | Python dependencies. |
| `project_image/` | Architecture and application screenshots. |

## Prerequisites

- Python 3.8 or newer
- Java compatible with your PySpark and Spark distributions
- Apache Kafka and ZooKeeper
- Apache Spark 3.5.x for the Kafka connector in the provided DAG
- MongoDB running at `localhost:27017`
- Ollama with the `llama3.2:latest` model
- Optional: Docker with Docker Compose for the Airflow stack

Create enough memory and disk capacity for Kafka, Spark, MongoDB, Airflow, and Ollama; the Docker Compose initialization expects at least 4 GB RAM and 10 GB disk.

## Installation

Clone the repository and create an isolated Python environment:

```bash
git clone https://github.com/alhasanmolla/Real_time_stock_analysis.git
cd Real_time_stock_analysis

python -m venv .venv
```

Activate it:

**Linux/macOS**

```bash
source .venv/bin/activate
```

**Windows PowerShell**

```powershell
.venv\Scripts\Activate.ps1
```

Install the Python dependencies:

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Install an Ollama model:

```bash
ollama pull llama3.2:latest
ollama serve
```

## Running the Pipeline

Run each long-lived service in its own terminal.

### 1. Start MongoDB

Start MongoDB through your operating system's normal service or installation method. Confirm that `mongodb://localhost:27017/` is reachable.

### 2. Start ZooKeeper and Kafka

For a Windows Kafka installation, use commands similar to:

```bat
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

Create the `kap` topic:

```bat
.\bin\windows\kafka-topics.bat --create --topic kap --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 3. Train the model

Run the training script from the repository root:

```bash
python spark_app/train_model.py
```

This writes `spark_app/model.pkl`. The streaming script currently loads `model.pkl` relative to the process working directory, so start it from `spark_app/` as documented below.

### 4. Start the Kafka producer

In another terminal:

```bash
python kafka_producer/producer.py
```

The producer downloads AAPL data every 60 seconds and publishes records shaped like:

```json
{
  "timestamp": "2025-08-20 15:59:00",
  "open": 229.31,
  "high": 229.45,
  "low": 229.18,
  "close": 229.40,
  "volume": 125000
}
```

### 5. Start Spark Streaming

For Spark 3.5.x with Scala 2.12, run from `spark_app/`:

```bash
cd spark_app
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 streaming_job.py
```

Adjust the Spark and Scala connector versions to match the installed Spark distribution.

### 6. Start the Dash dashboard

In a separate terminal:

```bash
python real_time_dashboard/dashboard.py
```

Open **http://localhost:8050**.

### 7. Start the MongoDB query agent

In another terminal:

```bash
streamlit run mongodb_agent/agent_streamlit.py
```

Open the URL printed by Streamlit, normally **http://localhost:8501**.

## MongoDB Data Schema

The Spark job uses:

- Database: `stock_db`
- Collection: `predictions`

Each document has the following fields:

| Field | Python/PySpark type | Description |
|---|---|---|
| `timestamp` | string | Source candle timestamp |
| `open` | float | Opening price |
| `high` | float | Highest price |
| `low` | float | Lowest price |
| `close` | float | Closing price |
| `volume` | integer | Trading volume |
| `predicted_price` | float | Linear-regression next-price prediction |
| `_id` | MongoDB ObjectId | Automatically generated document identifier |

Example:

```json
{
  "timestamp": "2025-08-20 15:59:00",
  "open": 229.31,
  "high": 229.45,
  "low": 229.18,
  "close": 229.40,
  "volume": 125000,
  "predicted_price": 229.52
}
```

## Dash Dashboard

The dashboard:

- Reads from `stock_db.predictions`.
- Refreshes every 60 seconds.
- Filters records by the selected relative time window.
- Displays OHLC data as a Plotly candlestick chart.
- Shows the latest close and predicted price.
- Supports 1 minute through 1 year, plus all-time, windows.

MongoDB must contain at least one prediction for the chart to render.

## Natural Language MongoDB Agent

The Streamlit agent sends a prompt to `llama3.2:latest` through a local Ollama server at `http://localhost:11434`. The model is asked to return a Python list of MongoDB aggregation stages, which the application parses and executes against `stock_db.predictions`.

Example prompts:

- “Show the 10 latest predictions.”
- “Show the average predicted price.”
- “Find records with a close price above 200.”
- “Return the highest close and its timestamp.”

The terminal alternative is:

```bash
python mongodb_agent/query_aget.py
```

The `query_aget.py` script has interactive `exit` and `quit` commands.

> LLM-generated aggregation pipelines should be treated as untrusted input. The current app executes model output directly and is intended for local development, not as an internet-exposed MongoDB administration interface.

## Apache Airflow

The checked-in Docker Compose file starts:

- PostgreSQL
- Redis
- Airflow API server
- Scheduler
- DAG processor
- Celery worker
- Triggerer
- Optional Flower UI

Start the stack:

```bash
docker compose up airflow-init
docker compose up -d
```

The Airflow UI is mapped to **http://localhost:8085**. The default development credentials initialized by the Compose file are `airflow` / `airflow`; change them before shared or production use.

If Docker requires a host user ID:

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose up airflow-init
docker compose up -d
```

The DAG ID is `stock_analysis_pipeline_with_topic_sensor`. Its sensors wait for ZooKeeper port `2181`, Kafka port `9092`, and the `kap` topic before running downstream tasks.

The DAG file contains Windows-only absolute paths and some script paths that differ from the repository layout. Before using the DAG, update `BASE_DIR`, Kafka `kafka_path`, Kafka topic-creation commands, and the producer/dashboard task paths in `dags/stock_analysis_dag.py`.

## Configuration

The repository currently uses mostly hard-coded local values:

| Setting | Default |
|---|---|
| Kafka broker | `localhost:9092` |
| Kafka topic | `kap` |
| MongoDB URI | `mongodb://localhost:27017/` |
| MongoDB database | `stock_db` |
| MongoDB collection | `predictions` |
| AAPL interval | 1 minute |
| Producer delay | 60 seconds |
| Model training history | 6 days, 1-minute bars |
| Ollama base URL | `http://localhost:11434` |
| Ollama model | `llama3.2:latest` |
| Dash port | `8050` |

## Screenshots

### Architecture

![Kafka architecture](project_image/kafka.jpg)

### Spark Dashboard

![Spark dashboard](project_image/spark_dashbord.jpg)

### Real-Time Dashboard

![Real-time dashboard](project_image/real_time_deshbord.jpg)

### MongoDB Agent

![MongoDB agent](project_image/mongodb_agent.jpg)

### MongoDB Database

![MongoDB database](project_image/mongodb_database.jpg)

## Troubleshooting

### Yahoo Finance returns no rows

Confirm that internet access is available and that AAPL market data is currently returned for the selected interval. `yfinance` may use delayed or unavailable data outside regular market hours.

### Kafka topic or connector errors

Verify ZooKeeper and Kafka are running, test port `9092`, and confirm that `kap` exists:

```bash
kafka-topics --bootstrap-server localhost:9092 --list
```

For PySpark, the Kafka connector version must match both Spark and Scala. A mismatch commonly produces `ClassNotFoundException` or package resolution errors.

### MongoDB connection errors

Start MongoDB and ensure the server listens on `localhost:27017`. Verify the database and collection after running the streaming job.

### Ollama model or connection errors

Run `ollama serve`, confirm the service on port `11434`, and verify the model:

```bash
ollama list
ollama pull llama3.2:latest
```

### Dashboard has no data

Wait for the producer and Spark streaming job to insert records, then refresh `http://localhost:8050`. Confirm that the MongoDB collection is not empty.

### Airflow cannot run local Windows executables

Use native Kafka/Spark services visible to the Airflow process or the containers, and replace Windows `.bat` commands and absolute `A:/` paths with environment-specific paths. The checked-in DAG is a local development example rather than a portable production deployment.

## Limitations and Future Improvements

- The model predicts the next target from the same five OHLCV features but does not include a true chronological holdout, validation pipeline, or retraining schedule.
- Yahoo Finance polling is an example data source and may not satisfy low-latency or exchange-grade production requirements.
- The producer and streaming components must be run as long-lived processes.
- The Docker Compose file covers Airflow, while Kafka, Spark, MongoDB, and Ollama remain external local services.
- Model, broker, database, and API endpoints are hard-coded.
- The natural-language agent executes generated MongoDB pipelines without a restricted allowlist.
- The repository does not include automated tests or CI configuration.
- Recommended next steps include environment-based configuration, containerized Kafka/Spark/MongoDB/Ollama services, data validation, model metrics, backtesting, alerting, authentication, and least-privilege database access.

## License

This project is licensed under the [MIT License](LICENSE).
