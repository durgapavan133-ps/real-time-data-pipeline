# Real-Time Data Engineering Pipeline

Validate, transform and persist incoming sales events from NDJSON, HTTP batches or an optional Kafka consumer. This local implementation demonstrates streaming ETL, replay protection and data-quality tracking.

## Architecture

```mermaid
flowchart LR
    Client --> API[FastAPI]
    API --> Logic[Domain logic]
    Logic --> Data[Model or persistent storage]
```

## Features and examples

- Normalize categories and timezone-aware timestamps.
- Deduplicate by event ID in SQLite; persist invalid records to a dead-letter table.
- Expose aggregate revenue and ingestion counts.
- Run the optional Kafka adapter with `pip install kafka-python` and a locally configured broker (`KAFKA_BOOTSTRAP`, `KAFKA_TOPIC`). Offsets commit after persistence; redeliveries are deduplicated for valid messages.

```bash
python app.py --file sample.ndjson
curl http://localhost:8000/analytics
```

SQLite is an educational local sink, not a distributed data warehouse. The Kafka adapter was not validated against a live broker. Data source is a fictional sample; no customer data included.

## Setup

Python 3.11 or 3.12 recommended.

```bash
python -m venv .venv
# Activate the environment (Windows: .venv\Scripts\activate; macOS/Linux: source .venv/bin/activate)
pip install -r requirements.txt
uvicorn app:app --host 127.0.0.1 --port 8000
```

Open http://127.0.0.1:8000/docs for interactive API requests.

## Automated tests

```bash
python -m unittest discover -v
```

## Docker

```bash
docker build -t real-time-data-pipeline .
docker run --rm -p 127.0.0.1:8000:8000 real-time-data-pipeline
```

Local educational project; do not deploy publicly without authentication, access controls and security review. The code was AI-assisted; review, modify and understand it before representing it as your own work.
