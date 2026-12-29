# Real-Time Misinformation & Crisis Triage System

An event-driven, real-time misinformation detection and crisis triage pipeline combining **Redpanda/Kafka**, **PostgreSQL**, **Qdrant (RAG similarity lookup)**, **burst detection analytics**, and a **FastAPI** service layer.

## Architecture Overview

1. **Ingestion (`src/ingestion/producer.py`):** Streams social/news events to the `raw_social_events` topic.
2. **Triage & RAG Consumer (`src/ingestion/consumer.py`):** Consumes raw events, queries Qdrant (`fact_check_claims`) for semantic/lexical claim similarity, computes risk scores (`LOW`, `MEDIUM`, `HIGH`, `CRITICAL`), and persists lineage in PostgreSQL (`social_events` and `triage_assessments`).
3. **Alert Routing (`src/processing/alert_publisher.py`, `src/processing/alert_consumer.py`):** Uses PostgreSQL `DISTINCT ON` to fetch each event's latest assessment, publishes `HIGH`/`CRITICAL` alerts to `triage_alerts`, and consumes alerts downstream.
4. **Analytics (`src/analytics/burst_detector.py`, `src/analytics/triage_summary.py`):** Detects time-windowed platform risk bursts and generates summary reports.
5. **REST API (`src/api/main.py`):** Exposes `/health`, `/summary`, and `/alerts` endpoints via FastAPI.

## Quick Start

1. Initialize PostgreSQL schema: `python3 -m src.processing.init_db`
2. Seed Qdrant fact-check collection: `python3 -m src.models.vector_store`
3. Produce sample events: `python3 -m src.ingestion.producer`
4. Run RAG-enabled consumer: `python3 -m src.ingestion.consumer`
5. Publish high-severity alerts: `python3 -m src.processing.alert_publisher`
6. Consume alerts: `python3 -m src.processing.alert_consumer`
7. Run summary analytics: `python3 -m src.analytics.triage_summary`
8. Start the API: `uvicorn src.api.main:app --host 127.0.0.1 --port 8000 --reload`
