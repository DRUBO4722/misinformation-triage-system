# Real-Time Misinformation & Crisis Triage System

An end-to-end streaming data pipeline that ingests social media crisis events, performs semantic RAG fact-check matching, detects platform activity bursts, persists triage assessments, and exposes real-time analytics via FastAPI and Streamlit.

## Architecture & Tech Stack
- **Streaming:** Redpanda (Kafka-compatible broker)
- **Storage & Lineage:** PostgreSQL
- **Vector Search (RAG):** Qdrant with `sentence-transformers` (`all-MiniLM-L6-v2`, 384-dim embeddings)
- **API Layer:** FastAPI (`/health`, `/summary`, `/alerts`)
- **Dashboard:** Streamlit live monitoring UI
- **Containerization:** Docker & Docker Compose

## Quick Start (Docker Compose)

Run the full stack (`postgres`, `qdrant`, `redpanda`, `api`, `dashboard`) with a single command:

```bash
docker compose up --build -d
```

- **FastAPI Docs:** `http://localhost:8000/docs`
- **Streamlit Dashboard:** `http://localhost:8501`
- **Qdrant Dashboard:** `http://localhost:6333/dashboard`

## Local Development

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 1. Seed Qdrant with semantic fact-check claims
python3 -m src.models.vector_store

# 2. Start FastAPI backend
uvicorn src.api.main:app --host 127.0.0.1 --port 8000 --reload

# 3. Start Streamlit dashboard (in another terminal)
streamlit run src/dashboard/app.py
```

## Key Features
- Real-time streaming ingestion and automated crisis triage
- Semantic similarity search against verified fact-check claims
- Sliding-window platform burst detection analytics
- REST API and interactive dashboard for monitoring `HIGH` and `CRITICAL` alerts
