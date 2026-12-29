import psycopg2
from configs.settings import settings

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS social_events (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(128) UNIQUE NOT NULL,
    source_platform VARCHAR(64) NOT NULL,
    author_credibility NUMERIC(4, 3) DEFAULT 0.500,
    content_text TEXT NOT NULL,
    media_url TEXT,
    event_timestamp TIMESTAMPTZ NOT NULL,
    ingested_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS triage_assessments (
    id SERIAL PRIMARY KEY,
    event_id VARCHAR(128) NOT NULL REFERENCES social_events(event_id) ON DELETE CASCADE,
    risk_score NUMERIC(5, 4) NOT NULL,
    triage_status VARCHAR(20) NOT NULL,
    claim_summary TEXT,
    model_version VARCHAR(64) NOT NULL,
    assessed_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_social_events_ts ON social_events(event_timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_triage_status_score ON triage_assessments(triage_status, risk_score DESC);
"""


def init_schema() -> None:
    with psycopg2.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(SCHEMA_SQL)
        conn.commit()
    print("Database schema initialized successfully.")


if __name__ == "__main__":
    init_schema()
