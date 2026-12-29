from fastapi import FastAPI, Query
import psycopg2
from configs.settings import settings
from src.analytics.burst_detector import detect_platform_bursts

app = FastAPI(
    title="Real-Time Misinformation & Crisis Triage API",
    version="0.1.0",
)


@app.get("/health")
def health_check() -> dict:
    return {"status": "ok", "service": "misinformation-triage-api"}


@app.get("/summary")
def get_summary(window_minutes: int = Query(default=120, ge=5, le=1440)) -> dict:
    with psycopg2.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM social_events;")
            total_events = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM triage_assessments;")
            total_assessments = cur.fetchone()[0]

            cur.execute(
                """
                WITH latest AS (
                    SELECT DISTINCT ON (event_id) event_id, triage_status, risk_score
                    FROM triage_assessments
                    ORDER BY event_id, assessed_at DESC, id DESC
                )
                SELECT triage_status, COUNT(*), ROUND(AVG(risk_score)::numeric, 4)
                FROM latest
                GROUP BY triage_status
                ORDER BY triage_status;
                """
            )
            status_rows = cur.fetchall()

    return {
        "total_events": int(total_events),
        "total_assessments": int(total_assessments),
        "status_breakdown": [
            {"status": r[0], "count": int(r[1]), "avg_risk_score": float(r[2])}
            for r in status_rows
        ],
        "platform_bursts": detect_platform_bursts(window_minutes=window_minutes, min_high_risk_count=2),
    }


@app.get("/alerts")
def get_alerts(limit: int = Query(default=10, ge=1, le=100)) -> dict:
    with psycopg2.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH latest AS (
                    SELECT DISTINCT ON (t.event_id)
                        t.event_id,
                        e.source_platform,
                        t.triage_status,
                        t.risk_score,
                        t.claim_summary,
                        t.model_version,
                        t.assessed_at
                    FROM triage_assessments t
                    JOIN social_events e ON t.event_id = e.event_id
                    ORDER BY t.event_id, t.assessed_at DESC, t.id DESC
                )
                SELECT event_id, source_platform, triage_status, risk_score, claim_summary, model_version, assessed_at
                FROM latest
                WHERE triage_status IN ('CRITICAL', 'HIGH')
                ORDER BY risk_score DESC, assessed_at DESC
                LIMIT %s;
                """,
                (limit,),
            )
            rows = cur.fetchall()

    return {
        "count": len(rows),
        "alerts": [
            {
                "event_id": r[0],
                "source_platform": r[1],
                "triage_status": r[2],
                "risk_score": float(r[3]),
                "claim_summary": r[4],
                "model_version": r[5],
                "assessed_at": r[6].isoformat() if r[6] else None,
            }
            for r in rows
        ],
    }
