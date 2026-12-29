import json
from datetime import datetime, timezone
import psycopg2
from kafka import KafkaProducer
from configs.settings import settings


def fetch_high_severity_assessments(limit: int = 10) -> list[dict]:
    with psycopg2.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH latest_assessments AS (
                    SELECT DISTINCT ON (t.event_id)
                        t.id AS assessment_id,
                        t.event_id,
                        e.source_platform,
                        t.risk_score,
                        t.triage_status,
                        t.claim_summary,
                        t.model_version,
                        t.assessed_at
                    FROM triage_assessments t
                    JOIN social_events e ON t.event_id = e.event_id
                    ORDER BY t.event_id, t.assessed_at DESC, t.id DESC
                )
                SELECT
                    assessment_id,
                    event_id,
                    source_platform,
                    risk_score,
                    triage_status,
                    claim_summary,
                    model_version,
                    assessed_at
                FROM latest_assessments
                WHERE triage_status IN ('HIGH', 'CRITICAL')
                ORDER BY assessed_at DESC
                LIMIT %s;
                """,
                (limit,),
            )
            rows = cur.fetchall()

    alerts: list[dict] = []
    for r in rows:
        alerts.append(
            {
                "assessment_id": r[0],
                "event_id": r[1],
                "source_platform": r[2],
                "risk_score": float(r[3]),
                "triage_status": r[4],
                "claim_summary": r[5],
                "model_version": r[6],
                "assessed_at": r[7].isoformat() if r[7] else None,
                "published_at": datetime.now(timezone.utc).isoformat(),
            }
        )
    return alerts


def publish_alerts(limit: int = 10) -> int:
    alerts = fetch_high_severity_assessments(limit=limit)
    if not alerts:
        print("No HIGH or CRITICAL latest assessments found to publish.")
        return 0

    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    try:
        for alert in alerts:
            producer.send(
                settings.kafka_alerts_topic,
                key=alert["event_id"],
                value=alert,
            )
            print(
                f"Published latest alert | event_id={alert['event_id']} | "
                f"status={alert['triage_status']} | risk={alert['risk_score']:.4f}"
            )
        producer.flush()
    finally:
        producer.close()

    return len(alerts)


if __name__ == "__main__":
    total = publish_alerts(limit=10)
    print(f"Total unique latest alerts published to '{settings.kafka_alerts_topic}': {total}")
