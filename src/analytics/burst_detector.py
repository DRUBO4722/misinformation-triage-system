from datetime import datetime, timedelta, timezone
import psycopg2
from configs.settings import settings


def detect_platform_bursts(window_minutes: int = 30, min_high_risk_count: int = 2) -> list[dict]:
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=window_minutes)
    alerts: list[dict] = []

    with psycopg2.connect(settings.postgres_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    e.source_platform,
                    COUNT(*) AS total_events,
                    COUNT(*) FILTER (WHERE t.triage_status IN ('HIGH', 'CRITICAL')) AS high_risk_events,
                    COALESCE(AVG(t.risk_score), 0) AS avg_risk_score
                FROM social_events e
                JOIN triage_assessments t ON e.event_id = t.event_id
                WHERE t.assessed_at >= %s
                GROUP BY e.source_platform
                ORDER BY high_risk_events DESC, avg_risk_score DESC;
                """,
                (cutoff,),
            )
            rows = cur.fetchall()

    for platform, total_cnt, high_cnt, avg_risk in rows:
        avg_val = float(avg_risk)
        is_burst = (high_cnt >= min_high_risk_count) or (avg_val >= 0.65)
        alerts.append(
            {
                "source_platform": platform,
                "total_events": int(total_cnt),
                "high_risk_events": int(high_cnt),
                "avg_risk_score": round(avg_val, 4),
                "burst_detected": is_burst,
            }
        )

    return alerts


if __name__ == "__main__":
    results = detect_platform_bursts(window_minutes=30, min_high_risk_count=2)
    for item in results:
        print(item)
