import psycopg2
from configs.settings import settings
from src.analytics.burst_detector import detect_platform_bursts


def print_triage_summary(limit_alerts: int = 5) -> None:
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
                SELECT event_id, source_platform, triage_status, risk_score, claim_summary, model_version
                FROM latest
                WHERE triage_status IN ('CRITICAL', 'HIGH')
                ORDER BY risk_score DESC, assessed_at DESC
                LIMIT %s;
                """,
                (limit_alerts,),
            )
            top_alerts = cur.fetchall()

    print("=== TRIAGE SYSTEM SUMMARY ===")
    print(f"Total Social Events : {total_events}")
    print(f"Total Assessments   : {total_assessments}")
    print("\n--- Latest Status Breakdown ---")
    for status, cnt, avg_risk in status_rows:
        print(f"  {status:<10} | count={cnt:<3} | avg_risk={float(avg_risk):.4f}")

    print("\n--- Top High/Critical Events ---")
    for ev_id, platform, status, risk, summary, ver in top_alerts:
        print(f"  [{status}] {ev_id} ({platform}) risk={float(risk):.4f} [{ver}] -> {summary}")

    print("\n--- Platform Burst Check (30m) ---")
    for burst in detect_platform_bursts(window_minutes=30, min_high_risk_count=2):
        print(
            f"  {burst['source_platform']:<16} | events={burst['total_events']:<2} | "
            f"high_risk={burst['high_risk_events']:<2} | avg={burst['avg_risk_score']:.4f} | "
            f"burst={burst['burst_detected']}"
        )


if __name__ == "__main__":
    print_triage_summary(limit_alerts=5)
