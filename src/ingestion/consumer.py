import json
import signal
from datetime import datetime
from kafka import KafkaConsumer
import psycopg2
from qdrant_client import QdrantClient
from configs.settings import settings
from src.models.vector_store import embed_text

MODEL_VERSION = "triage-heuristic-rag-v0.2"
RUNNING = True

HIGH_RISK_KEYWORDS = [
    "unconfirmed",
    "leaked",
    "miracle",
    "cures",
    "emergency evacuation",
    "froze all accounts",
    "share immediately",
]


def handle_sigint(signum, frame) -> None:
    global RUNNING
    RUNNING = False


def lookup_fact_check(qdrant_client: QdrantClient, text: str) -> dict | None:
    collection_name = settings.qdrant_collection
    existing = [c.name for c in qdrant_client.get_collections().collections]
    if collection_name not in existing:
        return None

    query_vec = embed_text(text)
    resp = qdrant_client.query_points(
        collection_name=collection_name,
        query=query_vec,
        limit=1,
    )
    if not resp.points:
        return None

    top = resp.points[0]
    payload = top.payload or {}
    return {
        "score": float(top.score or 0.0),
        "verdict": payload.get("verdict", "UNKNOWN"),
        "source": payload.get("source", "FactCheckDB"),
    }


def score_event(event: dict, fact_match: dict | None) -> tuple[float, str, str]:
    text = (event.get("content_text") or "").strip()
    cred = float(event.get("author_credibility") or 0.5)
    has_media = bool(event.get("media_url"))
    lowered = text.lower()

    keyword_hits = sum(1 for kw in HIGH_RISK_KEYWORDS if kw in lowered)
    credibility_risk = max(0.0, min(1.0, 1.0 - cred))
    keyword_risk = min(1.0, keyword_hits * 0.35)
    media_risk = 0.15 if has_media else 0.0

    rag_boost = 0.0
    verdict_tag = ""
    if fact_match and fact_match["score"] >= 0.45:
        verdict = fact_match["verdict"]
        if verdict in ("FALSE", "FALSE_HEALTH_CLAIM", "UNVERIFIED_RUMOR"):
            rag_boost = min(0.25, fact_match["score"] * 0.25)
            verdict_tag = f" [RAG:{verdict} ({fact_match['score']:.2f})]"

    raw_score = (0.40 * credibility_risk) + (0.35 * keyword_risk) + (0.10 * media_risk) + rag_boost
    risk_score = round(max(0.0, min(0.9999, raw_score)), 4)

    if risk_score >= 0.75:
        status = "CRITICAL"
    elif risk_score >= 0.50:
        status = "HIGH"
    elif risk_score >= 0.25:
        status = "MEDIUM"
    else:
        status = "LOW"

    base_summary = text[:130] + ("..." if len(text) > 130 else "")
    claim_summary = f"{base_summary}{verdict_tag}"
    return risk_score, status, claim_summary


def persist_event_and_assessment(conn, event: dict, risk_score: float, status: str, claim_summary: str) -> None:
    event_ts = datetime.fromisoformat(event["event_timestamp"])
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO social_events (
                event_id, source_platform, author_credibility,
                content_text, media_url, event_timestamp
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING;
            """,
            (
                event["event_id"],
                event["source_platform"],
                event.get("author_credibility", 0.5),
                event["content_text"],
                event.get("media_url"),
                event_ts,
            ),
        )
        cur.execute(
            """
            INSERT INTO triage_assessments (
                event_id, risk_score, triage_status, claim_summary, model_version
            )
            VALUES (%s, %s, %s, %s, %s);
            """,
            (
                event["event_id"],
                risk_score,
                status,
                claim_summary,
                MODEL_VERSION,
            ),
        )
    conn.commit()


def run_consumer(max_messages: int | None = None) -> None:
    signal.signal(signal.SIGINT, handle_sigint)
    consumer = KafkaConsumer(
        settings.kafka_raw_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="triage-worker-rag-v02",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
    qdrant_client = QdrantClient(host=settings.qdrant_host, port=settings.qdrant_port)

    processed = 0
    with psycopg2.connect(settings.postgres_dsn) as conn:
        print(f"Listening on topic '{settings.kafka_raw_topic}' with RAG enabled...")
        while RUNNING:
            for msg in consumer:
                if not RUNNING:
                    break
                event = msg.value
                fact_match = lookup_fact_check(qdrant_client, event.get("content_text", ""))
                risk_score, status, claim_summary = score_event(event, fact_match)
                persist_event_and_assessment(conn, event, risk_score, status, claim_summary)
                processed += 1
                print(
                    f"[{processed}] {event['event_id']} | "
                    f"platform={event['source_platform']} | "
                    f"risk={risk_score:.4f} | status={status} | summary={claim_summary}"
                )
                if max_messages and processed >= max_messages:
                    break
            if max_messages and processed >= max_messages:
                break

    consumer.close()
    qdrant_client.close()
    print(f"Consumer stopped. Total processed: {processed}")


if __name__ == "__main__":
    run_consumer(max_messages=5)
