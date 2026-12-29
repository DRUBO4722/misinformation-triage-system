import json
import random
import time
import uuid
from datetime import datetime, timezone
from kafka import KafkaProducer
from configs.settings import settings

SAMPLE_EVENTS = [
    {
        "source_platform": "x_stream",
        "author_credibility": 0.22,
        "content_text": "BREAKING: Unconfirmed viral clip claims central bank froze all accounts tonight. Share immediately!",
        "media_url": "https://example.com/media/clip_9821.mp4",
    },
    {
        "source_platform": "telegram_public",
        "author_credibility": 0.15,
        "content_text": "Leaked memo allegedly shows emergency evacuation order in northern coastal district within 2 hours.",
        "media_url": "https://example.com/media/doc_scan_44.jpg",
    },
    {
        "source_platform": "news_wire",
        "author_credibility": 0.92,
        "content_text": "Meteorological agency issues standard seasonal wind advisory for coastal ferry routes tomorrow morning.",
        "media_url": None,
    },
    {
        "source_platform": "reddit_live",
        "author_credibility": 0.58,
        "content_text": "Users reporting intermittent payment gateway timeouts during peak evening checkout hours.",
        "media_url": None,
    },
    {
        "source_platform": "x_stream",
        "author_credibility": 0.18,
        "content_text": "Miracle salt drink cures viral respiratory infection overnight—doctors hiding this simple trick!",
        "media_url": "https://example.com/media/reel_771.mp4",
    },
]


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )


def build_event() -> dict:
    template = random.choice(SAMPLE_EVENTS)
    event_id = f"evt_{uuid.uuid4().hex[:12]}"
    return {
        "event_id": event_id,
        "source_platform": template["source_platform"],
        "author_credibility": template["author_credibility"],
        "content_text": template["content_text"],
        "media_url": template["media_url"],
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def stream_events(count: int = 5, interval_sec: float = 1.0) -> None:
    producer = create_producer()
    try:
        for idx in range(count):
            event = build_event()
            producer.send(
                settings.kafka_raw_topic,
                key=event["event_id"],
                value=event,
            )
            producer.flush()
            print(f"[{idx + 1}/{count}] Sent {event['event_id']} ({event['source_platform']})")
            if idx < count - 1:
                time.sleep(interval_sec)
    finally:
        producer.close()


if __name__ == "__main__":
    stream_events(count=5, interval_sec=0.5)
