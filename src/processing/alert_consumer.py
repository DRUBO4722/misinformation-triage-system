import json
import signal
from kafka import KafkaConsumer
from configs.settings import settings

RUNNING = True


def handle_sigint(signum, frame) -> None:
    global RUNNING
    RUNNING = False


def consume_alerts(max_messages: int = 5) -> int:
    signal.signal(signal.SIGINT, handle_sigint)
    consumer = KafkaConsumer(
        settings.kafka_alerts_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="triage-alert-dispatcher-v01",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    consumed = 0
    try:
        print(f"Listening for alerts on topic '{settings.kafka_alerts_topic}'...")
        while RUNNING:
            for msg in consumer:
                if not RUNNING:
                    break
                alert = msg.value
                consumed += 1
                print(
                    f"[ALERT #{consumed}] event_id={alert.get('event_id')} | "
                    f"status={alert.get('triage_status')} | "
                    f"risk={float(alert.get('risk_score', 0.0)):.4f} | "
                    f"summary={alert.get('claim_summary')}"
                )
                if max_messages and consumed >= max_messages:
                    break
            if max_messages and consumed >= max_messages:
                break
    finally:
        consumer.close()

    print(f"Alert consumer stopped. Total alerts consumed: {consumed}")
    return consumed


if __name__ == "__main__":
    consume_alerts(max_messages=5)
