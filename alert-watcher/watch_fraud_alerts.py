import json
import os
import sys
from datetime import datetime, timezone

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
TOPIC = os.environ.get("FRAUD_ALERTS_TOPIC", "fraud-alerts")

RED = "\033[91m"
YELLOW = "\033[93m"
MAGENTA = "\033[95m"
BOLD = "\033[1m"
RESET = "\033[0m"

BANNER = "=" * 60


def classify_alert(reason: str) -> tuple:
    """Returns (color, header) based on which Flink rule set flag_reason."""
    if reason.startswith("account status="):
        return YELLOW, "⚠️  FRAUD ALERT — HIGH-RISK ACCOUNT"
    if reason.startswith("2 cashouts within"):
        return MAGENTA, "⚡ FRAUD ALERT — HIGH FREQUENCY"
    if reason.startswith("amount exceeds"):
        return RED, "\U0001F6A8 FRAUD ALERT — HIGH AMOUNT"
    return RED, "\U0001F6A8 FRAUD ALERT"


def format_alert(event: dict) -> str:
    detected_at = event.get("ingestion_time", datetime.now(timezone.utc).isoformat())
    amount = event.get("amount")
    amount_str = f"${amount:,.2f}" if isinstance(amount, (int, float)) else str(amount)
    reason = event.get("flag_reason", "")
    color, header = classify_alert(reason)

    lines = [
        f"{color}{BOLD}{BANNER}{RESET}",
        f"{color}{BOLD}{header}{RESET}",
        f"{color}{BOLD}{BANNER}{RESET}",
        f"Detected at:   {detected_at}",
        f"Event ID:      {event.get('event_id')}",
        f"User ID:       {event.get('user_id')}",
        f"Amount:        {amount_str} {event.get('currency', '')}",
        f"Method:        {event.get('cashout_method')}",
        f"Reason:        {reason}",
        f"{color}{BOLD}{BANNER}{RESET}",
        "",
    ]
    return "\n".join(lines)


def main():
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "fraud-alert-watcher",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe([TOPIC])

    print(f"watching {TOPIC} on {KAFKA_BOOTSTRAP_SERVERS} for fraud alerts...\n")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"consumer error: {msg.error()}", file=sys.stderr)
                continue

            event = json.loads(msg.value())
            print(format_alert(event))
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
