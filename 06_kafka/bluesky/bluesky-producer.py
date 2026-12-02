import websocket
import json
import os
import logging
from datetime import datetime
from functools import partial
from quixstreams import Application
from quixstreams.models import TopicConfig

"""
This script demonstrates how to use a Kafka producer to stream real-time
events from Bluesky Jetstream to a Kafka topic.

NOTE that it does not parse/consume messages, it publishes/produces them to Kafka.
A single producer is opened once (outside the message loop) and reused for every message.
"""

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092")
JETSTREAM_URL = "wss://jetstream2.us-west.bsky.network/subscribe?wantedCollections=app.bsky.feed.post"
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bluesky-producer.log")

# Log to a local file and to the console
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()],
)
log = logging.getLogger("bluesky-producer")

app = Application(
    broker_address=KAFKA_BROKER,
    producer_extra_config={
        "broker.address.family": "v4",
        # Batch settings for better throughput
        "linger.ms": 5,  # Wait up to 5ms to batch messages
        "batch.size": 100000,  # Batch up to 100KB
    }
)

# Declaring the topic also creates it on the brokers if it doesn't exist (quixstreams 3.x)
topic = app.topic(
    name="bluesky-events",
    value_serializer="json",
    config=TopicConfig(
        num_partitions=1,
        replication_factor=3,
    )
)

message_count = 0
start_time = datetime.now()


def on_message(producer, ws, message):
    """Produce one Jetstream post event to Kafka using the shared, long-lived producer."""
    global message_count
    try:
        data = json.loads(message)
        # Jetstream also sends 'identity'/'account' events with no commit; skip them
        commit = data.get("commit")
        if not commit:
            log.debug("Skipping non-commit event: kind=%s", data.get("kind"))
            return

        serialized = topic.serialize(key=commit["rev"], value=data)
        producer.produce(topic=topic.name, key=serialized.key, value=serialized.value)
        message_count += 1

        # Report rate every 100 messages
        if message_count % 100 == 0:
            elapsed = (datetime.now() - start_time).total_seconds()
            if elapsed > 0:
                log.info("Rate: %.2f msg/sec (total: %d)", message_count / elapsed, message_count)
    except Exception:
        # Log and keep streaming; one bad message shouldn't kill the producer
        log.exception("Failed to produce message")


def on_error(ws, error):
    """Log websocket errors (connection drops, callback failures, etc.)."""
    log.error("WebSocket error: %s", error)


def on_close(ws, close_status_code, close_msg):
    """Log websocket closure; flushing is handled by the producer context manager."""
    log.info("WebSocket closed (code=%s, msg=%s)", close_status_code, close_msg)


def main():
    """Open one producer for the whole run, then stream Jetstream into it."""
    # Context manager flushes and closes the producer on exit (normal, error, or Ctrl+C)
    with app.get_producer() as producer:
        ws = websocket.WebSocketApp(
            JETSTREAM_URL,
            on_message=partial(on_message, producer),  # hand the shared producer to the callback
            on_error=on_error,
            on_close=on_close,
        )
        ws.run_forever()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        log.info("Interrupted by user")
    except Exception:
        log.exception("Producer crashed")
    finally:
        log.info("Total messages produced: %d", message_count)
