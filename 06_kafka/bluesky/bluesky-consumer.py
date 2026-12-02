from quixstreams import Application
import json
import redis
import logging
import os
import time
from collections import Counter

def main():
    app = Application(
        broker_address="127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092",
        loglevel="DEBUG",
        consumer_group="kafka-stream-counter",
        auto_offset_reset="earliest",
        producer_extra_config={
            # Resolve localhost to 127.0.0.1 to avoid IPv6 issues
            "broker.address.family": "v4",
        }
    )

    with app.get_consumer() as consumer:
        consumer.subscribe(["bluesky-events"])

        while True:
            msg = consumer.poll(1)

            if msg is None:
                print("Waiting...")
            elif msg.error() is not None:
                raise Exception(msg.error())
            else:
                key = msg.key().decode("utf8")
                value = json.loads(msg.value())
                offset = msg.offset()

                # get out the "type" key from the value
                operation = value['commit']['operation']
                
                # Only process if change_type is not None
                if operation is not None:
                    # Tally in memory; Redis is only written once per batch
                    pending[operation] += 1
                else:
                    log.warning("%s %s - no 'operation' field in message", offset, key)

                # Track the newest message; its offset is stored only after its batch lands in Redis
                batch["last_msg"] = msg
                batch["size"] += 1
                if batch["size"] >= BATCH_SIZE or time.monotonic() - batch["started"] >= BATCH_SECONDS:
                    flush_batch(consumer)


# --- Batch/Redis setup (module globals, resolved when main() runs) ---
REDIS_KEY = "bluesky:operations"  # one hash: field = operation, value = count
BATCH_SIZE = 100                  # flush after this many messages...
BATCH_SECONDS = 2.0               # ...or after this many seconds, whichever comes first
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bluesky-consumer.log")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()],
)
log = logging.getLogger("bluesky-consumer")

# One Redis connection for the whole run (not one per message)
redis_client = redis.Redis(host="127.0.0.1", port=6379, db=0, decode_responses=True)
pending = Counter()  # operation -> count not yet written to Redis
batch = {"size": 0, "last_msg": None, "started": time.monotonic()}


def flush_batch(consumer):
    """Write pending counts to Redis in one pipelined MULTI/EXEC, then store the batch's offset."""
    if batch["size"] == 0:
        return
    try:
        pipe = redis_client.pipeline()  # transactional: all increments apply together or not at all
        for operation, count in pending.items():
            pipe.hincrby(REDIS_KEY, operation, count)
        pipe.execute()
    except redis.RedisError:
        # Keep the batch in memory and retry on the next message; offsets stay unstored
        log.exception("Redis write failed; will retry %d pending messages", batch["size"])
        return

    # Only now is it safe to mark these messages consumed (at-least-once into Redis)
    consumer.store_offsets(batch["last_msg"])
    log.info("Flushed %d messages to Redis: %s", batch["size"], dict(pending))
    pending.clear()
    batch.update(size=0, last_msg=None, started=time.monotonic())


def report():
    """Print the running total of each operation stored in Redis."""
    try:
        counts = redis_client.hgetall(REDIS_KEY)
        for operation, count in sorted(counts.items(), key=lambda kv: -int(kv[1])):
            print(f"Type: {operation} | Count: {count}")
        print(f"Total: {sum(int(c) for c in counts.values())}")
    except redis.RedisError:
        log.exception("Could not read report from Redis")
    finally:
        redis_client.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        # Any unflushed batch is dropped; its offsets weren't stored, so it is re-read next run
        log.info("Interrupted; %d unflushed messages will be reprocessed next run", batch["size"])
    except Exception:
        log.exception("Consumer crashed")
    finally:
        report()
