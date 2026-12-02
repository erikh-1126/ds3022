#!/usr/bin/env python3

"""
Seismic Event Clusters (session windows by location name)

Reads the "seismic-backfill" topic (7 days, from seismic-backfill.py) and
groups earthquakes into clusters of activity per named location (the EMSC
Flynn region, e.g. "CENTRAL ITALY"), using SESSION windows on ORIGIN time.

Tuning knobs (all in event/origin time):
  GAP_MIN      a cluster stays open while each new quake in the same region
               lands within GAP_MIN of the previous one; a longer quiet gap
               ends it.
  MAX_SPAN_HR  hard cap on a cluster's total length, so a region with steady
               background activity is split into chunks instead of one
               endless cluster.
  MIN_EVENTS   clusters with fewer quakes are "small activity that does not
               cluster" and are closed silently.
  MIN_MAG      ignore quakes below this magnitude entirely (None = keep all).
  GRACE_MIN    wall-clock wait for late EMSC reports before closing a cluster.

Two phases:
  1. History: replay the whole topic, print every cluster already closed.
  2. Live:    keep consuming; once a second, close and print any cluster whose
              window has passed (now - GRACE_MIN).

Each event appears in Kafka several times (create, updates, backfill), so open
events are stored by unid: duplicates collapse and the latest magnitude wins.
"""

import os
import json
import logging
from datetime import datetime, timezone
from collections import defaultdict
from confluent_kafka import TopicPartition, OFFSET_BEGINNING
from quixstreams import Application

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092")
# NOTE: HISTORY_HOURS must cover the topic's time span. For the live "seismic" topic, use 24.
TOPIC = "seismic-backfill"

# ---- window / grouping knobs ---------------------------------------------
GAP_MIN = 60            # inactivity gap that ends a cluster
MAX_SPAN_HR = 12        # longest a single cluster may run before it is split
MIN_EVENTS = 3          # smallest cluster worth printing
MIN_MAG = None          # e.g. 2.5 to drop micro-quakes; None keeps everything
GRACE_MIN = 30          # how long to wait for late reports before closing
HISTORY_HOURS = 24 * 7  # ignore events older than this (matches the 7-day backfill)
# ---------------------------------------------------------------------------

GAP_SEC, MAX_SPAN_SEC = GAP_MIN * 60, MAX_SPAN_HR * 3600

# Log to the console and to a local file next to this script
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "seismic_events.log")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler()])
log = logging.getLogger("seismic_events")

# Kafka app; offsets are never committed, so every run replays the full history
app = Application(
    broker_address=KAFKA_BROKER,
    consumer_group="seismic-events",
    auto_offset_reset="earliest",
    consumer_extra_config={"broker.address.family": "v4", "enable.auto.commit": False},
)

open_events = {}   # unid -> (origin_ts, location, mag) for events in not-yet-closed clusters
emitted = {}       # unid -> origin_ts for events already reported (ignore their later updates)
watermark = None   # clusters ending before this are closed; None until history is replayed


# Clusters are keyed by the EMSC region name, normalised so case/spacing differences merge
def location(p):
    return " ".join(p["flynn_region"].upper().split())


# Group open events by location, sort by origin time, and split a cluster when the
# gap to the previous quake exceeds GAP_SEC or the cluster would exceed MAX_SPAN_SEC.
# Yields (location, [(ts, unid, mag), ...]).
def build_clusters():
    by_loc = defaultdict(list)
    for unid, (ts, loc, mag) in open_events.items():
        by_loc[loc].append((ts, unid, mag))
    for loc, evs in by_loc.items():
        evs.sort()
        cluster = [evs[0]]
        for e in evs[1:]:
            if e[0] - cluster[-1][0] > GAP_SEC or e[0] - cluster[0][0] > MAX_SPAN_SEC:
                yield loc, cluster
                cluster = [e]
            else:
                cluster.append(e)
        yield loc, cluster


# A cluster's window closes at its last quake + gap, or at its span cap, whichever is first
def cluster_end(evs):
    return min(evs[-1][0] + GAP_SEC, evs[0][0] + MAX_SPAN_SEC)


# Log one cluster as a single row
def print_cluster(loc, evs):
    fmt = lambda ts: datetime.fromtimestamp(ts, timezone.utc).strftime("%m-%d %H:%M")
    start, end = evs[0][0], evs[-1][0]
    dur = int(end - start) // 60
    mags = [m for _, _, m in evs if m is not None]
    stats = f"max_mag={max(mags):3.1f} avg_mag={sum(mags) / len(mags):3.1f}" if mags else "max_mag= -  avg_mag= - "
    log.info(f"{fmt(start)} -> {fmt(end)} UTC | {dur // 60:3d}h{dur % 60:02d}m "
             f"| events={len(evs):3d} | {stats} | {loc}")


# Close every cluster whose window ends at or before `wm`; print those with at
# least MIN_EVENTS (oldest first) and move their events to `emitted`
def emit_closed(wm):
    global watermark
    watermark = wm
    closed = [(loc, evs) for loc, evs in build_clusters() if cluster_end(evs) <= wm]
    for loc, evs in sorted(closed, key=lambda c: c[1][0][0]):
        if len(evs) >= MIN_EVENTS:
            print_cluster(loc, evs)
        for ts, unid, _ in evs:
            del open_events[unid]
            emitted[unid] = ts
    # Forget reported events once they age out of the history horizon
    cutoff = datetime.now(timezone.utc).timestamp() - HISTORY_HOURS * 3600
    for unid in [u for u, ts in emitted.items() if ts < cutoff]:
        del emitted[unid]


# Add one Kafka message to the open events; return True if it was kept
def handle(raw):
    try:
        p = json.loads(raw)["data"]["properties"]
        ts = datetime.fromisoformat(p["time"].replace("Z", "+00:00")).timestamp()
        unid, loc, mag = p["unid"], location(p), p.get("mag")
    except (KeyError, ValueError, TypeError, AttributeError) as e:
        log.warning(f"skipping malformed message: {e}")
        return False

    if ts < datetime.now(timezone.utc).timestamp() - HISTORY_HOURS * 3600 or unid in emitted:
        return False
    # Below the magnitude floor: drop it (and un-count it if an update revised it down)
    if MIN_MAG is not None and (mag is None or mag < MIN_MAG):
        open_events.pop(unid, None)
        return False
    # Late = its cluster would already be closed, and it doesn't touch any still-open quake there
    if (watermark is not None and unid not in open_events and ts + GAP_SEC <= watermark
            and not any(l == loc and abs(t - ts) <= GAP_SEC for t, l, _ in open_events.values())):
        log.info(f"LATE, dropped: {unid} M{mag} origin {p['time']} ({loc})")
        return False
    open_events[unid] = (ts, loc, mag)
    return True


# Poll once; return the message value, or None if the topic is idle
def poll_value(consumer):
    msg = consumer.poll(timeout=1.0)
    if msg is None:
        return None
    if msg.error():
        log.error(f"Kafka error: {msg.error()}")
        return b""
    return msg.value()


# Replay history, print closed clusters, then stream live clusters until Ctrl-C
def run():
    now = lambda: datetime.now(timezone.utc).timestamp()
    try:
        with app.get_consumer() as consumer:
            # Assign every partition at offset 0 directly (no group rebalance, no commits)
            parts = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
            consumer.assign([TopicPartition(TOPIC, p, OFFSET_BEGINNING) for p in parts])
            log.info(f"Replaying '{TOPIC}' ({len(parts)} partitions) on {KAFKA_BROKER}")

            # Phase 1: read until a 1 s poll comes back empty (history exhausted)
            msgs = 0
            while (value := poll_value(consumer)) is not None:
                if value:
                    msgs += handle(value)
            log.info(f"History: {msgs} messages kept -> {len(open_events)} distinct events")
            log.info(f"Clusters: >= {MIN_EVENTS} quakes per region, gap > {GAP_MIN} min or "
                     f"span > {MAX_SPAN_HR} h splits, min_mag={MIN_MAG}")
            emit_closed(now() - GRACE_MIN * 60)

            # Phase 2: keep consuming; close clusters by wall clock minus grace
            log.info(f"--- live: clusters print {GAP_MIN + GRACE_MIN} min after their last quake ---")
            while True:
                if value := poll_value(consumer):
                    handle(value)
                emit_closed(now() - GRACE_MIN * 60)
    except KeyboardInterrupt:
        log.info("Stopped")
    except Exception as e:
        log.exception(f"Error consuming from Kafka: {e}")


if __name__ == "__main__":
    run()
