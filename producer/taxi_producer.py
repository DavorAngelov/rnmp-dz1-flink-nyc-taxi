"""
Sends NYC Yellow Taxi trips to Kafka in pickup-time order, simulating real time.

Key = pickup zone, event time = pickup_ts. A fraction of the trips is sent late by up to
--max-delay-sec of data time; the Flink watermark uses the same bound.
"""
import argparse
import heapq
import json
import random
import time
from datetime import timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

DATA_FILE = Path(__file__).resolve().parent.parent / "data" / "yellow_tripdata_2026-09.parquet"
COLUMNS = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
           "passenger_count", "trip_distance", "fare_amount", "tip_amount", "total_amount", "payment_type"]
MAX_FARE = 1000
MAX_DISTANCE_MI = 200
PROGRESS_EVERY = 5000


def parse_args():
    p = argparse.ArgumentParser(description="NYC Yellow Taxi Kafka producer")
    p.add_argument("--file", default=str(DATA_FILE))
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="taxi-trips")
    p.add_argument("--partitions", type=int, default=4)
    p.add_argument("--start", default="2026-09-15", help="first pickup time (inclusive)")
    p.add_argument("--end", default="2026-09-16", help="last pickup time (exclusive)")
    p.add_argument("--speedup", type=float, default=60.0,
                   help="data seconds per real second (60 = 1 h of data per minute); 0 = as fast as possible")
    p.add_argument("--disorder-ratio", type=float, default=0.2, help="fraction of trips sent late")
    p.add_argument("--max-delay-sec", type=float, default=120.0, help="max lateness in data seconds")
    p.add_argument("--limit", type=int, default=0, help="send at most N trips (0 = all)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--create-only", action="store_true", help="only create the topic and exit")
    p.add_argument("--recreate-topic", action="store_true", help="delete the topic first")
    args = p.parse_args()
    if not 0 <= args.disorder_ratio <= 1:
        p.error("--disorder-ratio must be between 0 and 1")
    if args.max_delay_sec < 0 or args.speedup < 0 or args.limit < 0 or args.partitions < 1:
        p.error("--max-delay-sec, --speedup and --limit must not be negative, --partitions must be positive")
    return args


def load_trips(path, start, end):
    df = pd.read_parquet(path, columns=COLUMNS)
    t = df["tpep_pickup_datetime"]
    df = df[(t >= start) & (t < end)]
    df = df[(df["fare_amount"] > 0) & (df["fare_amount"] < MAX_FARE)
            & (df["trip_distance"] >= 0) & (df["trip_distance"] < MAX_DISTANCE_MI)
            & (df["tpep_dropoff_datetime"] >= df["tpep_pickup_datetime"])]
    return df.sort_values("tpep_pickup_datetime", kind="stable").reset_index(drop=True)


def to_millis(ts):
    # TLC times are NYC local time without a zone; treating them as UTC keeps the original clock time.
    return int(ts.replace(tzinfo=timezone.utc).timestamp() * 1000)


def to_message(row):
    return {
        "pickup_zone": int(row.PULocationID),
        "dropoff_zone": int(row.DOLocationID),
        "pickup_ts": to_millis(row.tpep_pickup_datetime),
        "dropoff_ts": to_millis(row.tpep_dropoff_datetime),
        "pickup_time": row.tpep_pickup_datetime.isoformat(),
        "passenger_count": 0 if pd.isna(row.passenger_count) else int(row.passenger_count),
        "trip_distance": round(float(row.trip_distance), 2),
        "fare_amount": round(float(row.fare_amount), 2),
        "tip_amount": round(float(row.tip_amount), 2),
        "total_amount": round(float(row.total_amount), 2),
        "payment_type": int(row.payment_type),
    }


def ensure_topic(bootstrap, topic, partitions, recreate=False):
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        if recreate and topic in admin.list_topics():
            admin.delete_topics([topic])
            print(f"deleted topic {topic}")
            while topic in admin.list_topics():
                time.sleep(0.5)
            time.sleep(1)
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        print(f"created topic {topic} with {partitions} partitions")
    except TopicAlreadyExistsError:
        existing = len(admin.describe_topics([topic])[0]["partitions"])
        if existing != partitions:
            print(f"warning: topic {topic} already exists with {existing} partitions, not {partitions}")
    finally:
        admin.close()


def main():
    args = parse_args()
    if args.create_only:
        ensure_topic(args.bootstrap, args.topic, args.partitions, args.recreate_topic)
        return

    print(f"loading {args.file} [{args.start} .. {args.end}) ...")
    df = load_trips(args.file, args.start, args.end)
    if args.limit:
        df = df.head(args.limit)
    if df.empty:
        print("no trips in that range")
        return
    print(f"{len(df)} trips, speedup x{args.speedup}, "
          f"disorder {args.disorder_ratio:.0%} up to {args.max_delay_sec:.0f} s")

    ensure_topic(args.bootstrap, args.topic, args.partitions, args.recreate_topic)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, linger_ms=20,
                             key_serializer=lambda k: k.encode("utf-8"),
                             value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"))

    rnd = random.Random(args.seed)
    max_delay_ms = int(args.max_delay_sec * 1000)
    data_start = to_millis(df["tpep_pickup_datetime"].iloc[0])
    wall_start = time.monotonic()
    failures = []

    # Min-heap of (send time, seq, message). A delayed trip is sent at pickup_ts + delay,
    # so no trip arrives more than max_delay after a newer one.
    pending = []
    seq = sent = delayed = 0

    def wait_until(data_ms):
        if args.speedup == 0:
            return
        target = wall_start + (data_ms - data_start) / 1000.0 / args.speedup
        sleep = target - time.monotonic()
        if sleep > 0:
            time.sleep(sleep)

    def send(msg):
        nonlocal sent
        producer.send(args.topic, key=str(msg["pickup_zone"]), value=msg).add_errback(failures.append)
        sent += 1
        if sent % PROGRESS_EVERY == 0:
            print(f"sent {sent:>8}  data time {msg['pickup_time']}  "
                  f"(real {time.monotonic() - wall_start:6.1f} s)")

    try:
        for row in df.itertuples(index=False):
            msg = to_message(row)
            send_at = msg["pickup_ts"]
            if rnd.random() < args.disorder_ratio and max_delay_ms > 0:
                send_at += rnd.randint(1, max_delay_ms)
                delayed += 1
            heapq.heappush(pending, (send_at, seq, msg))
            seq += 1
            while pending and pending[0][0] <= msg["pickup_ts"]:
                at, _, m = heapq.heappop(pending)
                wait_until(at)
                send(m)

        while pending:
            at, _, m = heapq.heappop(pending)
            wait_until(at)
            send(m)
    except KeyboardInterrupt:
        print("interrupted")
    finally:
        producer.flush()
        producer.close()

    if failures:
        print(f"{len(failures)} messages failed, first error: {failures[0]}")
    print(f"done: {sent} trips ({delayed} sent out of order) in {time.monotonic() - wall_start:.1f} s")


if __name__ == "__main__":
    main()
