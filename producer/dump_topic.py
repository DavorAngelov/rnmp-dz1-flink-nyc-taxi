"""Saves a topic's messages to a file, sorted, so two runs can be compared with diff."""
import argparse

from kafka import KafkaConsumer


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("topic")
    p.add_argument("output")
    p.add_argument("--bootstrap", default="localhost:9092")
    args = p.parse_args()

    consumer = KafkaConsumer(bootstrap_servers=args.bootstrap, group_id=None,
                             auto_offset_reset="earliest", consumer_timeout_ms=5000)
    try:
        if args.topic not in consumer.topics():
            p.error(f"topic {args.topic} does not exist")
        consumer.subscribe([args.topic])
        messages = sorted(m.value.decode("utf-8") for m in consumer)
    finally:
        consumer.close()

    with open(args.output, "w") as f:
        f.writelines(m + "\n" for m in messages)
    print(f"{args.topic}: {len(messages)} messages -> {args.output}")


if __name__ == "__main__":
    main()
