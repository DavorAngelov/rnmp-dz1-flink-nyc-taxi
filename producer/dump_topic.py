"""Saves a topic's messages to a file, sorted, so two runs can be compared with diff."""
import sys

from kafka import KafkaConsumer

topic, path = sys.argv[1], sys.argv[2]
consumer = KafkaConsumer(topic, bootstrap_servers="localhost:9092", group_id=None,
                         auto_offset_reset="earliest", consumer_timeout_ms=5000)
msgs = sorted(m.value.decode("utf-8") for m in consumer)
consumer.close()
with open(path, "w") as f:
    f.write("\n".join(msgs) + "\n")
print(f"{topic}: {len(msgs)} messages -> {path}")
