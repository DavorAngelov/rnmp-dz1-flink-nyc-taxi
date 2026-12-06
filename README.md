# RNMP – Домашна задача 1: Процесирање на потоци со Apache Flink

**Use case:** NYC Yellow Taxi trips, September 2026 (NYC TLC Trip Record Data).
**Key:** pickup zone (`PULocationID`, 261 zones). **Event time:** pickup time (`tpep_pickup_datetime`).

```
parquet ──► producer (Python) ──► Kafka "taxi-trips" (4 partitions, key = pickup zone)
                                         │
                       Flink: event time + watermarks (120 s), keyBy(pickup zone)
                         ├── analytics:    15-min tumbling windows, stats per zone ──► "taxi-zone-stats"
                         └── event-driven: quiet-zone alarm (state + timers)        ──► "taxi-zone-alerts"
```

| Path | What it is |
|---|---|
| `producer/taxi_producer.py` | Reads the parquet, sorts by pickup time, sends JSON to Kafka in simulated real time |
| `producer/dump_topic.py` | Saves a topic's messages to a sorted file (to compare runs) |
| `src/.../StreamingJob.java` | Flink job: source, watermarks, wires the two modules to Kafka sinks |
| `src/.../ZoneStatsAnalytics.java` | Analytics module (AggregateFunction + ProcessWindowFunction) |
| `src/.../QuietZoneDetector.java` | Event-driven module (KeyedProcessFunction, state + timers) |
| `src/.../TaxiTripDeserializer.java` | JSON -> TaxiTrip; skips malformed messages instead of failing the job |
| `src/.../KafkaUtils.java` | Kafka starting offsets and JSON sink |
| `src/test/.../QuietZoneDetectorTest.java` | Unit tests (Flink operator test harness) |
| `run-job.sh` | Runs the Flink job from the terminal |
| `dashboard/app.py` | Bonus: live dashboard of both output topics (Streamlit) |
| `docs/RNMP_DZ1_dokumentacija.pdf` | Short documentation |

## Requirements

Docker, Java 17+ (the code is compiled with `--release 17`; JDK 21 works too), Maven, Python 3.10+, Git.

## 1. Start Kafka

```sh
git clone https://github.com/stefanandonov/RNMP_homework1.git && cd RNMP_homework1
docker compose up -d --wait        # Kafka on localhost:9092
```

All the commands below are run from this project's folder.

## 2. Download the data (~64 MB)

```sh
mkdir -p data
curl -L -o data/yellow_tripdata_2026-09.parquet \
  https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-09.parquet
curl -L -o data/taxi_zone_lookup.csv \
  https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv    # zone names, for the dashboard
```

## 3. Producer

```sh
python3 -m venv producer/.venv && producer/.venv/bin/pip install -r producer/requirements.txt
producer/.venv/bin/python producer/taxi_producer.py --create-only --recreate-topic   # empty topic, 4 partitions
producer/.venv/bin/python producer/taxi_producer.py                                  # one day at 60x, ~24 min
```

Create the topic before starting the Flink job: if the job starts first, Kafka auto-creates the
topic with a single partition.

Producer options (defaults in brackets):

| Option | Meaning |
|---|---|
| `--start`, `--end` | pickup-time range to send [`2026-09-15`, `2026-09-16`: one day, ~134 000 trips] |
| `--speedup` | data seconds per real second [`60` = 1 h of data per minute]; `0` = as fast as possible |
| `--disorder-ratio` | fraction of trips sent out of order [`0.2`] |
| `--max-delay-sec` | max delay of those trips, in data seconds [`120`] |
| `--seed` | random seed, so the same trips are delayed in every run [`42`] |
| `--create-only` | only create the topic (4 partitions) and exit |
| `--recreate-topic` | delete the topic first, so it holds only this run's data |

## 4. Flink job

From IntelliJ: run `mk.ukim.finki.rnmp.dz1.StreamingJob` with program arguments `--offset latest` (or `--offset earliest`).

From the terminal: `./run-job.sh --offset latest`

Job options: `--offset earliest|latest` [latest], `--ooo-sec` [120], `--window-min` [15], `--parallelism` [4].

Watch the output topics (in `RNMP_homework1/`):

```sh
./run.sh consume_messages.py taxi-zone-stats
./run.sh consume_messages.py taxi-zone-alerts
```

## 5. Dashboard (bonus)

Shows the results live while the stream runs: trips per 15 minutes, busiest zones in the latest
window, zones that are quiet right now and the latest alerts.

```sh
python3 -m venv dashboard/.venv && dashboard/.venv/bin/pip install -r dashboard/requirements.txt
dashboard/.venv/bin/streamlit run dashboard/app.py --browser.gatherUsageStats false
```

Open http://localhost:8501. It can be started before or after the job and picks up the output topics
when Flink creates them. It shows only new results; add `-- --from-beginning` at the end to also load
everything already in the topics.

## 6. Tests

```sh
mvn test
```

Unit tests for the event-driven module (quiet zone and recovery, out-of-order trips, a pickup exactly at
the deadline, late trips) and for skipping malformed messages.

## 7. Earliest vs latest test

**latest** (job started before the producer):

```sh
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic 'taxi-zone-.*'
producer/.venv/bin/python producer/taxi_producer.py --create-only --recreate-topic
./run-job.sh --offset latest                                       # terminal 1, wait until it runs
producer/.venv/bin/python producer/taxi_producer.py --speedup 600  # terminal 2, ~2.5 min
producer/.venv/bin/python producer/dump_topic.py taxi-zone-stats stats_latest.txt
producer/.venv/bin/python producer/dump_topic.py taxi-zone-alerts alerts_latest.txt
```

**earliest** (data already in the topic). Stop the job (Ctrl+C), then:

```sh
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic 'taxi-zone-.*'
./run-job.sh --offset earliest
producer/.venv/bin/python producer/dump_topic.py taxi-zone-stats stats_earliest.txt
producer/.venv/bin/python producer/dump_topic.py taxi-zone-alerts alerts_earliest.txt
diff stats_latest.txt stats_earliest.txt && diff alerts_latest.txt alerts_earliest.txt && echo identical
```

### Results (one day, 2026-09-15, 134 106 trips, 20 % out of order up to 120 s)

| | latest | earliest |
|---|---|---|
| Duration | ~148 s (paced by the producer at 600×) | ~2 s (reads the topic as fast as possible) |
| Window results | 8 567 | 8 567, identical |
| Alerts | 26 QUIET + 26 RECOVERED | identical |
| Too-late trips | 0 | 0 |

- **The results are the same** because everything runs on **event time**: windows and timers depend on the
  timestamps in the data and on the watermark, not on when or how fast the messages arrive.
- **The last window (23:45–00:00) and the last timers never fire.** The watermark is the latest pickup time
  minus 120 s (≈ 23:57:59), and when the data ends nothing pushes it past 00:00. The job is still running
  and waiting. Idleness does not help, because idle partitions are only ignored, not moved forward.
- **Watermark bound:** the producer delays a trip by at most `--max-delay-sec` = 120 data seconds, so the
  watermark allows exactly 120 s out-of-orderness, and no trip is late (0 in the side output).
  A smaller bound would drop trips; a larger one would only delay results.

## Problems we hit

1. **Event-driven module and `earliest`.** In catch-up mode Flink reads the 4 partitions at different speeds,
   and the watermark is the minimum of them. A zone's next trip could arrive long before the watermark
   reached that zone's deadline, cancelling the timer, so no alarm was ever raised. Fix:
   `QuietZoneDetector` buffers each trip in state and handles it in `onTimer` when the watermark reaches it,
   so each zone sees its trips in event-time order regardless of arrival speed.
2. **Output records disappearing from Kafka.** Flink's default Kafka serializer writes the event time
   (September 2026) as the record timestamp; Kafka's 7-day retention then deleted results minutes after
   they were written. `KafkaUtils.JsonRecordSerializer` leaves the timestamp empty, so Kafka uses the current time.
3. `mvn exec:java` cannot submit Flink 2.x jobs (classloader problem), hence `run-job.sh` / IntelliJ.
