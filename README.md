# Payment Transaction Monitoring (PaySim)

A small streaming pipeline that replays the PaySim mobile-money dataset through Kafka,
validates each transaction, and stores it in SQLite for realtime monitoring.
Course project P3, BK Fintech Data Engineer, Module 3.

## Status

| Part | Status |
|---|---|
| Kafka (KRaft, no ZooKeeper) with topics created at startup | Done |
| Replay simulator (`--rate`, `--limit`, `--seed`) | Done |
| Realtime consumer: validation, idempotent SQLite writes, manual offset commit | Done (runs locally) |
| Dead-letter flow for bad events | In progress |
| KPIs, time windows, alert rules, Streamlit dashboard | Planned (week 2) |
| Archiver to MinIO, loader to ClickHouse, report queries | Planned (week 2) |
| Prometheus + Grafana, failure scenario, reliability test | Planned (week 3) |

## Architecture

```
PaySim CSV -> Replay simulator -> Kafka (transaction-events)
                                     |-> Realtime consumer -> SQLite -> Streamlit dashboard
                                     |        |-> Kafka (risk-alerts)
                                     |        |-> Kafka (dead-letter-events) for bad events
                                     '-> Archiver consumer -> MinIO -> ClickHouse
Prometheus + Grafana watch Kafka and both consumers.
```

## Prerequisites

- Docker and Docker Compose v2
- The PaySim dataset (free Kaggle account needed)
- Python 3.12, only for running the tests and the consumer locally

## Run from a clean machine

**1. Get the code and the dataset**

```bash
git clone <this-repo-url>
cd payment-stream-monitoring
```

Download PaySim from https://www.kaggle.com/datasets/ealaxi/paysim1, unzip it, and put the CSV in `data/`:

```
data/PS_20174392719_1491204439457_log.csv    (about 470 MB, 6,362,620 rows)
```

**2. Settings**

```bash
cp .env.example .env
```

The defaults work. If port 9092 is already in use on your machine, change `KAFKA_EXTERNAL_PORT` in `.env`
and use that port wherever this README says `localhost:9092`.

**3. Start Kafka**

```bash
docker compose up -d
docker compose ps -a
```

Expected: `kafka` is `Up (healthy)` and `kafka-init` is `Exited (0)` (it created the three topics and stopped).

**4. Replay events into Kafka**

```bash
docker compose run --rm simulator --rate 10 --limit 1000
```

The last log line should read `Replay finished: sent=1000 ok=1000 failed=0 not_delivered=0`.

| Option | Meaning | Default |
|---|---|---|
| `--rate` | Events per second: 1, 10 or 50 | 10 |
| `--limit` | Stop after this many CSV rows | 1000 |
| `--seed` | Used in `event_id`, so a replay is reproducible | 42 |

Count the messages per partition:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:29092 --topic transaction-events
```

**5. The realtime consumer**

`docker compose up -d` (step 3) already started it. Check it is healthy and look at its logs:

```bash
docker compose ps consumer-rt
docker compose logs consumer-rt --tail 20
```

Count the stored transactions and check the consumer lag:

```bash
docker compose exec consumer-rt python -c \
  "import sqlite3; print(sqlite3.connect('/app/state/realtime.db').execute('SELECT COUNT(*) FROM transactions').fetchone())"

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group consumer-rt
```

`LAG` should be 0 on every partition once the consumer has caught up.

**6. Stop**

```bash
docker compose down        # stops containers, keeps Kafka data
docker compose down -v     # also deletes the Kafka volume (all events are lost)
```

## Design notes

- **Event format.** Every event has `event_id`, `event_type` (`transaction.created`), `event_time`,
  `producer_time`, `schema_version` and `payload` (the PaySim columns).
- **Stable `event_id`.** PaySim has no id column, so `event_id = sha256("<seed>:<row_index>")`.
  The same row and seed always give the same id.
- **Logical time.** One PaySim `step` is one hour. `event_time = 2026-01-01T00:00Z + (step - 1) hours`.
  Realtime 1 and 5 minute windows use `producer_time` (replay clock), because all rows in a step share one hour.
- **Partition key = source account (`nameOrig`).** `transaction-events` has 3 partitions. Kafka keeps order
  only within a partition, so every account's events stay in order, which the per-account rules need.
- **At-least-once.** The consumer commits each offset manually, after the event is stored. A crash before
  the commit means the event is read again. SQLite uses `event_id` as the primary key with `INSERT OR IGNORE`,
  so a repeated event is skipped instead of counted twice.
- **The fraud label is not an input.** `isFraud` is never stored on the hot path or used in alert rules.
  It is only used afterwards to compare alerts with the labels.

## Tests and lint

```bash
source .venv/bin/activate
pytest -v
ruff check . && ruff format --check .
```

## Project layout

```
src/simulator/     replay script (PaySim CSV to Kafka)
src/consumer_rt/   realtime consumer: validation, SQLite storage
tests/             unit tests
docker-compose.yml Kafka, topic init, simulator
Dockerfile         shared image for the Python services
```