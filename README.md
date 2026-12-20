# Payment Transaction Monitoring (PaySim)

A small streaming pipeline that replays the PaySim mobile-money dataset through Kafka,
validates each transaction, and stores it in SQLite for realtime monitoring.
Course project P3, BK Fintech Data Engineer, Module 3.

## Status

| Part | Status |
|---|---|
| Kafka (KRaft, no ZooKeeper) with topics created at startup | Done |
| Replay simulator (`--rate`, `--limit`, `--seed`) | Done |
| Realtime consumer: validation, idempotent SQLite writes, manual offset commit | Done (runs in Docker) |
| Dead-letter flow for bad events | Done |
| SeaweedFS (S3) and ClickHouse services with health checks and volumes | Done |
| Realtime KPIs: 1- and 5-minute tumbling windows, share by type, running totals per account | Done |
| Alert rules (large amount, balance mismatch, velocity) stored in SQLite and published to `risk-alerts` | Done |
| Streamlit dashboard (4 KPIs, 3 charts, alert tables) | Done |
| Archiver: raw events to SeaweedFS in micro-batches (`date=`/`event_type=` folders) | Done (runs in Docker) |
| Loader: lake files into ClickHouse bronze (`raw_events`) and deduplicated silver (`transactions`) | Done (runs in Docker) |
| ClickHouse report queries (5, in sql/) | Done |
| KPI comparison: 1- and 5-minute windows match between SQLite and ClickHouse (`reconcile`) | Done |
| Monitoring: Prometheus (kafka-exporter lag, consumer-rt metrics) and a provisioned Grafana dashboard | Done |
| Failure scenarios: archiver stopped, consumer-rt stopped (evidence in `docs/evidence/`) | Done |
| Reliability test: 10,000 events, consumer-rt stopped mid-run, all stores checked | Done |

## Architecture

```mermaid
flowchart LR
    csv[/"PaySim CSV"/]
    sim["Replay simulator<br/>--seed --rate --limit"]

    subgraph kafka["Kafka (KRaft)"]
        tx[["transaction-events<br/>key = source account"]]
        alerts[["risk-alerts"]]
        dlq[["dead-letter-events"]]
    end

    subgraph hot["Hot path (realtime)"]
        rt["Realtime consumer<br/>windows, state, alert rules"]
        sqlite[("SQLite")]
        dash["Streamlit dashboard"]
    end

    subgraph cold["Historical path"]
        arch["Archiver consumer"]
        lake[("SeaweedFS (S3)<br/>date=…/event_type=…")]
        loader["Loader"]
        ch[("ClickHouse<br/>bronze → silver")]
    end

    subgraph mon["Monitoring"]
        exp["kafka-exporter"]
        prom["Prometheus"]
        graf["Grafana"]
    end

    csv --> sim -->|"JSON events"| tx
    tx --> rt
    rt --> sqlite --> dash
    rt -->|"alert"| alerts
    rt -->|"bad event"| dlq
    tx --> arch --> lake --> loader --> ch

    exp -.->|"offsets, lag per group"| kafka
    prom -.->|"scrape"| exp
    prom -.->|"scrape :8000 events, latency"| rt
    graf -.-> prom

    classDef topic fill:#fff4e6,stroke:#e8590c,color:#000
    classDef store fill:#e7f5ff,stroke:#1971c2,color:#000
    classDef app fill:#ebfbee,stroke:#2f9e44,color:#000

    class tx,alerts,dlq topic
    class sqlite,lake,ch store
    class sim,rt,arch,loader,dash app
    class exp,prom,graf app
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

Download PaySim from https://www.kaggle.com/datasets/ealaxi/paysim1, unzip it, and put the CSV in a new `data/`
folder (git does not create it, because the CSV is git-ignored):

```bash
mkdir -p data
```

```
data/PS_20174392719_1491204439457_log.csv    (about 470 MB, 6,362,620 rows)
```

**2. Settings**

```bash
cp .env.example .env
```

Open `.env` and replace every `change-me` value with your own. You can generate a secret with
`openssl rand -hex 20`. `.env` is git-ignored, so the real values never reach the repository.
Docker Compose stops with an error if a value is missing, but it does start with the `change-me` placeholders,
and the ports are reachable from your network, so do not skip this step.

If a port is already in use on your machine, change it in `.env`: `KAFKA_EXTERNAL_PORT` (default 9092),
`SEAWEEDFS_S3_PORT` (8333), `CLICKHOUSE_HTTP_PORT` (8123), `DASHBOARD_PORT` (8501), `PROMETHEUS_PORT` (9090) or
`GRAFANA_PORT` (3000). For Kafka, use your port wherever this README says `localhost:9092`.

**3. Start the services**

```bash
docker compose up -d
docker compose ps -a
```

Expected: `kafka`, `consumer-rt`, `archiver`, `loader`, `dashboard`, `seaweedfs`, `clickhouse`, `kafka-exporter`,
`prometheus` and `grafana` are `Up (healthy)`, and `kafka-init` is `Exited (0)` (it created the three topics and stopped). The first start builds the application image and downloads about 2–3 GB of images, so it can take several minutes; later starts take about 30 seconds.

**4. Replay events into Kafka**

```bash
docker compose run --rm simulator --rate 10 --limit 1000
```

The last log line should read `Replay finished: valid=1000 bad=0 ok=1000 failed=0 not_delivered=0 in ... s`.

| Option | Meaning | Default |
|---|---|---|
| `--rate` | Events per second: 1, 10 or 50 | 10 |
| `--limit` | Stop after this many CSV rows | 1000 |
| `--seed` | Used in `event_id`, so a replay is reproducible | 42 |
| `--bad-every` | Also send one schema-broken event after every N valid ones (tests the dead-letter path) | none |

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

**6. Open the dashboard**

Open http://localhost:8501. It refreshes every 5 seconds, or at once with **Refresh now**. The window charts show the latest 60 one-minute (or 12 five-minute) windows; tick **Show all windows** to see the whole history. Replay more rows to watch it update:

```bash
docker compose run --rm simulator --rate 50 --limit 3000
```

The dashboard reads SQLite only. It keeps showing the last committed numbers if the consumer is stopped.

**7. Check the storage services**

```bash
set -a; source .env; set +a      # load .env into this terminal

curl -s http://localhost:8123/ping
curl -s -u "$CLICKHOUSE_USER:$CLICKHOUSE_PASSWORD" http://localhost:8123/ --data-binary 'SHOW DATABASES'
```

Expected: `Ok.`, then a list that includes `paysim`. SeaweedFS is checked by its health check in
`docker compose ps`. The archiver creates the `raw-events` bucket when it starts. Check it is healthy and archiving:

```bash
docker compose ps archiver
docker compose logs archiver --tail 5        # "Archived N events in M files"
```

The loader copies new lake files into ClickHouse every 15 seconds:

```bash
docker compose logs loader --tail 5          # "Loaded raw-events/..."
```

**8. Monitoring**

Prometheus (http://localhost:9090) scrapes kafka-exporter (offsets and lag per consumer group) and consumer-rt
(`consumer_rt_events_total`, `consumer_rt_latency_seconds`) every 5 seconds. Grafana (http://localhost:3000) logs in
with `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env` and opens on the provisioned "Payment pipeline"
dashboard: targets up, consumer lag, throughput, end-to-end latency (p50/p95) and events by result.

```bash
docker compose ps prometheus grafana kafka-exporter
curl -s http://localhost:9090/api/v1/query --data-urlencode 'query=sum by (consumergroup) (kafka_consumergroup_lag{topic="transaction-events"})'
```

Expected: all three `Up (healthy)`; lag `0` for `archiver` and `consumer-rt` when no events are being replayed.
The admin password in `.env` is applied only on Grafana's first start (it is then stored in the `grafana_data` volume).

**9. Stop**

```bash
docker compose down        # stops containers, keeps all data
docker compose down -v     # also deletes all volumes: Kafka events, SQLite, SeaweedFS files, ClickHouse tables, Prometheus history, Grafana state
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
- **S3 store: SeaweedFS instead of MinIO.** MinIO is no longer published as a public container image, so
  SeaweedFS is used as the S3-compatible store. The Python code talks only the S3 API (boto3 with
  `endpoint_url`), so moving to another S3 store or to AWS S3 is a configuration change.
- **Raw events in the lake.** The archiver has its own consumer group (`archiver`), so it reads every event
  independently of the realtime consumer. It writes micro-batches (500 events or 10 seconds) as JSON Lines to
  `raw-events/date=<event date>/event_type=<type>/part-<partition>-<first offset>-<last offset>.jsonl`, then
  commits. A crash between writing and committing writes the batch again, so the lake is at-least-once and
  duplicates are removed by `event_id` in ClickHouse. Invalid events are skipped (consumer-rt dead-letters
  them). The service is stateless: offsets live in Kafka and files in SeaweedFS, so it needs no volume.
- **Lake to ClickHouse (ELT).** Every 15 seconds the loader lists the lake and loads each file not yet in
  `raw_events`, with one `INSERT … SELECT FROM s3(...)` per file: ClickHouse reads and types the JSON itself.
  The list of loaded files is `DISTINCT source_file` in `raw_events`, and one file is one atomic insert, so a
  crash never loads a file twice or half. `raw_events` (bronze) equals the lake line for line; a materialized
  view copies each insert into `transactions` (silver), a ReplacingMergeTree keyed on `event_id`. Reports
  query silver with `FINAL`. Money columns are `Decimal(18, 2)` for exact sums.
- **Only the needed ports are published.** ClickHouse publishes HTTP (8123), not its native port (9000).
  Services reach each other by service name on the Compose network.
  - **Windows and state.** 1- and 5-minute tumbling windows on `producer_time`, and running totals per account
  (`sent` and `received`). They are updated in the same SQLite transaction as the insert, and only for new
  events, so a redelivered event can never be counted twice.
- **Alert rules (no `isFraud` input).** Thresholds come from a data check over all 6,362,620 rows:
  `large_amount` is the p99 amount per type, `balance_mismatch` compares balances rounded to cents (a one-cent difference is PaySim rounding) and excludes two known PaySim patterns, and `velocity` fires once when a receiver reaches 10 transactions
  in one `step` (logical hour), so the same replay gives the same alerts at any rate.
- **Alerts are at-least-once.** Alerts are written to SQLite in the event's transaction (an outbox), then
  published to `risk-alerts`. A redelivered event publishes its stored alerts again, so none is lost; every
  copy has the same `alert_id = sha256(rule:event_id)`.
- **The dashboard cannot write.** It opens SQLite with `PRAGMA query_only = ON` and needs no `depends_on`.s

## Report queries (ClickHouse)

Five queries in `sql/` run on the deduplicated history (`transactions FINAL`) and the `alerts` view:

| File | Question |
|---|---|
| `01_amount_by_type.sql` | How many transactions and how much money per type, and each type's share |
| `02_amount_by_step.sql` | Activity per logical hour, with a running total |
| `03_notable_receivers.sql` | Receivers with the most incoming transactions and their busiest hour |
| `04_alerts_by_rule_and_step.sql` | Alerts per rule and per step, with totals |
| `05_alert_fraud_match.sql` | Precision and recall of each rule against `isFraud` (the only place the label is read) |

Run all of them and save the output:

```bash
mkdir -p docs/evidence
for f in sql/*.sql; do
  echo "== $f"
  docker compose exec -T clickhouse sh -c \
    'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database "$CLICKHOUSE_DB" --format PrettyCompactMonoBlock' \
    < "$f"
done | tee docs/evidence/clickhouse_queries.txt
```

## Compare realtime and historical

`reconcile` compares the window KPIs (transactions and amount per 1- and 5-minute window and type) from
SQLite with the same KPIs recomputed in ClickHouse, and exits 1 on any difference:

```bash
docker compose run --rm reconcile
```

Only windows closed in both paths are compared (the historical path is up to about 25 s behind), and each
event counts at its first `producer_time`, the copy the realtime path kept. Silver keeps an arbitrary copy
of a duplicate, so the comparison reads bronze.

After a finished run, when both consumer lags are 0 and the loader has loaded every file, compare the newest
windows too: `docker compose run --rm reconcile --all-windows`. Without that check the newest window may still be
open in one path and show a false difference.

## Tracing with logs

Every service logs a timestamp, level and logger name (`docker compose logs <service>`).

**A bad event.** consumer-rt logs the event's Kafka address (topic, partition, offset) and the reason, then sends it
to `dead-letter-events`. The archiver logs the same address and does not archive it:

```
ERROR consumer_rt Invalid event at transaction-events[P]@O, sent to dead-letter: <reason>
WARNING archiver Invalid event at transaction-events[P]@O, not archived: <reason>
```

The dead-letter message keeps `reason`, `source_partition`, `source_offset` and `original_value`, so the logs and the
dead-letter topic can be matched on the address. Example: `docs/evidence/logs_bad_event.txt`.

**A restart.** On shutdown a consumer logs `Stopping` and its final counts. On startup it logs each assigned partition
and the committed offset it resumes from, which equals `CURRENT-OFFSET` in `kafka-consumer-groups.sh --describe`
taken while it was stopped. Example: `docs/evidence/logs_restart.txt`.

## Failure scenarios

Both runs replayed PaySim at 50 events/sec with Grafana open. Numbers come from Kafka end offsets, SQLite,
ClickHouse and Prometheus.

**1. Archiver stopped while events keep arriving** (`--limit 7000`, archiver down from 03:14:41 to 03:16:17 UTC)

| | Before | During | After |
|---|---|---|---|
| Kafka messages | 16,433 | 20,996 | 23,433 (+7,000) |
| ClickHouse bronze rows | 16,430 | 17,930 | 23,430 (+7,000) |
| ClickHouse silver / SQLite | 6,000 / 6,000 | 6,000 / 6,000 | 7,000 / 7,000 |
| Archiver lag | 0 | 2,848 (peak 5,098) | 0 |
| consumer-rt lag | 0 | 0 | 0 |

The realtime path did not notice: separate consumer group, separate offsets. On restart the archiver resumed from
its committed offsets and caught up at about 100 events/sec. The batch it held in memory at the stop was never
written or committed, so it was read again and the lake has no gaps and no extra copies. `reconcile` still
matches for every window closed in both paths (6,000 events up to 03:16); the 1,000 new events sit in the newest,
still open window, and are covered by the row counts. Evidence in `docs/evidence/`: `failure_archiver.txt`,
`grafana_archiver_stopped.png`, `grafana_archiver_recovered.png`.

**2. Realtime consumer stopped while events keep arriving** (`--limit 6000`)

Lag for `consumer-rt` rose from 0 to 3,308 while the archiver kept up. The "targets up" tile for consumer-rt
turned red. After `docker compose start consumer-rt`, it resumed at its committed offsets (logged as
`resuming at offset ...`), the lag drained to 0, and SQLite ended at exactly 6,000 rows: no loss and no double
counting. Evidence: `grafana_consumer_rt_stopped.png`, `grafana_consumer_rt_recovered.png`, `logs_restart.txt`.

## Reliability test

`tests/reliability_test.sh` replays a fixed run (10,000 PaySim rows, seed 42, 50 events/sec, plus one schema-broken
event after every 100 valid ones), stops `consumer-rt` for 30 seconds after the first 60, waits until both consumer
lags are 0 and ClickHouse has loaded everything, then checks every store and runs `reconcile --all-windows`.
It exits 0 only if every check passes. It refuses to run unless `transaction-events` is empty:

```bash
docker compose down -v && docker compose up -d --build    # deletes all data volumes
tests/reliability_test.sh | tee docs/evidence/reliability_test.txt
```

Result of the fixed run (full output: `docs/evidence/reliability_test.txt`):

| Item | Value |
|---|---|
| Events sent by producer | 10100 (10000 valid + 100 bad) |
| Valid events processed by the realtime consumer | 10000 |
| Bad events sent to dead-letter | 100 |
| Raw records stored in SeaweedFS (S3) | 10000 |
| Records in ClickHouse (bronze / silver) | 10000 / 10000 |
| Consumer lag before the failure | 0 |
| Consumer lag during the failure | 1564 |
| Consumer lag after recovery | 0 |

The first run of this test found a bug: the last event of the stream was a bad one, and the archiver only committed
offsets when it had records to write, so its lag stayed at 1 forever. The archiver now commits skipped messages too.

## Tests and lint

```bash
python3.12 -m venv .venv                 # once
source .venv/bin/activate
pip install -r requirements.txt          # once
pytest -v
ruff check . && ruff format --check .
```

## Project layout

```
src/simulator/     replay script (PaySim CSV to Kafka)
src/common/        shared code: heartbeat health check for the consumers
src/consumer_rt/   realtime consumer: validation, SQLite storage
sql/               ClickHouse report queries
tests/             unit tests
src/dashboard/     Streamlit dashboard (read-only queries on SQLite)
src/archiver/      raw-event consumer: micro-batches to SeaweedFS (S3)
src/loader/        lake to ClickHouse: schema, one insert per file, polling loop
docker-compose.yml Kafka, topic init, simulator, consumer, dashboard, SeaweedFS, ClickHouse
Dockerfile         shared image for the Python services
```