"""Prometheus metrics for the realtime consumer, served at :8000/metrics."""

from datetime import datetime

from prometheus_client import Counter, Histogram

METRICS_PORT = 8000
RESULTS = ["stored", "duplicate", "invalid"]

EVENTS = Counter("consumer_rt_events", "Messages handled, by result", ["result"])
for result in RESULTS:
    # Create every series at 0, so rate() works before the first invalid event arrives
    EVENTS.labels(result=result)

LATENCY = Histogram(
    "consumer_rt_latency_seconds",
    "Time from producer_time until the event is stored in SQLite",
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900],
)


def latency_seconds(producer_time: str, stored_at: datetime) -> float:
    return (stored_at - datetime.fromisoformat(producer_time)).total_seconds()
