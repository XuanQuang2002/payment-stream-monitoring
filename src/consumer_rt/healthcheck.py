"""Docker health check: healthy if the consumer loop touched the heartbeat file recently."""

import os
import sys
import time

HEARTBEAT_PATH = os.environ.get("HEARTBEAT_PATH", "/tmp/consumer-rt-heartbeat")
MAX_AGE_SECONDS = 30


def is_healthy(path: str, max_age: float, now: float) -> bool:
    if not os.path.exists(path):
        return False
    return now - os.path.getmtime(path) < max_age


def main() -> None:
    sys.exit(0 if is_healthy(HEARTBEAT_PATH, MAX_AGE_SECONDS, time.time()) else 1)


if __name__ == "__main__":
    main()
