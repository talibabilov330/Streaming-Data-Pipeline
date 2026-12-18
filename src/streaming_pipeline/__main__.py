"""Generate, initialize, or publish a replay."""
import argparse
import logging
import os
from collections import Counter
from datetime import datetime
from pathlib import Path

from .producer import initialize, publish, report
from .simulator import Settings, generate, inject, save


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["init", "generate", "publish", "run"])
    args = parser.parse_args()
    env = os.getenv
    broker = env("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
    topic = env("KAFKA_TOPIC", "temperature-readings")
    folder = Path(env("REPLAY_DIR", "data/replays"))
    interval = float(env("EVENT_INTERVAL_SECONDS", "1"))
    if args.action != "generate":
        initialize(broker, topic)
    if args.action in ("generate", "run"):
        cfg = Settings(
            sensors=int(env("SENSOR_COUNT", "6")), count=int(env("EVENT_COUNT", "600")),
            start=datetime.fromisoformat(env("START_TIME", "2026-01-01T00:00:00Z")),
            interval=interval, seed=int(env("RANDOM_SEED", "42")),
            late=float(env("LATE_EVENT_RATE", "0.05")),
            malformed=float(env("MALFORMED_EVENT_RATE", "0.01")),
        )
        source = generate(cfg)
        rows = inject(source, cfg)
        folder.mkdir(parents=True, exist_ok=True)
        save(folder / "generated.jsonl", source)
        save(folder / "replay.jsonl", rows)
        report("generated", events=len(source), counts=Counter(row.kind for row in rows))
    if args.action in ("run", "publish"):
        publish(broker, topic, folder / "replay.jsonl", interval, float(env("PLAYBACK_SPEED", "1")))


if __name__ == "__main__":
    main()
