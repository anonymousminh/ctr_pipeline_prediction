"""Publish a chronological Avazu replay to Kafka."""

from __future__ import annotations

import argparse
import json
import re
import time
from collections import Counter
from pathlib import Path

from ctr_pipeline.kafka_io import (
    bootstrap_servers,
    create_replay_topic,
    publish_records,
    run_topic_name,
    wait_for_broker,
)
from ctr_pipeline.messages import iter_records_from_hours, sequence_sha256
from ctr_pipeline.replay import RejectCounts
from ctr_pipeline.sources import iter_hour_batches, iter_rows

ROOT = Path(__file__).resolve().parents[1]
REPLAY_DIR = ROOT / "data" / "replays"
RUN_ID_RE = re.compile(r"^[a-zA-Z0-9._-]+$")


def publish_dataset(
    dataset: str,
    run_id: str,
    *,
    rows: list[dict] | None = None,
) -> dict:
    if not RUN_ID_RE.fullmatch(run_id):
        raise SystemExit("run-id must match [a-zA-Z0-9._-]+")
    if not wait_for_broker():
        raise SystemExit(f"no Kafka broker at {bootstrap_servers()}")

    topic = run_topic_name(run_id)
    rejects = RejectCounts()
    if rows is None:
        hours = iter_hour_batches(dataset, rejects)
    else:
        hours = iter_rows(rows, rejects)

    records = list(iter_records_from_hours(hours))
    counts = Counter()
    for record in records:
        kind = json.loads(record.value.decode())["type"]
        counts[kind] += 1

    started = time.time()
    try:
        create_replay_topic(topic)
    except FileExistsError as exc:
        raise SystemExit(str(exc)) from exc
    publish_records(topic, records)
    digest = sequence_sha256(records)

    manifest = {
        "run_id": run_id,
        "topic": topic,
        "dataset": dataset,
        "bootstrap": bootstrap_servers(),
        "messages": len(records),
        "impressions": counts.get("IMPRESSION", 0),
        "outcomes": counts.get("OUTCOME", 0),
        "rejects": {
            "missing_id": rejects.missing_id,
            "bad_hour": rejects.bad_hour,
            "bad_click": rejects.bad_click,
        },
        "sequence_sha256": digest,
        "seconds": round(time.time() - started, 3),
    }
    REPLAY_DIR.mkdir(parents=True, exist_ok=True)
    path = REPLAY_DIR / f"{run_id}.json"
    path.write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest, indent=2))
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", choices=("dev", "full"))
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    publish_dataset(args.dataset, args.run_id)


if __name__ == "__main__":
    main()
