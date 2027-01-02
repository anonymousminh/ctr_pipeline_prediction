"""Verify Kafka replay order, counts, and repeatability."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path

from ctr_pipeline.kafka_io import read_records, run_topic_name
from ctr_pipeline.messages import check_replay_order, sequence_sha256

ROOT = Path(__file__).resolve().parents[1]
REPLAY_DIR = ROOT / "data" / "replays"


def load_manifest(run_id: str) -> dict:
    path = REPLAY_DIR / f"{run_id}.json"
    if not path.is_file():
        raise SystemExit(f"missing manifest: {path}")
    return json.loads(path.read_text())


def verify_run(run_id: str) -> dict:
    manifest = load_manifest(run_id)
    topic = run_topic_name(run_id)
    records = read_records(topic)
    kinds = Counter(json.loads(r.value.decode())["type"] for r in records)
    digest = sequence_sha256(records)
    order_errors = check_replay_order(records)

    result = {
        "run_id": run_id,
        "topic": topic,
        "messages": len(records),
        "impressions": kinds.get("IMPRESSION", 0),
        "outcomes": kinds.get("OUTCOME", 0),
        "sequence_sha256": digest,
        "order_errors": order_errors,
        "manifest_match": digest == manifest["sequence_sha256"]
        and len(records) == manifest["messages"],
        "passed": not order_errors
        and digest == manifest["sequence_sha256"]
        and len(records) == manifest["messages"]
        and kinds.get("IMPRESSION", 0) == manifest["impressions"]
        and kinds.get("OUTCOME", 0) == manifest["outcomes"],
    }
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_id")
    parser.add_argument("other_run_id", nargs="?")
    args = parser.parse_args()

    first = verify_run(args.run_id)
    print(json.dumps(first, indent=2))
    if args.other_run_id:
        second = verify_run(args.other_run_id)
        match = (
            first["sequence_sha256"] == second["sequence_sha256"]
            and first["messages"] == second["messages"]
        )
        print(json.dumps({"repeatable": match, "second": second}, indent=2))
        if not match:
            sys.exit(1)
    if not first["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
