#!/usr/bin/env python3
import argparse
import csv
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parent
VALID_DATASETS = {"v1", "v2", "v3"}
VALID_SCENARIOS = {"A", "X"}
DEFAULT_PRODUCER = Path("/tmp/kafka_2.13-3.9.1/bin/kafka-console-producer.sh")
FALLBACK_PRODUCER = Path("/opt/kafka/bin/kafka-console-producer.sh")


def dataset_path(dataset_version, scenario, dataset_root):
    version = dataset_version.lower()
    scenario = scenario.upper()
    if version not in VALID_DATASETS:
        raise ValueError(f"Unknown dataset version '{dataset_version}'. Expected one of: v1, v2, v3")
    if scenario not in VALID_SCENARIOS:
        raise ValueError(f"Unknown scenario '{scenario}'. Expected A or X")

    path = dataset_root / version / f"dataset_{scenario}.csv"
    if not path.exists():
        raise FileNotFoundError(f"Dataset file does not exist: {path}")
    return path


def numeric_ms(value, time_unit):
    parsed = float(value)
    if time_unit == "s":
        return int(round(parsed * 1000.0))
    return int(round(parsed))


def iso_from_ms(epoch_ms):
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def row_to_signal(row, time_unit):
    event_ms = numeric_ms(row["event_time"], time_unit)
    processing_ms = numeric_ms(row["processing_time"], time_unit)
    signal_type = row["signal_type"].strip()
    normalized_signal = "START" if signal_type in {"0", "START", "start"} else "END"
    simulated_delay = max(0, processing_ms - event_ms)
    return {
        "event_id": str(row["event_id"]),
        "event_type": row.get("event_type", ""),
        "signal_type": normalized_signal,
        "timestamp": iso_from_ms(event_ms),
        "simulated_delay": simulated_delay,
        "event_time": event_ms,
        "processing_time": processing_ms,
    }


def count_rows(path):
    with path.open(newline="") as f:
        return sum(1 for _ in f) - 1


def iter_signals(path, time_unit, limit=None):
    sent = 0
    with path.open(newline="") as f:
        reader = csv.DictReader(f)
        required = {"event_id", "event_type", "signal_type", "event_time", "processing_time"}
        missing = required.difference(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path} is missing required columns: {', '.join(sorted(missing))}")
        for row in reader:
            yield row_to_signal(row, time_unit)
            sent += 1
            if limit is not None and sent >= limit:
                break


def replay(args):
    path = dataset_path(args.dataset_version, args.scenario, args.dataset_root)
    if args.count:
        print(count_rows(path))
        return 0

    producer_cmd = [
        str(args.kafka_console_producer),
        "--bootstrap-server",
        args.bootstrap_server,
        "--topic",
        args.topic,
        "--property",
        "parse.key=true",
        "--property",
        "key.separator=\t",
    ]
    if args.producer_property:
        for prop in args.producer_property:
            producer_cmd.extend(["--producer-property", prop])

    proc = subprocess.Popen(
        producer_cmd,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    sent = 0
    assert proc.stdin is not None
    try:
        for signal in iter_signals(path, args.time_unit, args.limit):
            payload = json.dumps(signal, separators=(",", ":"))
            proc.stdin.write(f"{signal['event_id']}\t{payload}\n")
            sent += 1
    finally:
        proc.stdin.close()

    stdout = proc.stdout.read() if proc.stdout else ""
    stderr = proc.stderr.read() if proc.stderr else ""
    rc = proc.wait()
    if rc != 0:
        sys.stderr.write(stdout)
        sys.stderr.write(stderr)
        return rc

    print(f"dataset_version={args.dataset_version.lower()}")
    print(f"scenario={args.scenario.upper()}")
    print(f"dataset_path={path}")
    print(f"topic={args.topic}")
    print(f"records_sent={sent}")
    return 0


def main():
    parser = argparse.ArgumentParser(description="Replay a checked-in dataset CSV to a Kafka topic.")
    parser.add_argument("--dataset-version", default="v1", help="Dataset version to use: v1, v2, or v3")
    parser.add_argument("--scenario", default="A", help="Scenario/dataset family: A or X")
    parser.add_argument("--topic", required=False, help="Kafka topic to publish to")
    parser.add_argument("--bootstrap-server", default="localhost:9092")
    parser.add_argument("--dataset-root", type=Path, default=PROJECT_ROOT / "datasets")
    parser.add_argument("--time-unit", choices=["ms", "s"], default="ms", help="Unit used by event_time and processing_time")
    parser.add_argument("--limit", type=int, default=None, help="Optional maximum number of rows/signals to replay")
    parser.add_argument("--count", action="store_true", help="Only print the number of rows in the selected dataset")
    parser.add_argument(
        "--kafka-console-producer",
        type=Path,
        default=DEFAULT_PRODUCER,
    )
    parser.add_argument(
        "--producer-property",
        action="append",
        default=[],
        help="Additional kafka-console-producer --producer-property value",
    )
    args = parser.parse_args()

    if not args.count and not args.topic:
        parser.error("--topic is required unless --count is used")
    if not args.count and args.kafka_console_producer == DEFAULT_PRODUCER and not args.kafka_console_producer.exists():
        if FALLBACK_PRODUCER.exists():
            args.kafka_console_producer = FALLBACK_PRODUCER
    if not args.count and not args.kafka_console_producer.exists():
        parser.error(f"kafka-console-producer not found: {args.kafka_console_producer}")

    return replay(args)


if __name__ == "__main__":
    raise SystemExit(main())
