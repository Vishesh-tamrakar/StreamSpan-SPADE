import csv
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def summarize(dataset_version, scenario):
    path = ROOT / "datasets" / dataset_version / f"dataset_{scenario}.csv"
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))

    delayed = sum(1 for row in rows if float(row["processing_time"]) > float(row["event_time"]))
    max_seen_by_type = {}
    out_of_order_by_type = 0
    max_delay = 0.0

    for row in rows:
        signal_type = row["signal_type"]
        event_time = float(row["event_time"])
        processing_time = float(row["processing_time"])
        max_delay = max(max_delay, processing_time - event_time)

        max_seen = max_seen_by_type.get(signal_type)
        if max_seen is not None and event_time < max_seen:
            out_of_order_by_type += 1
        if max_seen is None or event_time > max_seen:
            max_seen_by_type[signal_type] = event_time

    return {
        "dataset_version": dataset_version,
        "scenario": scenario,
        "events": len(rows),
        "delayed_pct": 100.0 * delayed / len(rows),
        "out_of_order_pct_per_signal_type": 100.0 * out_of_order_by_type / len(rows),
        "max_delay_ms": max_delay,
    }


def main():
    for dataset_version in ("v1", "v2", "v3"):
        for scenario in ("A", "X"):
            row = summarize(dataset_version, scenario)
            print(
                "{dataset_version}/{scenario}: tuples={events}, delayed={delayed_pct:.2f}%, "
                "out_of_order_per_signal_type={out_of_order_pct_per_signal_type:.2f}%, "
                "max_delay={max_delay_ms}ms".format(**row)
            )


if __name__ == "__main__":
    main()
