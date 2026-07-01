import csv
import collections

def inspect():
    csv_path = "/home/vishesh/Desktop/StreamSpan/SpanningWatermark-count-query/metrics_log.csv"
    
    # We want to inspect table3-proposed-A-1000-1p0-1p0
    target_run = "table3-proposed-A-1000-1p0-1p0"
    
    # We will read all rows for this run and look at the "total_processed_events" column
    events_logged = []
    with open(csv_path, "r") as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row.get("run_id") == target_run and not row.get("strategy", "").endswith("-window"):
                try:
                    events_logged.append(int(row.get("total_processed_events", 0)))
                except ValueError:
                    pass
                    
    # Let's count how many times each value appears, or plot/list them
    print(f"Total status log rows for {target_run}: {len(events_logged)}")
    if not events_logged:
        return
        
    # We can detect how many subtasks are logging by looking at the occurrences of small values
    # e.g., how many times does a value <= 100 appear?
    small_values = [x for x in events_logged if x <= 200]
    print(f"Number of logs with total_processed_events <= 200: {len(small_values)}")
    print(f"Small values: {small_values}")
    
    # Let's sort all values and look at the distribution
    counts = collections.Counter(events_logged)
    # Print the most common values
    print("Most common event counts:")
    for val, count in counts.most_common(10):
        print(f"  Count {val}: logged {count} times")
        
    print(f"Max value: {max(events_logged)}")

if __name__ == "__main__":
    inspect()
