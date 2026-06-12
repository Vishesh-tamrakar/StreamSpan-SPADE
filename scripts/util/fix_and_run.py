import sys
import os

file_path = "run_paper_accurate_sweep.py"
with open(file_path, "r") as f:
    content = f.read()

# Inject max_event_size.enabled=true
new_props = """
        "warmup.limit": "30",
        "max_event_size.enabled": "true",
        "kafka.bootstrap.servers": "localhost:9092",
"""
content = content.replace('        "warmup.limit": "30",\n        "kafka.bootstrap.servers": "localhost:9092",', new_props)

with open(file_path, "w") as f:
    f.write(content)
