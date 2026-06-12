import time
import os
import re

log_file = "final_table.log"
target_configs = 144

def get_progress():
    if not os.path.exists(log_file):
        return 0
    with open(log_file, "r") as f:
        content = f.read()
        return content.count("Config [")

def is_finished():
    if not os.path.exists(log_file):
        return False
    with open(log_file, "r") as f:
        content = f.read()
        return "Sweep finished." in content or "Total configurations to evaluate: 144" in content and content.count("Config [") >= 144

print(f"Monitoring {log_file}...")

while not is_finished():
    progress = get_progress()
    print(f"Current Progress: {progress}/{target_configs}")
    time.sleep(300)

print("Benchmark Finished. Extracting table...")
with open(log_file, "r") as f:
    lines = f.readlines()

table_lines = []
in_table = False
for line in lines:
    if "| --- |" in line:
        in_table = True
        # Go back one line to get the header if possible, 
        # but simpler to just start from here and fix up or capture all | lines.
        continue 
    
    if in_table:
        if line.strip().startswith("|"):
            table_lines.append(line.strip())
        elif table_lines: # End of table
            break

# Improved table extraction: find the last block of lines starting with |
all_tables = []
current_table = []
for line in lines:
    if line.strip().startswith("|"):
        current_table.append(line.strip())
    else:
        if current_table:
            all_tables.append(current_table)
            current_table = []
if current_table:
    all_tables.append(current_table)

if all_tables:
    # Print the last table found
    for line in all_tables[-1]:
        print(line)
else:
    print("No table found in log.")
