import os
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from collections import defaultdict

# Constants
CHUNK_SIZE = 10_000
MAX_WORKERS = 8  # Tune for your system

# Regex for final retry error
# Example: 2025-08-28 14:37:12 ERROR 3 of 3 ...
FINAL_ERROR_PATTERN = re.compile(r"ERROR\s+(\d+)\s+of\s+(\d+)", re.IGNORECASE)

# Regex to capture timestamp at start of line: YYYY-MM-DD HH:MM:SS
TIMESTAMP_PATTERN = re.compile(r"^(\d{4}-\d{2}-\d{2}\s+\d{2}):\d{2}:\d{2}")

def process_chunk(lines):
    """Return dictionary of {date-hour: count} for final retry errors."""
    counts = defaultdict(int)
    for line in lines:
        # Check for timestamp
        ts_match = TIMESTAMP_PATTERN.match(line)
        if not ts_match:
            continue
        date_hour = ts_match.group(1)  # e.g., "2025-08-28 14"

        # Check for final retry error
        err_match = FINAL_ERROR_PATTERN.search(line)
        if err_match:
            current, total = map(int, err_match.groups())
            if current == total:
                counts[date_hour] += 1
    return counts

def process_file(file_path):
    """Read a file in chunks and return dict of counts by date-hour."""
    file_counts = defaultdict(int)
    futures = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        with open(file_path, 'r', encoding='utf-8', errors='ignore') as f:
            while True:
                lines = [f.readline() for _ in range(CHUNK_SIZE)]
                lines = [line for line in lines if line]  # Remove empty
                if not lines:
                    break
                futures.append(executor.submit(process_chunk, lines))

        for future in as_completed(futures):
            chunk_counts = future.result()
            for k, v in chunk_counts.items():
                file_counts[k] += v

    return file_counts

# Print results to console
def write_results_to_console(sorted_errors):
    print("\nFINAL COUNTS (date-hour → errors):")
    for k, v in sorted_errors.items():
        print(f"{k}: {v}")

# Write results to file
def write_results_to_file(sorted_errors, path):
    result_file = f"{path}_results.txt"
    with open(result_file, "w", encoding="utf-8") as out:
        for k, v in sorted_errors.items():
            out.write(f"{k}: {v}\n")

    print(f"\nResults written to: {result_file}")

def process_directory(directory_path):
    """Process all files and return combined dict of counts by date-hour."""
    total_counts = defaultdict(int)
    file_paths = list(Path(directory_path).glob("*"))

    print(f"Found {len(file_paths)} files to process...")

    for file_path in file_paths:
        if file_path.is_file():
            print(f"Processing: {file_path}")
            counts = process_file(file_path)
            for k, v in counts.items():
                total_counts[k] += v

    # Sort results by date-hour
    sorted_counts = dict(sorted(total_counts.items()))

    write_results_to_console(sorted_counts)

    write_results_to_file(sorted_counts, directory_path)

    return sorted_counts

# Example usage
if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python3 error_counter.py <directory_path>")
    else:
        process_directory(sys.argv[1])
