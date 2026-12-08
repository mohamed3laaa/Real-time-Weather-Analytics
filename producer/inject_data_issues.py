"""Build deterministic dirty test datasets without modifying the raw files."""

import copy
import json
import random
from collections import Counter
from datetime import datetime
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
SEED = 42
ISSUES_PER_TYPE = 10
TIME_FORMAT = "%Y-%m-%dT%H:%M"

DATASETS = {
    "weather": ("weather_data.json", "temperature_2m", "relative_humidity_2m", 150),
    "air_quality": ("air_quality_data.json", "pm2_5", "pm2_5", -10),
}


def load_records(path):
    with path.open(encoding="utf-8") as file:
        records = json.load(file)
    if not isinstance(records, list) or not records:
        raise ValueError(f"Expected a non-empty JSON array: {path}")
    keys = set()
    for record in records:
        city = record["city"]
        timestamp = record["event_time"]
        if not isinstance(city, str) or not city.strip():
            raise ValueError(f"Invalid original city: {city!r}")
        parsed = datetime.strptime(timestamp, TIME_FORMAT)
        if parsed.strftime(TIME_FORMAT) != timestamp:
            raise ValueError(f"Unexpected original timestamp format: {timestamp!r}")
        key = (city, timestamp)
        if key in keys:
            raise ValueError(f"Duplicate in original dataset: {key}")
        keys.add(key)
        if not isinstance(record["variables"], dict):
            raise ValueError(f"Invalid variables for {key}")
    return records


def inject_issues(records, invalid_type_field, range_field, invalid_range, seed):
    rng = random.Random(seed)
    dirty = copy.deepcopy(records)
    # Disjoint original records for every issue; deterministic and reproducible.
    issue_types = (
        "city_case", "city_whitespace", "timestamp_format",
        "duplicate", "invalid_type", "out_of_range", "missing_city",
    )
    if len(records) < len(issue_types) * ISSUES_PER_TYPE:
        raise ValueError("Not enough original records for disjoint test cases.")
    indices = rng.sample(range(len(records)), len(issue_types) * ISSUES_PER_TYPE)
    events = []
    extras = []

    for position, issue in enumerate(issue_types):
        start = position * ISSUES_PER_TYPE
        for index in indices[start:start + ISSUES_PER_TYPE]:
            original = records[index]
            record = dirty[index] if position < 3 else copy.deepcopy(original)
            if issue == "city_case":
                record["city"] = original["city"].lower()
                field = "city"
                old, new = original["city"], record["city"]
            elif issue == "city_whitespace":
                record["city"] = "  " + original["city"] + "  "
                field = "city"
                old, new = original["city"], record["city"]
            elif issue == "timestamp_format":
                record["event_time"] = original["event_time"].replace("T", " ")
                field = "event_time"
                old, new = original["event_time"], record["event_time"]
            elif issue == "duplicate":
                field = "record"
                old, new = "one copy", "two copies"
            elif issue == "invalid_type":
                field = f"variables.{invalid_type_field}"
                old = original["variables"][invalid_type_field]
                new = "abc"
                record["variables"][invalid_type_field] = new
            elif issue == "out_of_range":
                field = f"variables.{range_field}"
                old = original["variables"][range_field]
                new = invalid_range
                record["variables"][range_field] = new
            else:
                field = "city"
                old, new = original["city"], None
                record["city"] = None

            if old == new:
                raise ValueError(f"Injection did not change {issue}: {index}")
            if position >= 3:
                extras.append(record)
            events.append({
                "issue": issue,
                "original_index": index,
                "original_city": original["city"],
                "original_event_time": original["event_time"],
                "field": field,
                "before": old,
                "after": new,
                "action": "modified_original" if position < 3 else "added_copy",
            })

    # Append extra copies: all original valid measurements remain recoverable.
    dirty.extend(extras)
    counts = dict(Counter(event["issue"] for event in events))
    report = {
        "original_records": len(records),
        "dirty_records": len(dirty),
        "modified_records": 3 * ISSUES_PER_TYPE,
        "extra_records": len(extras),
        "expected_repaired_records": 3 * ISSUES_PER_TYPE,
        "expected_duplicates_removed": ISSUES_PER_TYPE,
        "expected_invalid_records_rejected": 3 * ISSUES_PER_TYPE,
        "expected_processed_records": len(records),
        "issues": counts,
        "events": events,
    }
    return dirty, report


def write_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False, allow_nan=False)
        file.write("\n")


def main():
    raw_dir = PROJECT_DIR / "data" / "raw"
    dirty_dir = PROJECT_DIR / "data" / "dirty"
    outputs = []
    manifest = {"seed": SEED, "issues_per_type": ISSUES_PER_TYPE, "datasets": {}}
    for offset, (name, config) in enumerate(DATASETS.items()):
        filename, type_field, range_field, bad_range = config
        records = load_records(raw_dir / name / filename)
        dirty, report = inject_issues(records, type_field, range_field, bad_range, SEED + offset)
        if name == "air_quality":
            report["original_missing_pm10"] = sum(r["variables"]["pm10"] is None for r in records)
        manifest["datasets"][name] = report
        outputs.append((dirty_dir / name / filename, dirty))
        print(f"\n{name.upper()}")
        print(f"Original records       : {report['original_records']}")
        print(f"Dirty records          : {report['dirty_records']}")
        print(f"Expected repaired      : {report['expected_repaired_records']}")
        print(f"Expected duplicates    : {report['expected_duplicates_removed']}")
        print(f"Expected invalid       : {report['expected_invalid_records_rejected']}")
        print(f"Expected processed     : {report['expected_processed_records']}")
        for issue, count in report["issues"].items():
            print(f"  {issue}: {count}")
        if name == "air_quality":
            print(f"Original missing PM10  : {report['original_missing_pm10']}")

    for path, data in outputs:
        write_json(path, data)
    write_json(dirty_dir / "issues_manifest.json", manifest)
    print(f"\nDirty test datasets saved to: {dirty_dir}")
    print("Original files were not modified. Nothing was published to Kafka.")


if __name__ == "__main__":
    main()
