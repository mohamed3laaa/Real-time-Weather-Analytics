import json
from pathlib import Path
from collections import Counter


BASE_DIR = Path(__file__).resolve().parent.parent

FILES = {
    "Weather": BASE_DIR / "data/raw/weather/weather_data.json",
    "Air Quality": BASE_DIR / "data/raw/air_quality/air_quality_data.json"
}


for name, path in FILES.items():

    with open(path, "r", encoding="utf-8") as file:
        records = json.load(file)

    # Identify each record by city and timestamp
    keys = [
        (record["city"], record["event_time"])
        for record in records
    ]

    # Count duplicate records
    counts = Counter(keys)

    duplicates = sum(
        count - 1
        for count in counts.values()
        if count > 1
    )

    # Count missing values
    nulls = sum(
        value is None
        for record in records
        for value in record["variables"].values()
    )

    print(f"\n{'=' * 40}")
    print(name)
    print("=" * 40)

    print("Total Records:", len(records))
    print("Duplicate Records:", duplicates)
    print("Unique City-Time Keys:", len(set(keys)))
    print("Null Values:", nulls)

        # Analyze missing values by variable
    nulls_by_variable = Counter()

    for record in records:
        for variable, value in record["variables"].items():
            if value is None:
                nulls_by_variable[variable] += 1

    print("\nMissing Values by Variable:")

    for variable, count in nulls_by_variable.items():
        print(f"{variable}: {count}")

    # Show examples of records containing missing values
    print("\nSample Records with Missing Values:")

    samples = [
        record for record in records
        if any(value is None for value in record["variables"].values())
    ]

    for record in samples[:5]:
        missing = [
            variable
            for variable, value in record["variables"].items()
            if value is None
        ]

        print(
            f"City: {record['city']} | "
            f"Time: {record['event_time']} | "
            f"Missing: {missing}"
        )