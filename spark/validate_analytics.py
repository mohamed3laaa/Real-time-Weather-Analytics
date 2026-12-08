"""Independently verify Spark daily analytics against the original JSON files.

Run on Windows from the project root: python spark/validate_analytics.py
Requires PyMySQL. Reads the JSON and MariaDB tables; never writes to either.
"""

import json
import math
from collections import Counter, defaultdict
from datetime import datetime, date, time
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
WEATHER_FILE = BASE_DIR / "data/raw/weather/weather_data.json"
AIR_QUALITY_FILE = BASE_DIR / "data/raw/air_quality/air_quality_data.json"
DB_CONFIG = dict(host="127.0.0.1", port=3306, user="root", password="",
                 database="weather_db", connect_timeout=10)
MAX_PRINTED_ERRORS = 20


# 1. Independent aggregation helpers (no Spark or Kafka dependency)
def values(records, field):
    return [r[field] for r in records if r[field] is not None]


def average(numbers):
    return math.fsum(numbers) / len(numbers) if numbers else None


def most_frequent(numbers):
    if not numbers:
        return None
    counts = Counter(numbers)
    # Same documented tie rule: choose the smallest tied value.
    return min(counts, key=lambda n: (-counts[n], n))


def weather_metrics(records):
    temp = values(records, "temperature_2m")
    wind = values(records, "wind_speed_10m")
    rain = values(records, "precipitation")
    return {
        "avg_temperature": average(temp),
        "max_temperature": max(temp, default=None),
        "min_temperature": min(temp, default=None),
        "avg_humidity": average(values(records, "relative_humidity_2m")),
        "avg_apparent_temperature": average(values(records, "apparent_temperature")),
        "avg_wind_speed": average(wind),
        "max_wind_speed": max(wind, default=None),
        "max_wind_gust": max(values(records, "wind_gusts_10m"), default=None),
        "avg_pressure": average(values(records, "pressure_msl")),
        "total_precipitation": math.fsum(rain) if rain else None,
        "rainy_hours": sum(n > 0 for n in rain),
        "dominant_wind_direction": most_frequent(values(records, "wind_direction_10m")),
        "dominant_weather_code": most_frequent(values(records, "weather_code")),
        "record_count": len(records),
    }


def air_quality_metrics(records):
    result = {}
    for field in ("pm10", "pm2_5", "nitrogen_dioxide", "ozone", "us_aqi"):
        numbers = values(records, field)
        result[f"avg_{field}"] = average(numbers)
        result[f"max_{field}"] = max(numbers, default=None)
    result["record_count"] = len(records)
    result["pm10_count"] = len(values(records, "pm10"))
    return result


# 2. Rebuild expected daily results directly from the original nested JSON.
def expected_results(path, calculate):
    with path.open(encoding="utf-8") as file:
        raw = json.load(file)
    if not isinstance(raw, list) or not raw:
        raise ValueError(f"Expected a non-empty JSON array: {path}")
    groups = defaultdict(list)
    seen = set()
    for record in raw:
        timestamp = datetime.strptime(record["event_time"], "%Y-%m-%dT%H:%M")
        city = record["city"]
        if not isinstance(city, str) or not city.strip():
            raise ValueError(f"Invalid city in {path}")
        hourly_key = (city, timestamp)
        if hourly_key in seen:
            raise ValueError(f"Duplicate raw record in {path}: {hourly_key}")
        seen.add(hourly_key)
        groups[(city, timestamp.date())].append(record["variables"])
    return {key: calculate(records) for key, records in groups.items()}


# 3. Read actual results and database numeric column types.
def database_results(connection, table, metrics):
    columns = ("city", "event_time", *metrics)
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_SCALE "
            "FROM information_schema.COLUMNS "
            "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s", (table,)
        )
        types = {r["COLUMN_NAME"]: (r["DATA_TYPE"], r["NUMERIC_SCALE"])
                 for r in cursor.fetchall()}
        missing = set(columns) - types.keys()
        if missing:
            raise ValueError(f"{table}: missing database columns: {sorted(missing)}")
        # Table and column identifiers are fixed by the script, not user input.
        names = ", ".join(f"`{name}`" for name in columns)
        cursor.execute(f"SELECT {names} FROM `{table}`")
        rows = cursor.fetchall()

    actual = {}
    for row in rows:
        timestamp = row["event_time"]
        if isinstance(timestamp, datetime):
            if timestamp.time() != time(0):
                raise ValueError(f"{table}: non-midnight daily key: {timestamp}")
            day = timestamp.date()
        elif isinstance(timestamp, date):
            day = timestamp
        else:
            raise ValueError(f"{table}: invalid daily timestamp: {timestamp!r}")
        key = (row["city"], day)
        if key in actual:
            raise ValueError(f"{table}: duplicate daily row: {key}")
        actual[key] = row
    return actual, types


INTEGER_METRICS = {"rainy_hours", "dominant_wind_direction", "dominant_weather_code",
                   "record_count", "pm10_count", "max_us_aqi"}


def equal_value(metric, expected, actual, column_type):
    if expected is None or actual is None:
        return expected is None and actual is None
    if metric in INTEGER_METRICS:
        return expected == actual
    a, b = float(expected), float(actual)
    if not (math.isfinite(a) and math.isfinite(b)):
        return False
    data_type, scale = column_type
    if data_type in ("decimal", "numeric") and scale is not None:
        # Allow at most half a unit of the last stored decimal place, plus
        # a tiny floating-point margin. E.g. DECIMAL(...,2): 0.005.
        return abs(a - b) <= 0.5 * 10 ** (-int(scale)) + 1e-9
    if data_type == "float":
        return math.isclose(a, b, rel_tol=1e-6, abs_tol=1e-7)
    return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-8)


# 4. Compare every key and every metric, and report precise mismatches.
def compare(table, expected, actual, types):
    errors = []
    missing_keys = expected.keys() - actual.keys()
    extra_keys = actual.keys() - expected.keys()
    for key in sorted(missing_keys):
        errors.append(f"Missing daily row: {key}")
    for key in sorted(extra_keys):
        errors.append(f"Unexpected daily row: {key}")
    checked = 0
    for key in sorted(expected.keys() & actual.keys()):
        for metric, target in expected[key].items():
            found = actual[key][metric]
            checked += 1
            if not equal_value(metric, target, found, types[metric]):
                errors.append(f"{key[0]} | {key[1]} | {metric}: "
                              f"expected={target!r}, actual={found!r}")

    print(f"\n{'=' * 60}\n{table}\n{'=' * 60}")
    print(f"Expected daily rows : {len(expected)}")
    print(f"Actual daily rows   : {len(actual)}")
    print(f"Metric comparisons  : {checked}")
    print(f"Expected raw records: {sum(r['record_count'] for r in expected.values())}")
    print(f"Actual record_count : {sum(r['record_count'] for r in actual.values())}")
    if table == "air_quality_analytics":
        for label, rows in (("Expected", expected), ("Actual", actual)):
            available = sum(r["pm10_count"] for r in rows.values())
            total = sum(r["record_count"] for r in rows.values())
            print(f"{label} PM10: {available} available, {total - available} missing")
    print(f"Mismatches          : {len(errors)}")
    for error in errors[:MAX_PRINTED_ERRORS]:
        print(f"  - {error}")
    if len(errors) > MAX_PRINTED_ERRORS:
        print(f"  ... {len(errors) - MAX_PRINTED_ERRORS} more mismatches")
    print(f"RESULT: {'FAIL' if errors else 'PASS'}")
    return not errors


# 5. Entry point. Read both tables, using one connection.
def main():
    try:
        import pymysql
    except ImportError:
        print("Install PyMySQL first: python -m pip install pymysql")
        return 2
    try:
        datasets = (
            ("weather_analytics", expected_results(WEATHER_FILE, weather_metrics)),
            ("air_quality_analytics", expected_results(AIR_QUALITY_FILE, air_quality_metrics)),
        )
        connection = pymysql.connect(**DB_CONFIG, cursorclass=pymysql.cursors.DictCursor)
        try:
            results = []
            for table, expected in datasets:
                metrics = tuple(next(iter(expected.values())))
                actual, types = database_results(connection, table, metrics)
                results.append(compare(table, expected, actual, types))
        finally:
            connection.close()
    except (OSError, ValueError, KeyError, TypeError, pymysql.MySQLError) as error:
        print(f"VALIDATION ERROR: {error}")
        return 2
    print("\n" + "=" * 60)
    print("ALL ANALYTICS CHECKS PASSED" if all(results) else "ANALYTICS VALIDATION FAILED")
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
