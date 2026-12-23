"""Weather pipeline: Open-Meteo -> raw JSON -> SQLite, with quality checks.

python pipeline.py                                    fetch the latest forecast
python pipeline.py --backfill 2025-01-01 2025-12-31   load past weather
python pipeline.py --check                            report on data quality
python pipeline.py --replay                           reload from saved raw files

Needs Python 3.9+ and nothing else. Weather data by Open-Meteo.com (CC BY 4.0).
"""

import argparse
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
FORECAST = "open-meteo"
ARCHIVE = "open-meteo-archive"  # reanalysis: models corrected with measurements
ATTEMPTS = 4

# Open-Meteo returns model output, not station readings, and revises it.
# Keeping fetched_at in the key preserves every version of each hour.
SCHEMA = """
CREATE TABLE IF NOT EXISTS locations (
    name      TEXT PRIMARY KEY,
    latitude  REAL NOT NULL,
    longitude REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS forecasts (
    location   TEXT NOT NULL REFERENCES locations(name),
    valid_at   TEXT NOT NULL,  -- UTC hour the value applies to
    variable   TEXT NOT NULL,
    source     TEXT NOT NULL,
    fetched_at TEXT NOT NULL,  -- UTC time we retrieved it
    value      REAL,           -- NULL if the API had no value
    unit       TEXT NOT NULL,
    PRIMARY KEY (location, valid_at, variable, source, fetched_at)
);
CREATE TABLE IF NOT EXISTS issues (
    location   TEXT NOT NULL,
    valid_at   TEXT NOT NULL,
    variable   TEXT NOT NULL,  -- '*' when the whole hour is missing
    source     TEXT NOT NULL,
    fetched_at TEXT NOT NULL,
    problem    TEXT NOT NULL,  -- missing_hour, missing_value or out_of_range
    PRIMARY KEY (location, valid_at, variable, source, fetched_at)
);

-- Newest forecast for each hour, flagged values included.
DROP VIEW IF EXISTS latest_forecasts;
CREATE VIEW latest_forecasts AS
SELECT location, valid_at, variable, source, MAX(fetched_at) AS fetched_at, value, unit
FROM forecasts
WHERE source = 'open-meteo'
GROUP BY location, valid_at, variable;

-- One good value per hour: archive first, then the newest forecast.
DROP VIEW IF EXISTS clean_weather;
CREATE VIEW clean_weather AS
SELECT location, valid_at, variable, value, unit, source, fetched_at
FROM (
    SELECT f.*, ROW_NUMBER() OVER (
        PARTITION BY location, valid_at, variable
        ORDER BY source = 'open-meteo-archive' DESC, fetched_at DESC
    ) AS choice
    FROM forecasts AS f
    WHERE NOT EXISTS (
        SELECT 1 FROM issues AS i
        WHERE i.location = f.location AND i.valid_at = f.valid_at
          AND i.variable = f.variable AND i.source = f.source
          AND i.fetched_at = f.fetched_at)
)
WHERE choice = 1;
"""


def fetch(config, location, period=None):
    """Return the API response, retrying network, rate-limit and server errors.

    period is a (start, end) pair of dates for past weather, or None for the forecast.
    """
    if period:
        base = config["archive_url"]
        window = {"start_date": period[0].isoformat(), "end_date": period[1].isoformat()}
    else:
        base = config["api_url"]
        window = {"past_days": config["past_days"],
                  "forecast_days": config["forecast_days"]}
    query = urllib.parse.urlencode({
        "latitude": location["latitude"],
        "longitude": location["longitude"],
        "hourly": ",".join(config["variables"]),
        "timezone": "GMT",
        **window,
    })
    url = f"{base}?{query}"
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            problem = f"HTTP {error.code}: {error.read().decode(errors='replace')[:300]}"
            if error.code != 429 and error.code < 500:
                raise RuntimeError(problem) from error  # a bad request won't fix itself
        except (OSError, ValueError) as error:
            problem = str(error)
        if attempt < ATTEMPTS:
            time.sleep(2 ** attempt)
    raise RuntimeError(f"gave up after {ATTEMPTS} attempts: {problem}")


def save_raw(raw_dir, source, location, response):
    """Save the untouched response with the details needed to replay it."""
    while True:  # one file per second, so quick runs never overwrite each other
        now = datetime.now(timezone.utc)
        folder = raw_dir / source / location["name"] / now.strftime("%Y-%m-%d")
        path = folder / f"{now.strftime('%H%M%S')}.json"
        if not path.exists():
            break
        time.sleep(0.2)
    record = {
        "source": source,
        "location": location,
        "fetched_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "response": response,
    }
    folder.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record), encoding="utf-8")
    return path


def to_rows(record):
    """Turn one saved response into one row per hour and variable."""
    response = record["response"]
    if response["utc_offset_seconds"] != 0:
        raise ValueError("expected UTC times from the API")
    hourly = response["hourly"]
    times = hourly["time"]
    rows = []
    for variable, values in hourly.items():
        if variable == "time":
            continue
        if len(values) != len(times):
            raise ValueError(f"{variable}: {len(values)} values for {len(times)} hours")
        unit = response["hourly_units"][variable]
        for valid_at, value in zip(times, values):
            rows.append((record["location"]["name"], f"{valid_at}Z", variable,
                         record["source"], record["fetched_at"], value, unit))
    if not rows:
        raise ValueError("response contained no hourly data")
    return rows


def find_issues(rows, valid_ranges):
    """Return one issue per missing hour, empty value or impossible value."""
    issues = []
    for location, valid_at, variable, source, fetched_at, value, _ in rows:
        low, high = valid_ranges.get(variable, (float("-inf"), float("inf")))
        if value is None:
            problem = "missing_value"
        elif not low <= value <= high:
            problem = "out_of_range"
        else:
            continue
        issues.append((location, valid_at, variable, source, fetched_at, problem))

    location, _, _, source, fetched_at, _, _ = rows[0]
    present = {row[1] for row in rows}
    hour = datetime.strptime(min(present), "%Y-%m-%dT%H:%MZ")
    last = datetime.strptime(max(present), "%Y-%m-%dT%H:%MZ")
    while hour < last:
        valid_at = hour.strftime("%Y-%m-%dT%H:%MZ")
        if valid_at not in present:
            issues.append((location, valid_at, "*", source, fetched_at, "missing_hour"))
        hour += timedelta(hours=1)
    return issues


def load(db, path, valid_ranges):
    """Load one raw file. Loading the same file again changes nothing."""
    record = json.loads(path.read_text(encoding="utf-8"))
    rows = to_rows(record)
    issues = find_issues(rows, valid_ranges)
    with db:  # one transaction: all of the file, or none of it
        db.execute(
            "INSERT INTO locations VALUES (:name, :latitude, :longitude) "
            "ON CONFLICT(name) DO UPDATE SET "
            "latitude = excluded.latitude, longitude = excluded.longitude",
            record["location"])
        db.executemany(
            "INSERT OR REPLACE INTO forecasts VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
        db.execute(
            "DELETE FROM issues WHERE location = ? AND source = ? AND fetched_at = ?",
            (record["location"]["name"], record["source"], record["fetched_at"]))
        db.executemany("INSERT INTO issues VALUES (?, ?, ?, ?, ?, ?)", issues)
    print(f"{record['location']['name']}: loaded {len(rows)} rows "
          f"({len(issues)} issues) from {path.name}")


def check(db, config):
    """Print a quality report. Return True if every location has a recent forecast."""
    healthy = True
    now = datetime.now(timezone.utc)
    for location in config["locations"]:
        name = location["name"]
        newest = db.execute(
            "SELECT MAX(fetched_at) FROM forecasts WHERE location = ? AND source = ?",
            (name, FORECAST)).fetchone()[0]
        if newest is None:
            print(f"{name}: NO FORECAST DATA")
            healthy = False
            continue
        fetched = datetime.strptime(newest, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        age = (now - fetched).total_seconds() / 3600
        stale = age > config["stale_after_hours"]
        healthy = healthy and not stale
        print(f"{name}: last forecast {age:.1f} hours ago ({'STALE' if stale else 'ok'})")
        first, last, hours = db.execute(
            "SELECT MIN(valid_at), MAX(valid_at), COUNT(DISTINCT valid_at) "
            "FROM clean_weather WHERE location = ?", (name,)).fetchone()
        print(f"  usable data: {hours} hours between {first} and {last}")
        counts = db.execute(
            "SELECT source, variable, problem, COUNT(*) FROM issues "
            "WHERE location = ? GROUP BY 1, 2, 3", (name,)).fetchall()
        for source, variable, problem, count in counts:
            print(f"  {source} {variable}: {count} x {problem}")
        if not counts:
            print("  no issues")
    return healthy


def main():
    parser = argparse.ArgumentParser(description="Fetch weather data into SQLite.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--backfill", nargs=2, type=date.fromisoformat,
                      metavar=("START", "END"), help="load past weather, dates as YYYY-MM-DD")
    mode.add_argument("--check", action="store_true", help="report on data quality")
    mode.add_argument("--replay", action="store_true",
                      help="reload saved raw files instead of calling the API")
    args = parser.parse_args()
    if args.backfill and args.backfill[0] > args.backfill[1]:
        parser.error("START must not be after END")

    config = json.loads((HERE / "config.json").read_text(encoding="utf-8"))
    raw_dir = HERE / config["raw_dir"]
    source = ARCHIVE if args.backfill else FORECAST
    failures = 0

    with closing(sqlite3.connect(HERE / config["database"])) as db:
        db.executescript(SCHEMA)
        if args.check:
            return 0 if check(db, config) else 1
        jobs = sorted(raw_dir.rglob("*.json")) if args.replay else config["locations"]
        for job in jobs:
            try:
                path = job if args.replay else save_raw(
                    raw_dir, source, job, fetch(config, job, args.backfill))
                load(db, path, config["valid_ranges"])
            except (RuntimeError, ValueError, KeyError) as error:
                failures += 1
                label = job if args.replay else job["name"]
                print(f"{label}: FAILED: {error!r}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
