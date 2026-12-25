"""Runs the whole pipeline: extract, transform, load, and record the run in etl_runs.

    export DATABASE_URL=postgresql://user:password@localhost:5432/weather
    python pipeline.py --days 7
"""
import argparse
import os
import sys
from datetime import datetime, timezone

import psycopg2

from extract import ExtractError, fetch_hourly
from load import init_schema, upsert_readings
from transform import to_rows

BASE_URL = "https://api.open-meteo.com/v1/forecast"
CITIES = [
    {"name": "Bengaluru", "lat": 12.9716, "lon": 77.5946},
    {"name": "Mangaluru", "lat": 12.9141, "lon": 74.8560},
    {"name": "Mumbai", "lat": 19.0760, "lon": 72.8777},
    {"name": "Delhi", "lat": 28.6139, "lon": 77.2090},
    {"name": "Chennai", "lat": 13.0827, "lon": 80.2707},
]


def run(conn, cities=CITIES, base_url=BASE_URL, days=7, session=None, backoff=1.0):
    init_schema(conn)
    started = datetime.now(timezone.utc)
    with conn.cursor() as cur:
        cur.execute("INSERT INTO etl_runs (started_at, status) VALUES (%s, 'running') RETURNING id", (started,))
        run_id = cur.fetchone()[0]
    conn.commit()

    extracted = rejected = loaded = 0
    errors = []
    for city in cities:
        try:
            payload = fetch_hourly(city, base_url, days=days, session=session, backoff=backoff)
        except ExtractError as error:
            errors.append(str(error))
            continue  # one failing city should not stop the others
        rows, bad = to_rows(city["name"], payload)
        extracted += len(rows) + bad
        rejected += bad
        loaded += upsert_readings(conn, rows)

    if not errors:
        status = "success"
    elif loaded:
        status = "partial"
    else:
        status = "failed"

    with conn.cursor() as cur:
        cur.execute(
            """UPDATE etl_runs SET finished_at = %s, rows_extracted = %s, rows_rejected = %s,
                   rows_loaded = %s, status = %s, error = %s WHERE id = %s""",
            (datetime.now(timezone.utc), extracted, rejected, loaded, status, "; ".join(errors) or None, run_id),
        )
    conn.commit()
    return {"status": status, "extracted": extracted, "rejected": rejected, "loaded": loaded, "errors": errors}


def main():
    parser = argparse.ArgumentParser(description="Weather ETL into PostgreSQL")
    parser.add_argument("--days", type=int, default=7, help="how many past days to load")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    args = parser.parse_args()
    if not args.database_url:
        sys.exit("Set DATABASE_URL or pass --database-url")

    conn = psycopg2.connect(args.database_url)
    result = run(conn, days=args.days)
    print(result)
    sys.exit(0 if result["status"] != "failed" else 1)


if __name__ == "__main__":
    main()
