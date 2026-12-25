"""Load step: write rows into PostgreSQL. Running it twice does not create duplicates."""
from psycopg2.extras import execute_values

SCHEMA = """
CREATE TABLE IF NOT EXISTS readings (
    city             TEXT             NOT NULL,
    ts               TIMESTAMPTZ      NOT NULL,
    temperature_c    DOUBLE PRECISION NOT NULL,
    humidity_pct     DOUBLE PRECISION NOT NULL,
    precipitation_mm DOUBLE PRECISION NOT NULL,
    loaded_at        TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (city, ts)
);
CREATE TABLE IF NOT EXISTS etl_runs (
    id             SERIAL PRIMARY KEY,
    started_at     TIMESTAMPTZ NOT NULL,
    finished_at    TIMESTAMPTZ,
    rows_extracted INTEGER NOT NULL DEFAULT 0,
    rows_rejected  INTEGER NOT NULL DEFAULT 0,
    rows_loaded    INTEGER NOT NULL DEFAULT 0,
    status         TEXT NOT NULL,
    error          TEXT
);
"""


def init_schema(conn):
    with conn.cursor() as cur:
        cur.execute(SCHEMA)
    conn.commit()


def upsert_readings(conn, rows):
    """Inserts new rows and updates rows that already exist. Returns the number of rows written."""
    # One statement cannot touch the same key twice, so keep the last row for each (city, ts).
    unique = list({(row[0], row[1]): row for row in rows}.values())
    if not unique:
        return 0
    with conn.cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO readings (city, ts, temperature_c, humidity_pct, precipitation_mm)
               VALUES %s
               ON CONFLICT (city, ts) DO UPDATE SET
                   temperature_c = EXCLUDED.temperature_c,
                   humidity_pct = EXCLUDED.humidity_pct,
                   precipitation_mm = EXCLUDED.precipitation_mm,
                   loaded_at = now()""",
            unique,
        )
    conn.commit()
    return len(unique)
