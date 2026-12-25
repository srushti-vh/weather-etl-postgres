"""Tests. The database tests need a real PostgreSQL:

    export DATABASE_URL=postgresql://user:password@localhost:5432/etl_test
    pytest

Without DATABASE_URL those tests are skipped. They DROP the readings and etl_runs tables,
so use a test database.
"""
import json
import os
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import psycopg2
import pytest

from extract import ExtractError, fetch_hourly
from load import init_schema, upsert_readings
from pipeline import run
from report import load_queries, run_query
from transform import to_rows


def make_payload(times, temps, hums, rains):
    return {"hourly": {"time": times, "temperature_2m": temps,
                       "relative_humidity_2m": hums, "precipitation": rains}}


GOOD = make_payload(
    ["2026-12-01T00:00", "2026-12-01T01:00", "2026-12-02T00:00"],
    [20.0, 22.0, 30.0], [80, 70, 60], [0.0, 1.5, 0.0],
)


class FakeAPI:
    """A small local web server that pretends to be the weather API.

    script maps a latitude (as text) to a list of (status, body) answers, used one per request.
    The last answer repeats. Requests are counted per latitude."""

    def __init__(self, script):
        self.script = script
        self.calls = {}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                lat = parse_qs(urlparse(self.path).query)["latitude"][0]
                answers = outer.script.get(lat, [(404, {})])
                n = outer.calls.get(lat, 0)
                outer.calls[lat] = n + 1
                status, body = answers[min(n, len(answers) - 1)]
                data = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *args):
                pass

        self.server = HTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1/forecast"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()


@pytest.fixture
def api():
    servers = []

    def start(script):
        servers.append(FakeAPI(script))
        return servers[-1]

    yield start
    for server in servers:
        server.close()


@pytest.fixture
def conn():
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is not set")
    connection = psycopg2.connect(url)
    with connection.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS readings, etl_runs")
    connection.commit()
    init_schema(connection)
    yield connection
    connection.close()


def count(conn, table="readings"):
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        return cur.fetchone()[0]


# ---------- transform ----------

def test_transform_keeps_good_rows():
    rows, rejected = to_rows("Bengaluru", GOOD)
    assert rejected == 0
    assert rows[0] == ("Bengaluru", datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc), 20.0, 80, 0.0)
    assert len(rows) == 3


def test_transform_rejects_gaps_and_impossible_values():
    payload = make_payload(
        ["2026-12-01T00:00", "2026-12-01T01:00", "2026-12-01T02:00", "2026-12-01T03:00", "2026-12-01T04:00"],
        [20.0, None, 20.0, 99.0, 20.0],   # row 2 is a gap, row 4 is too hot
        [80, 70, 140, 50, 60],            # row 3 has humidity over 100
        [0.0, 0.0, 0.0, 0.0, -1.0],       # row 5 has negative rain
    )
    rows, rejected = to_rows("X", payload)
    assert len(rows) == 1          # only the first row is valid
    assert rejected == 4


def test_transform_rejects_rows_when_a_list_is_too_short():
    payload = make_payload(["2026-12-01T00:00", "2026-12-01T01:00"], [20.0], [80, 70], [0.0, 0.0])
    rows, rejected = to_rows("X", payload)
    assert len(rows) == 1 and rejected == 1


def test_transform_handles_empty_payload():
    assert to_rows("X", {}) == ([], 0)


# ---------- extract ----------

CITY = {"name": "Bengaluru", "lat": 12.9716, "lon": 77.5946}


def test_extract_returns_json(api):
    server = api({"12.9716": [(200, GOOD)]})
    assert fetch_hourly(CITY, server.url, backoff=0) == GOOD


def test_extract_retries_after_429_then_succeeds(api):
    server = api({"12.9716": [(429, {}), (503, {}), (200, GOOD)]})
    assert fetch_hourly(CITY, server.url, backoff=0) == GOOD
    assert server.calls["12.9716"] == 3


def test_extract_gives_up_after_the_retry_limit(api):
    server = api({"12.9716": [(500, {})]})
    with pytest.raises(ExtractError):
        fetch_hourly(CITY, server.url, retries=2, backoff=0)
    assert server.calls["12.9716"] == 3


def test_extract_does_not_retry_a_404(api):
    server = api({"12.9716": [(404, {})]})
    with pytest.raises(ExtractError):
        fetch_hourly(CITY, server.url, backoff=0)
    assert server.calls["12.9716"] == 1


# ---------- load (real PostgreSQL) ----------

def test_upsert_twice_does_not_duplicate(conn):
    rows, _ = to_rows("Bengaluru", GOOD)
    upsert_readings(conn, rows)
    upsert_readings(conn, rows)
    assert count(conn) == 3


def test_upsert_updates_an_existing_row(conn):
    first = [("Bengaluru", datetime(2026, 12, 1, tzinfo=timezone.utc), 20.0, 80, 0.0)]
    second = [("Bengaluru", datetime(2026, 12, 1, tzinfo=timezone.utc), 25.5, 80, 0.0)]
    upsert_readings(conn, first)
    upsert_readings(conn, second)
    with conn.cursor() as cur:
        cur.execute("SELECT temperature_c FROM readings")
        assert cur.fetchall() == [(25.5,)]


def test_duplicate_keys_in_one_batch_do_not_crash(conn):
    ts = datetime(2026, 12, 1, tzinfo=timezone.utc)
    written = upsert_readings(conn, [("A", ts, 20.0, 80, 0.0), ("A", ts, 21.0, 80, 0.0)])
    assert written == 1
    with conn.cursor() as cur:
        cur.execute("SELECT temperature_c FROM readings")
        assert cur.fetchall() == [(21.0,)]


# ---------- whole pipeline (fake API + real PostgreSQL) ----------

CITIES = [{"name": "A", "lat": 1.0, "lon": 1.0}, {"name": "B", "lat": 2.0, "lon": 2.0}]


def test_pipeline_loads_every_city_and_logs_the_run(api, conn):
    server = api({"1.0": [(200, GOOD)], "2.0": [(200, GOOD)]})
    result = run(conn, CITIES, server.url, backoff=0)
    assert result["status"] == "success"
    assert count(conn) == 6
    with conn.cursor() as cur:
        cur.execute("SELECT status, rows_extracted, rows_rejected, rows_loaded, finished_at IS NOT NULL FROM etl_runs")
        assert cur.fetchall() == [("success", 6, 0, 6, True)]


def test_running_the_pipeline_twice_keeps_the_same_rows(api, conn):
    server = api({"1.0": [(200, GOOD)], "2.0": [(200, GOOD)]})
    run(conn, CITIES, server.url, backoff=0)
    run(conn, CITIES, server.url, backoff=0)
    assert count(conn) == 6
    assert count(conn, "etl_runs") == 2


def test_one_failing_city_gives_a_partial_run(api, conn):
    server = api({"1.0": [(200, GOOD)], "2.0": [(500, {})]})
    result = run(conn, CITIES, server.url, backoff=0)
    assert result["status"] == "partial"
    assert count(conn) == 3
    with conn.cursor() as cur:
        cur.execute("SELECT status, error FROM etl_runs")
        status, error = cur.fetchone()
    assert status == "partial" and "B" in error


def test_all_cities_failing_gives_a_failed_run(api, conn):
    server = api({"1.0": [(500, {})], "2.0": [(500, {})]})
    result = run(conn, CITIES, server.url, backoff=0)
    assert result["status"] == "failed"
    assert count(conn) == 0


def test_rejected_rows_are_counted(api, conn):
    bad = make_payload(["2026-12-01T00:00", "2026-12-01T01:00"], [20.0, None], [80, 80], [0.0, 0.0])
    server = api({"1.0": [(200, bad)], "2.0": [(200, GOOD)]})
    result = run(conn, CITIES, server.url, backoff=0)
    assert result["rejected"] == 1
    assert result["loaded"] == 4


# ---------- SQL queries ----------

def load_sample(conn):
    rows = []
    for day, temp in [(1, 20.0), (2, 22.0), (3, 30.0), (4, 24.0)]:
        rows.append(("Bengaluru", datetime(2026, 12, day, 6, tzinfo=timezone.utc), temp, 60, 1.0))
        rows.append(("Bengaluru", datetime(2026, 12, day, 12, tzinfo=timezone.utc), temp, 40, 0.5))
    upsert_readings(conn, rows)


def test_daily_summary_query(conn):
    load_sample(conn)
    _, result = run_query(conn, load_queries()["daily_summary"])
    first = result[0]
    assert first[0] == "Bengaluru" and str(first[1]) == "2026-12-01"
    assert float(first[2]) == 20.0          # average temperature
    assert float(first[4]) == 50.0          # average humidity (60 and 40)
    assert float(first[5]) == 1.5           # total rain (1.0 and 0.5)
    assert len(result) == 4


def test_moving_average_query(conn):
    load_sample(conn)
    _, result = run_query(conn, load_queries()["moving_average"])
    averages = [float(row[3]) for row in result]
    # days: 20, 22, 30, 24 -> 3-day moving averages: 20, 21, 24, 25.3
    assert averages == [20.0, 21.0, 24.0, 25.3]


def test_hottest_hour_query(conn):
    load_sample(conn)
    _, result = run_query(conn, load_queries()["hottest_hour_per_city"])
    assert len(result) == 1
    assert result[0][2] == 30.0
    assert result[0][1].day == 3
