# Weather ETL into PostgreSQL

A small pipeline that pulls hourly weather for five Indian cities from the free
[Open-Meteo](https://open-meteo.com/) API, cleans it and loads it into PostgreSQL. Then a few SQL
queries (grouping, window functions, `DISTINCT ON`) summarise the data.

## How it works

| Step | File | What it does |
|---|---|---|
| Extract | `extract.py` | Calls the API for each city. Retries with a growing pause on timeouts, 429 and 5xx. Does not retry a 404. |
| Transform | `transform.py` | Turns the response into rows. Rows with gaps (`null`) or impossible values (humidity over 100, negative rain, temperature outside -60 to 60 C) are rejected and counted. |
| Load | `load.py` | Writes to PostgreSQL with `INSERT ... ON CONFLICT DO UPDATE`, so running it again updates rows and never duplicates them. |
| Run | `pipeline.py` | Runs the three steps for every city and records each run in an `etl_runs` table (rows extracted, rejected, loaded, status, error). One failing city gives a `partial` run and the others still load. |
| Query | `queries.sql`, `report.py` | Daily summary, 3-day moving average and hottest hour per city. |

## Run it

You need Python 3 and a PostgreSQL database.

```
pip install -r requirements.txt
export DATABASE_URL=postgresql://user:password@localhost:5432/weather
python pipeline.py --days 7
python report.py
```

## Test it

The pipeline tests start a small local web server that pretends to be the API, and they use a real
PostgreSQL database, so no internet is needed. Use a separate test database, because the tests drop
the `readings` and `etl_runs` tables.

```
export DATABASE_URL=postgresql://user:password@localhost:5432/etl_test
pytest
```

Without `DATABASE_URL` the database tests are skipped.

## Limits

- Open-Meteo is called live only when you run `pipeline.py`. The tests use fake responses, so the
  real API format is only checked when you run it yourself.
- Timestamps are stored in UTC.
- `rows_loaded` counts rows written (inserted or updated), not only new rows.
