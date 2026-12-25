"""Transform step: turn the API response into clean rows, and count the rows we reject."""
from datetime import datetime, timezone

TEMP_RANGE = (-60.0, 60.0)
HUMIDITY_RANGE = (0.0, 100.0)


def to_rows(city_name, payload):
    """Returns (rows, rejected). A row is (city, ts, temperature_c, humidity_pct, precipitation_mm)."""
    hourly = payload.get("hourly") or {}
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    humidity = hourly.get("relative_humidity_2m", [])
    rain = hourly.get("precipitation", [])

    rows = []
    rejected = 0
    for i, stamp in enumerate(times):
        try:
            temp, hum, mm = temps[i], humidity[i], rain[i]
            ts = datetime.strptime(stamp, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
        except (IndexError, ValueError):
            rejected += 1
            continue
        if temp is None or hum is None or mm is None:
            rejected += 1  # the API sometimes has gaps
            continue
        if not (TEMP_RANGE[0] <= temp <= TEMP_RANGE[1]) or not (HUMIDITY_RANGE[0] <= hum <= HUMIDITY_RANGE[1]) or mm < 0:
            rejected += 1  # impossible value
            continue
        rows.append((city_name, ts, temp, hum, mm))
    return rows, rejected
