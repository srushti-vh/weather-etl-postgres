"""Extract step: download hourly weather for one city from the Open-Meteo API.

The request is retried with a growing pause on timeouts, 429 and 5xx errors.
Other errors (such as 404) are not retried because trying again will not help.
"""
import time

import requests

RETRY_STATUS = {429, 500, 502, 503, 504}


class ExtractError(Exception):
    pass


def fetch_hourly(city, base_url, days=7, retries=3, backoff=1.0, session=None, timeout=15):
    session = session or requests.Session()
    params = {
        "latitude": city["lat"],
        "longitude": city["lon"],
        "hourly": "temperature_2m,relative_humidity_2m,precipitation",
        "past_days": days,
        "forecast_days": 1,
        "timezone": "UTC",
    }
    last_error = None
    for attempt in range(retries + 1):
        try:
            response = session.get(base_url, params=params, timeout=timeout)
        except requests.RequestException as error:
            last_error = error
        else:
            if response.status_code == 200:
                try:
                    return response.json()
                except ValueError:
                    raise ExtractError(f"{city['name']}: response was not valid JSON")
            if response.status_code not in RETRY_STATUS:
                raise ExtractError(f"{city['name']}: HTTP {response.status_code}")
            last_error = f"HTTP {response.status_code}"
        if attempt < retries:
            time.sleep(backoff * 2 ** attempt)
    raise ExtractError(f"{city['name']}: gave up after {retries + 1} tries ({last_error})")
