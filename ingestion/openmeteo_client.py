# ingestion/openmeteo_client.py

import httpx
from datetime import date


BASE_URL_HISTORICAL = "https://archive-api.open-meteo.com/v1/archive"
BASE_URL_FORECAST   = "https://api.open-meteo.com/v1/forecast"

NANCY_LAT = 48.69
NANCY_LON = 6.18

def fetch_historical(start_date, end_date):
    # Request UTC: in Europe/Paris mode the API returns 24 local hours even on
    # 23/25-hour DST days, so one hour is lost or duplicated every spring/autumn.
    # start_date/end_date are therefore UTC days.
    params = {
        "latitude": NANCY_LAT,
        "longitude": NANCY_LON,
        "hourly": "temperature_2m,windspeed_10m,precipitation,cloudcover",
        "timezone": "GMT",
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
    }
    resp = httpx.get(BASE_URL_HISTORICAL, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


def fetch_forecast():
    params = {
        "latitude": NANCY_LAT,
        "longitude": NANCY_LON,
        "hourly": "temperature_2m,windspeed_10m,precipitation,cloudcover",
        "forecast_days": 3,
        "timezone": "Europe/Paris",
    }
    resp = httpx.get(BASE_URL_FORECAST, params=params, timeout=30)
    resp.raise_for_status()
    return resp.json()


if __name__ == "__main__":
    data = fetch_historical(date(2024, 1, 1), date(2024, 1, 7))
    print(f"Got {len(data['hourly']['time'])} hourly records")
    data = fetch_forecast()
    print(f"Got {len(data['hourly']['time'])} hourly records")
    # Dumps data to a file for inspection
    with open("openmeteo_data.json", "w") as f:
        import json
        json.dump(data, f, indent=2)