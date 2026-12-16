import datetime
from zoneinfo import ZoneInfo

import httpx


TOKEN_URL = "https://digital.iservices.rte-france.com/token/oauth/"
DATA_URL  = "https://digital.iservices.rte-france.com/open_api/consumption/v1/short_term"

PARIS = ZoneInfo("Europe/Paris")
# The API rejects REALISED requests longer than ~155 days with CONSUMPTION_SHORTTERM_F03.
MAX_DAYS_PER_CALL = 90


def _rte_timestamp(dt: datetime.datetime) -> str:
    """Format for the API with the correct Paris offset (+01:00 in winter, +02:00 in summer).

    Naive datetimes are taken as Paris wall-clock time.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=PARIS)
    return dt.astimezone(PARIS).isoformat(timespec="seconds")


def series_values(raw: dict, series_type: str = "REALISED") -> list[dict]:
    """Return the values of one series (REALISED, ID, D-1, D-2) from an API response."""
    for series in raw.get("short_term", []):
        if series.get("type") == series_type:
            return series.get("values", [])
    raise ValueError(f"No {series_type} series in RTE response")

class RTEClient:

    def __init__(self, client_id: str, client_secret: str):
        self.client_id = client_id
        self.client_secret = client_secret
        self._token = None

    def _fetch_token(self) -> str:
        resp = httpx.post(
            TOKEN_URL,
            auth=(self.client_id, self.client_secret),
            data={"grant_type": "client_credentials"},
            timeout=30,
        )
        resp.raise_for_status()
        self._token = resp.json()["access_token"]
        return self._token

    def fetch_consumption(
        self,
        start: datetime.datetime,
        end: datetime.datetime,
        series_type: str = "REALISED",
    ) -> dict:
        """Fetch one consumption series for [start, end). REALISED is measured load."""
        if self._token is None:
            self._fetch_token()
        params = {
            "type": series_type,
            "start_date": _rte_timestamp(start),
            "end_date": _rte_timestamp(end),
        }
        try:
            return self._make_request(params)
        except httpx.HTTPStatusError as e:
            if e.response.status_code == 401:
                self._token = None
                self._fetch_token()
                return self._make_request(params)
            else:
                raise

    def _make_request(self, params, timeout=30):
        resp = httpx.get(DATA_URL, headers={"Authorization": f"Bearer {self._token}"}, params=params, timeout=timeout)
        resp.raise_for_status()
        return resp.json()


if __name__ == "__main__":
    import os
    from dotenv import load_dotenv
    from datetime import datetime, timedelta
    load_dotenv()

    client_id     = os.getenv("RTE_CLIENT_ID")
    client_secret = os.getenv("RTE_CLIENT_SECRET")

    client = RTEClient(client_id, client_secret)
    now   = datetime.now()
    start = now - timedelta(days=3)
    end   = now
    data = client.fetch_consumption(start, end)
    # Dumps data to a file for inspection
    with open("rte_data.json", "w") as f:
        import json
        json.dump(data, f, indent=2)
    records = series_values(data)
    print(f"Got {len(records)} records")
    print(records[:1])