import datetime
import httpx


TOKEN_URL = "https://digital.iservices.rte-france.com/token/oauth/"
DATA_URL  = "https://digital.iservices.rte-france.com/open_api/consumption/v1/short_term"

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

    def fetch_consumption(self, start: datetime, end: datetime) -> dict:
        if self._token is None:
            self._fetch_token()
        params = {
            "start_date": start.strftime("%Y-%m-%dT%H:%M:%S+01:00"),
            "end_date": end.strftime("%Y-%m-%dT%H:%M:%S+01:00"),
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
    records = data.get("short_term", [{}])[0].get("values", [])
    print(f"Got {len(records)} records")
    print(records[:1])