# verify_setup.py
import httpx
from deltalake import write_deltalake
import polars as pl
import os
from dotenv import load_dotenv

load_dotenv()

MINIO_OPTS = {
    "endpoint_url": "http://localhost:9000",
    "aws_access_key_id": os.getenv("MINIO_ROOT_USER", "minioadmin"),
    "aws_secret_access_key": os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    "allow_http": "true",
}

results = {}

# 1. OpenMeteo
print("1. Testing OpenMeteo...")
try:
    resp = httpx.get(
        "https://api.open-meteo.com/v1/forecast",
        params={
            "latitude": 48.69,
            "longitude": 6.18,
            "hourly": "temperature_2m",
            "forecast_days": 1,
            "timezone": "Europe/Paris",
        },
        timeout=30,
    )
    resp.raise_for_status()
    hours = len(resp.json()["hourly"]["time"])
    print(f"   OK — got {hours} hourly records")
    results["openmeteo"] = "ok"
except httpx.HTTPStatusError as e:
    print(f"   FAIL — HTTP {e.response.status_code} (transient? retry in a moment)")
    results["openmeteo"] = f"http_{e.response.status_code}"
except httpx.TimeoutException:
    print("   FAIL — timeout")
    results["openmeteo"] = "timeout"
except Exception as e:
    print(f"   FAIL — {e}")
    results["openmeteo"] = "error"

# 2. MinIO / Delta Lake
print("2. Testing MinIO + Delta Lake write...")
try:
    df = pl.DataFrame({"test_col": [1, 2, 3]})
    write_deltalake(
        "s3://bronze/test",
        df.to_arrow(),
        storage_options=MINIO_OPTS,
        mode="overwrite",
    )
    print("   OK — write successful")
    results["minio"] = "ok"
except Exception as e:
    print(f"   FAIL — {e}")
    print("   Is docker compose up? Check: docker compose ps")
    results["minio"] = "error"

# 3. RTE auth
print("3. Testing RTE auth...")
client_id     = os.getenv("RTE_CLIENT_ID")
client_secret = os.getenv("RTE_CLIENT_SECRET")

if not client_id or not client_secret:
    print("   SKIP — RTE_CLIENT_ID / RTE_CLIENT_SECRET not set in .env")
    results["rte_auth"] = "skipped"
else:
    try:
        r = httpx.post(
            "https://digital.iservices.rte-france.com/token/oauth/",
            auth=(client_id, client_secret),
            data={"grant_type": "client_credentials"},
            timeout=30,
        )
        r.raise_for_status()
        token = r.json()["access_token"]
        print("   OK — token obtained")
        results["rte_auth"] = "ok"

        # 4. RTE data endpoint
        print("4. Testing RTE consumption endpoint...")
        from datetime import datetime, timedelta
        now   = datetime.now()
        start = (now - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S+01:00")
        end   = now.strftime("%Y-%m-%dT%H:%M:%S+01:00")

        r2 = httpx.get(
            "https://digital.iservices.rte-france.com/open_api/consumption/v1/short_term",
            headers={"Authorization": f"Bearer {token}"},
            params={"start_date": start, "end_date": end},
            timeout=60,
        )
        if r2.status_code == 200:
            data = r2.json()
            records = data.get("short_term", [{}])[0].get("values", [])
            print(f"   OK — got {len(records)} records")
            results["rte_data"] = "ok"
        else:
            err = r2.json()
            print(f"   FAIL — {r2.status_code}: {err.get('error_description', err)}")
            results["rte_data"] = f"http_{r2.status_code}"

    except httpx.TimeoutException:
        print("   FAIL — timeout (RTE servers are slow, try timeout=120)")
        results["rte_auth"] = "timeout"
    except Exception as e:
        print(f"   FAIL — {e}")
        results["rte_auth"] = "error"

# Summary
print("\n--- Summary ---")
all_ok = True
for check, status in results.items():
    icon = "ok" if status == "ok" else ("--" if status == "skipped" else "!!")
    print(f"  [{icon}] {check}: {status}")
    if status not in ("ok", "skipped"):
        all_ok = False

if all_ok:
    print("\nAll checks passed — ready to run the pipeline.")
else:
    print("\nSome checks failed — fix the issues above before proceeding.")