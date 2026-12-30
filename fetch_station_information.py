import requests
import json
from datetime import datetime, timezone
from pathlib import Path

# 1. Define our data source
url = "https://gbfs.lyft.com/gbfs/2.3/bkn/en/station_information.json"

# 2. Fetch live data
response = requests.get(url, timeout=30)
response.raise_for_status()

data = response.json()

# 3. Extract station records
stations = data["data"]["stations"]

# 4. Create ingestion metadata
collected_at = datetime.now(timezone.utc)

# 5. Create raw data folder
raw_dir = Path("data/raw/station_information")
raw_dir.mkdir(parents=True, exist_ok=True)

# 6. Save the raw API response
filename = collected_at.strftime("%Y%m%d_%H%M%S") + ".json"

with open(raw_dir / filename, "w") as f:
    json.dump({
        "collected_at": collected_at.isoformat(),
        "source_url": url,
        "payload": data
    }, f, indent=2)

# 7. Inspect the results
print("Stations collected:", len(stations))
print("Collection time:", collected_at)
print("First station:", stations[0])
print("Refresh TTL:", data.get("ttl"))
print("File saved:", raw_dir / filename)