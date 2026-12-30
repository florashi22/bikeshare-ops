import json
import pandas as pd
from pathlib import Path

# 1. Find the latest snapshot from each source
status_file = max(
    Path("data/raw/station_status").glob("*.json")
)

info_file = max(
    Path("data/raw/station_information").glob("*.json")
)

# 2. Load JSON files
with open(status_file) as f:
    status_data = json.load(f)

with open(info_file) as f:
    info_data = json.load(f)

# 3. Convert station records into DataFrames
status_df = pd.DataFrame(
    status_data["payload"]["data"]["stations"]
)

info_df = pd.DataFrame(
    info_data["payload"]["data"]["stations"]
)

# 4. Select relevant metadata columns
info_df = info_df[
    ["station_id", "name", "lat", "lon", "capacity"]
]

# 5. Join the two DataFrames
merged_df = status_df.merge(
    info_df,
    on="station_id",
    how="left",
    validate="one_to_one",
    indicator=True
)

# 6. Inspect the results
print("Status records:", len(status_df))
print("Information records:", len(info_df))
print("Joined records:", len(merged_df))

print("\nJoin quality:")
print(merged_df["_merge"].value_counts())

print("\nStation availability:")
print(merged_df[
    ["name", "capacity", "num_bikes_available",
     "num_docks_available", "is_installed"]
].head(10).to_string(index=False))

# Filter installed stations
installed = merged_df[merged_df["is_installed"] == 1]

# Stations allowing rentals and returns
rental_stations = installed[installed["is_renting"] == 1]
return_stations = installed[installed["is_returning"] == 1]

# Identify operational issues
bike_shortages = rental_stations[
    rental_stations["num_bikes_available"] == 0
]

full_stations = return_stations[
    return_stations["num_docks_available"] == 0
]

# Display KPIs
print("\n--- Operational KPIs ---")

print("Total stations:", len(merged_df))
print("Installed stations:", len(installed))
print("Inactive/uninstalled stations:", len(merged_df) - len(installed))
print("Available bikes:", rental_stations["num_bikes_available"].sum())
print("Stations without bikes:", len(bike_shortages))
print("Stations without empty docks:", len(full_stations))
print("Data collected at:", status_data["collected_at"])