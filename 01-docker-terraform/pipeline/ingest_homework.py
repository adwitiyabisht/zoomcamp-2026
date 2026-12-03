import pandas as pd
from sqlalchemy import create_engine

DB_URL = "postgresql://root:root@localhost:5432/ny_taxi"
engine = create_engine(DB_URL)

df_green = pd.read_parquet("green_tripdata_2025-11.parquet")
df_green.to_sql(name="green_taxi_data", con=engine, if_exists="replace", index=False)
print(f"Loaded {len(df_green)} rows into green_taxi_trips")

df_zones = pd.read_csv("taxi_zone_lookup.csv")
df_zones.to_sql(name="taxi_zones", con=engine, if_exists="replace", index=False)
print(f"Loaded {len(df_zones)} rows into taxi_zones")