import pandas as pd
import clickhouse_connect
import os
from datetime import datetime, timezone
from dotenv import load_dotenv
import requests


load_dotenv()


client = clickhouse_connect.get_client(
  host=os.getenv("CLICKHOUSE_HOST"),
  port=int(os.getenv("CLICKHOUSE_PORT")),
  username=os.getenv("CLICKHOUSE_USERNAME"),
  password=str(os.getenv("CLICKHOUSE_PASSWORD")),
  # database=os.getenv("CLICKHOUSE_DATABASE"),
)


client.command(f"CREATE DATABASE IF NOT EXISTS {os.getenv("CLICKHOUSE_DATABASE")}")
client.command(f"USE {os.getenv("CLICKHOUSE_DATABASE")}")


api_url=str(os.getenv("AVIATIONSTACK_FLIGHTS_URL"))
api_access_key=os.getenv("AVIATIONSTACK_ACCESS_KEY")


# Raw layer: fixed, hand-written schema. Store what the API sends; clean & cast in staging.
# - Everything Nullable, except the ORDER BY columns and load metadata (ClickHouse sorting keys can't be Nullable).
# - Timestamps kept as raw strings: Aviationstack labels local airport time as "+00:00",
#   so parse them in staging (e.g. parseDateTime64BestEffortOrNull) instead of at load time.
# - Append-only MergeTree: every poll is kept; deduplicate (latest ingested_at) in staging.

RAW_TABLES = {
  "flights": {
    "columns": {
      "flight_date":            "String",
      "departure_airport_iata": "String",
      "flight_status":          "Nullable(String)",
      "departure_delay":        "Nullable(Int32)",
      "scheduled_departure":    "Nullable(String)",
      "estimated_departure":    "Nullable(String)",
      "actual_departure":       "Nullable(String)",
      "flight_number":          "Nullable(String)",
      "flight_iata":            "Nullable(String)",
      "airline_iata":           "Nullable(String)",
      "airline_name":           "Nullable(String)",
      "arrival_airport_iata":   "Nullable(String)",
      "ingested_at":            "DateTime64(3, 'UTC')",
    },
    "order_by": "(flight_date, departure_airport_iata, ingested_at)",
  },
  "airports": {
    "columns": {
      "airport_iata":     "Nullable(String)",
      "airport_icao":     "Nullable(String)",
      "airport_name":     "Nullable(String)",
      "airport_timezone": "Nullable(String)",
      "ingested_at":      "DateTime64(3, 'UTC')",
    },
    "order_by": "ingested_at",
  },
  "airlines": {
    "columns": {
      "airline_iata": "Nullable(String)",
      "airline_icao": "Nullable(String)",
      "airline_name": "Nullable(String)",
      "ingested_at":  "DateTime64(3, 'UTC')",
    },
    "order_by": "ingested_at",
  },
}

# Columns that are in the sorting key must not be NULL: fall back to an empty string.
NON_NULL_DEFAULTS = {"flight_date": "", "departure_airport_iata": ""}


def create_raw_table(table_name: str) -> None:
  spec = RAW_TABLES[table_name]
  cols = ",\n    ".join(f"{name} {ch_type}" for name, ch_type in spec["columns"].items())
  client.command(f"""
  CREATE TABLE IF NOT EXISTS {table_name} (
    {cols}
  ) ENGINE = MergeTree()
  ORDER BY {spec["order_by"]}
  """)


departure_airports_iata = ["CGK", "DPS"]


def fetch_flights(dep_iata: str) -> list[dict]:
  params = {
    "access_key": api_access_key,
    "limit": 100,
    "offset": 0,
    "dep_iata": dep_iata,
    "flight_status": "active"
  }
  response=requests.get(api_url, params=params)
  response.raise_for_status()
  # response.json() already returns a Python dict -- no need for pd.read_json
  response_data=response.json()
  pagination=response_data.get("pagination", {})
  print(f"{dep_iata}: got {pagination.get('count')} of {pagination.get('total')} active flights")
  return response_data["data"]


flight_records=[]
for dep_iata in departure_airports_iata:
  flight_records.extend(fetch_flights(dep_iata))

# Flatten every flight record once: nested keys become "departure.delay", "airline.iata", ...
raw_df=pd.json_normalize(flight_records)

# One timestamp for the whole batch, so staging can pick the latest poll per flight
ingested_at=datetime.now(timezone.utc)

# reindex (not [[...]]) so a key the API omits becomes an all-null column instead of a KeyError
flights_data_df=raw_df.reindex(columns=[
  "flight_date", "departure.iata", "flight_status", "departure.delay", "departure.scheduled",
  "departure.estimated", "departure.actual", "flight.number", "flight.iata",
  "airline.iata", "airline.name", "arrival.iata",
]).rename(columns={
  "departure.iata": "departure_airport_iata",
  "departure.delay": "departure_delay",
  "departure.scheduled": "scheduled_departure",
  "departure.estimated": "estimated_departure",
  "departure.actual": "actual_departure",
  "flight.number": "flight_number",
  "flight.iata": "flight_iata",
  "airline.iata": "airline_iata",
  "airline.name": "airline_name",
  "arrival.iata": "arrival_airport_iata",
})

arrival_airports_data_df=raw_df.reindex(columns=[
  "arrival.iata", "arrival.icao", "arrival.airport", "arrival.timezone",
]).rename(columns={
  "arrival.iata": "airport_iata",
  "arrival.icao": "airport_icao",
  "arrival.airport": "airport_name",
  "arrival.timezone": "airport_timezone",
}).drop_duplicates()

airlines_data_df=raw_df.reindex(columns=[
  "airline.iata", "airline.icao", "airline.name",
]).rename(columns={
  "airline.iata": "airline_iata",
  "airline.icao": "airline_icao",
  "airline.name": "airline_name",
}).drop_duplicates()

for df in (flights_data_df, arrival_airports_data_df, airlines_data_df):
  df["ingested_at"]=ingested_at


flights_data_df.info()


arrival_airports_data_df.info()


airlines_data_df.info()


def to_rows(table_name: str, df: pd.DataFrame) -> list[list]:
  """Convert a DataFrame to plain Python rows matching the table schema (NaN -> None).

  Built in plain Python on purpose: pandas would turn an int column with missing values back into float/NaN.
  """
  columns = list(RAW_TABLES[table_name]["columns"])
  rows = []
  for record in df.reindex(columns=columns).to_dict("records"):
    row = []
    for col in columns:
      value = record[col]
      if value is not None and not isinstance(value, datetime) and pd.isna(value):
        value = None
      if col == "departure_delay" and value is not None:
        value = int(value)
      if col in NON_NULL_DEFAULTS:
        value = NON_NULL_DEFAULTS[col] if value is None else str(value)
      if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
      row.append(value)
    rows.append(row)
  return rows


def extract_to_clickhouse(table_name, df):
  try:
    create_raw_table(table_name)
    columns = list(RAW_TABLES[table_name]["columns"])
    rows = to_rows(table_name, df)
    client.insert(table_name, rows, column_names=columns)
    print(f"{table_name}: inserted {len(rows)} rows")
  except Exception as e:
    print(f"Error extracting {table_name} data to ClickHouse: {e}")


extract_to_clickhouse("flights", flights_data_df)
extract_to_clickhouse("airports", arrival_airports_data_df)
extract_to_clickhouse("airlines", airlines_data_df)
