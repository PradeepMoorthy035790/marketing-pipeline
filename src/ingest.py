"""Pull GA4 events from the BigQuery API and land them in a Databricks Volume.

The same code runs in a Databricks notebook or an AWS notebook.
"""
import io
import json
from datetime import date, timedelta

import pyarrow.parquet as pq

FIRST_DAY, LAST_DAY = date(2020, 11, 1), date(2021, 1, 31)
VOLUME_DIR = "/Volumes/workspace/marketing/landing/ga4"

QUERY = """
SELECT
  event_date, event_timestamp, event_name, user_pseudo_id,
  device.category      AS device_category,
  geo.country          AS country,
  traffic_source.source AS first_source,
  traffic_source.medium AS first_medium,
  traffic_source.name   AS first_campaign,
  ecommerce.transaction_id          AS transaction_id,
  ecommerce.purchase_revenue_in_usd AS purchase_revenue_in_usd,
  TO_JSON_STRING(event_params) AS event_params_json,
  TO_JSON_STRING(items)        AS items_json
FROM `bigquery-public-data.ga4_obfuscated_sample_ecommerce.events_{day}`
"""


def bigquery_client(key_json: str):
    """Sign in to BigQuery with the text of a Google service account key."""
    from google.cloud import bigquery

    return bigquery.Client.from_service_account_info(json.loads(key_json))


def already_landed(dbx, path: str) -> bool:
    from databricks.sdk.errors import NotFound

    try:
        dbx.files.get_metadata(path)
        return True
    except NotFound:
        return False


def fetch_day(bq, day: date):
    """Download one day of events as an Arrow table."""
    if not FIRST_DAY <= day <= LAST_DAY:
        raise ValueError(f"the day must be between {FIRST_DAY} and {LAST_DAY}")
    # Plain REST download, so only bigquery and oauth2.googleapis.com are needed.
    return bq.query(QUERY.format(day=f"{day:%Y%m%d}")).to_arrow(create_bqstorage_client=False)


def ingest_days(bq, dbx, start: date, end: date) -> dict:
    """Land one Parquet file per day. Days already in the Volume are skipped."""
    if not FIRST_DAY <= start <= end <= LAST_DAY:
        raise ValueError(f"dates must be in order and between {FIRST_DAY} and {LAST_DAY}")
    loaded = {}
    day = start
    while day <= end:
        path = f"{VOLUME_DIR}/events_{day:%Y%m%d}.parquet"
        if already_landed(dbx, path):
            print(f"{day}: already loaded, skipped")
        else:
            table = fetch_day(bq, day)
            buf = io.BytesIO()
            pq.write_table(table, buf)
            buf.seek(0)
            dbx.files.upload(path, buf, overwrite=True)
            loaded[day.isoformat()] = table.num_rows
            print(f"{day}: {table.num_rows:,} events loaded")
        day += timedelta(days=1)
    return loaded
