# Databricks notebook source
# MAGIC %md
# MAGIC # AWS Kafka, part 1: save one past day for the AWS notebook
# MAGIC Gets the day from Google and saves it in the Volume. `aws/kafka_replay.ipynb` picks it up from
# MAGIC there, so AWS never needs the Google key. These events do not go into the bronze table yet.

# COMMAND ----------

# MAGIC %pip install --quiet google-cloud-bigquery cryptography==46.0.3

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("day", "2020-11-29")

# COMMAND ----------

import os
import sys
from datetime import date

import pyarrow.parquet as pq

sys.path.append(os.path.abspath(".."))
from src.ingest import bigquery_client, fetch_day
from src.kafka_files import SOURCE_DIR, source_path

day = date.fromisoformat(dbutils.widgets.get("day"))
events = fetch_day(bigquery_client(dbutils.secrets.get("marketing", "google_key")), day)

os.makedirs(SOURCE_DIR, exist_ok=True)
pq.write_table(events, source_path(day))
print(f"{day}: {events.num_rows:,} events saved for the AWS notebook")
