# Databricks notebook source
# MAGIC %md
# MAGIC # Ingest: BigQuery API to a Databricks Volume
# MAGIC Lands one Parquet file per day. Days that are already there are skipped.

# COMMAND ----------

# MAGIC %md
# MAGIC `cryptography` stays at the version Databricks already has. A newer one breaks its `msal` package.

# COMMAND ----------

# MAGIC %pip install --quiet google-cloud-bigquery cryptography==46.0.3

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("start", "2020-11-27")
dbutils.widgets.text("end", "2020-11-27")

# COMMAND ----------

import os
import sys
from datetime import date

from databricks.sdk import WorkspaceClient

sys.path.append(os.path.abspath(".."))
from src.ingest import bigquery_client, ingest_days

ingest_days(
    bigquery_client(dbutils.secrets.get("marketing", "google_key")),
    WorkspaceClient(),
    date.fromisoformat(dbutils.widgets.get("start")),
    date.fromisoformat(dbutils.widgets.get("end")),
)
