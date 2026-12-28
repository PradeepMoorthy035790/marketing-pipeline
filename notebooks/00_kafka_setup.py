# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka setup: run once
# MAGIC Upload the key file from Confluent Cloud to the `private` Volume, then run this notebook.
# MAGIC It saves the key as Databricks secrets and deletes the file.
# MAGIC If it asks for the server address, paste the cluster's bootstrap server in the box.

# COMMAND ----------

dbutils.widgets.text("bootstrap", "")

# COMMAND ----------

import os
import sys
from pathlib import Path

from databricks.sdk import WorkspaceClient

sys.path.append(os.path.abspath(".."))
from src.kafka_stream import read_key_file

files = list(Path("/Volumes/workspace/marketing/private").glob("*.txt"))

if len(files) != 1:
    print(f"Found {len(files)} key files. Upload exactly one, then run this cell again.")
else:
    secrets = read_key_file(files[0].read_text())
    typed = dbutils.widgets.get("bootstrap").strip().removeprefix("SASL_SSL://")
    secrets["kafka_bootstrap"] = typed or secrets["kafka_bootstrap"]
    missing = [name for name, value in secrets.items() if not value]
    if missing:
        print(f"Could not find: {', '.join(missing)}. Nothing was saved and the file is still there.")
    else:
        w = WorkspaceClient()
        for name, value in secrets.items():
            w.secrets.put_secret("marketing", name, string_value=value)
        files[0].unlink()
        print("Kafka key saved as secrets. The uploaded file was deleted.")
