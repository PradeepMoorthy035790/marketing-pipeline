# Databricks notebook source
# MAGIC %md
# MAGIC # Setup: run once
# MAGIC Creates the schema and two Volumes: `landing` for data, `private` for a key upload.

# COMMAND ----------

# "workspace" is the usual default catalog in Free Edition.
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.marketing")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.marketing.landing")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.marketing.private")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Store the Google key as a secret
# MAGIC Upload the key file to the `private` Volume, then run the next cell. It saves the key
# MAGIC as a Databricks secret and deletes the file. Never put the key in the Git folder.

# COMMAND ----------

from pathlib import Path

from databricks.sdk import WorkspaceClient

SCOPE = "marketing"
key_files = list(Path("/Volumes/workspace/marketing/private").glob("*.json"))

if len(key_files) != 1:
    print(f"Found {len(key_files)} key files. Upload exactly one, then run this cell again.")
else:
    w = WorkspaceClient()
    if SCOPE not in [s.name for s in w.secrets.list_scopes()]:
        w.secrets.create_scope(SCOPE)
    w.secrets.put_secret(SCOPE, "google_key", string_value=key_files[0].read_text())
    key_files[0].unlink()
    print("Key saved as a secret. The uploaded file was deleted.")
