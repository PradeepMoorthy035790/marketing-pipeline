# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: parsed, cleaned, one row per event
# MAGIC MERGE inserts only unseen events, so running this twice does not create duplicates.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))
from src.transforms import bronze_to_silver

TARGET = "workspace.marketing.silver_events"
silver = bronze_to_silver(spark.table("workspace.marketing.bronze_events"))

# COMMAND ----------

if not spark.catalog.tableExists(TARGET):
    silver.limit(0).write.saveAsTable(TARGET)

silver.createOrReplaceTempView("silver_updates")
display(spark.sql(f"""
    MERGE INTO {TARGET} AS t
    USING silver_updates AS s
    ON t.event_id = s.event_id
    WHEN NOT MATCHED THEN INSERT *
"""))
