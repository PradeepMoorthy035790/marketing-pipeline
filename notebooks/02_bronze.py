# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: load raw files exactly as they arrived
# MAGIC Auto Loader remembers which files it has read, so each run loads only new files.

# COMMAND ----------

LANDING = "/Volumes/workspace/marketing/landing"

(
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", f"{LANDING}/_schema")
    .load(f"{LANDING}/ga4")
    .selectExpr("*", "_metadata.file_name AS source_file", "current_timestamp() AS ingested_at")
    .writeStream
    .option("checkpointLocation", f"{LANDING}/_checkpoint")
    .trigger(availableNow=True)
    .toTable("workspace.marketing.bronze_events")
    .awaitTermination()
)

# COMMAND ----------

display(spark.sql("""
    SELECT source_file, COUNT(*) AS events
    FROM workspace.marketing.bronze_events
    GROUP BY source_file ORDER BY source_file
"""))
