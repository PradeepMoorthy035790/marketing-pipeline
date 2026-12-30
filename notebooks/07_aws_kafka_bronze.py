# Databricks notebook source
# MAGIC %md
# MAGIC # AWS Kafka, part 3: load the events that came through Kafka
# MAGIC `aws/kafka_replay.ipynb` read them from Kafka and uploaded them as files. Auto Loader
# MAGIC remembers which files it has read, so each run loads only new ones.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))
from src.kafka_files import FILE_SCHEMA, OUTPUT_DIR

TARGET = "workspace.marketing.bronze_kafka_events"
CHECKPOINT = "/Volumes/workspace/marketing/landing/_checkpoint_kafka_files"

# COMMAND ----------

(
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .schema(FILE_SCHEMA)
    .load(OUTPUT_DIR)
    .selectExpr("*", "current_timestamp() AS ingested_at")
    .writeStream
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TARGET)
    .awaitTermination()
)

# COMMAND ----------

display(spark.sql(f"""
    SELECT event_date, kafka_partition, COUNT(*) AS events
    FROM {TARGET}
    GROUP BY event_date, kafka_partition ORDER BY event_date, kafka_partition
"""))
