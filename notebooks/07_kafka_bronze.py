# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka bronze: read new messages into a Delta table
# MAGIC The checkpoint remembers the last message read, so each run picks up only new ones.
# MAGIC Free Edition reads what is waiting and then stops, instead of running nonstop.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))
from src.kafka_stream import TOPIC, load_login, parse_messages, spark_kafka_options

TARGET = "workspace.marketing.bronze_kafka_events"
CHECKPOINT = "/Volumes/workspace/marketing/landing/_checkpoint_kafka"

login = load_login(lambda name: dbutils.secrets.get("marketing", name))
options = spark_kafka_options(**login)

# COMMAND ----------

messages = (
    spark.readStream.format("kafka")
    .options(**options)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)
(
    parse_messages(messages)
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
