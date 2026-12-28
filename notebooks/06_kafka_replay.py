# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka replay: send one past day to Kafka as a stream of events
# MAGIC Each event becomes one message. They are sent in time order, 5,000 at a time.

# COMMAND ----------

# MAGIC %pip install --quiet confluent-kafka google-cloud-bigquery cryptography==46.0.3

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("day", "2020-11-29")

# COMMAND ----------

import os
import sys
from datetime import date

import certifi
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

sys.path.append(os.path.abspath(".."))
from src.ingest import bigquery_client, fetch_day
from src.kafka_stream import TOPIC, replay

config = {
    "bootstrap.servers": dbutils.secrets.get("marketing", "kafka_bootstrap"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": dbutils.secrets.get("marketing", "kafka_key"),
    "sasl.password": dbutils.secrets.get("marketing", "kafka_secret"),
    "ssl.ca.location": certifi.where(),
}

# COMMAND ----------

# Three partitions let Kafka spread the work. Replication 3 is what Confluent Cloud requires.
admin = AdminClient(config)
try:
    new_topic = NewTopic(TOPIC, num_partitions=3, replication_factor=3)
    admin.create_topics([new_topic])[TOPIC].result()
    print(f"Topic {TOPIC} created")
except KafkaException as error:
    if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
        raise
    print(f"Topic {TOPIC} already exists")

# COMMAND ----------

bq = bigquery_client(dbutils.secrets.get("marketing", "google_key"))
events = fetch_day(bq, date.fromisoformat(dbutils.widgets.get("day"))).to_pylist()

producer = Producer({**config, "enable.idempotence": True, "compression.type": "gzip"})
sent = replay(producer, events)
print(f"Done: {sent:,} events are in Kafka")
