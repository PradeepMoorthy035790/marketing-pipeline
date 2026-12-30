"""Send GA4 events to Kafka and turn the messages back into bronze rows."""
import json
import re
import time

TOPIC = "ga4-events"
EVENT_SCHEMA = (
    "event_date string, event_timestamp bigint, event_name string, user_pseudo_id string, "
    "device_category string, country string, first_source string, first_medium string, "
    "first_campaign string, transaction_id string, purchase_revenue_in_usd double, "
    "event_params_json string, items_json string"
)
EVENT_COLUMNS = [column.split()[0] for column in EVENT_SCHEMA.split(", ")]


def read_key_file(text: str) -> dict:
    """Read the login from a Confluent key file, or from a text file with Redpanda's details."""
    def after(label):
        match = re.search(rf"^\s*{label}\s*:\s*(\S+)", text, flags=re.I | re.M)
        return match.group(1) if match else None

    confluent = after("API key") is not None
    return {
        "kafka_key": after("API key") if confluent else after("Username"),
        "kafka_secret": after("API secret") if confluent else after("Password"),
        "kafka_bootstrap": after("Bootstrap server"),
        "kafka_mechanism": "PLAIN" if confluent else after("Mechanism") or "SCRAM-SHA-256",
    }


def load_login(get_secret) -> dict:
    """Collect the saved login. get_secret takes a secret's name and returns its value."""
    names = ("bootstrap", "key", "secret", "mechanism")
    return {name: get_secret(f"kafka_{name}") for name in names}


def to_message(event: dict) -> tuple:
    """Return (key, value). The visitor id is the key, so one visitor's events stay in order."""
    return (event["user_pseudo_id"] or "").encode(), json.dumps(event).encode()


def replay(producer, events: list, batch_size: int = 5000, pause: float = 1.0) -> int:
    """Send events in time order, in small batches, and fail if any was not delivered."""
    failed = []
    events = sorted(events, key=lambda e: e["event_timestamp"])
    for start in range(0, len(events), batch_size):
        for event in events[start:start + batch_size]:
            key, value = to_message(event)
            while True:
                try:
                    producer.produce(
                        TOPIC, key=key, value=value,
                        on_delivery=lambda error, _: failed.append(error) if error else None,
                    )
                    break
                except BufferError:  # the local queue is full, so let it drain
                    producer.poll(1)
            producer.poll(0)
        waiting = producer.flush(60)
        if failed or waiting:
            raise RuntimeError(f"{len(failed)} events failed, {waiting} not confirmed: {failed[:1]}")
        print(f"{min(start + batch_size, len(events)):,} of {len(events):,} events sent")
        time.sleep(pause)
    return len(events)


def producer_config(bootstrap: str, key: str, secret: str, mechanism: str) -> dict:
    """Connection settings for the Python Kafka client."""
    return {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": mechanism,
        "sasl.username": key,
        "sasl.password": secret,
    }


def spark_kafka_options(bootstrap: str, key: str, secret: str, mechanism: str) -> dict:
    """Connection settings for Spark. Databricks ships Kafka under the name kafkashaded."""
    module = "plain.PlainLoginModule" if mechanism == "PLAIN" else "scram.ScramLoginModule"

    def quote(value):
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'

    return {
        "kafka.bootstrap.servers": bootstrap,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": mechanism,
        "kafka.sasl.jaas.config": (
            f"kafkashaded.org.apache.kafka.common.security.{module} required "
            f"username={quote(key)} password={quote(secret)};"
        ),
    }


def parse_messages(messages):
    """Unpack each Kafka message into event columns, keeping where it came from."""
    from pyspark.sql import functions as F  # not installed on the AWS notebook

    return messages.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.current_timestamp().alias("ingested_at"),
    ).select("event.*", "kafka_topic", "kafka_partition", "kafka_offset", "ingested_at")
