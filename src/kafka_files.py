"""Read events back from Kafka on AWS and hand them to Databricks as Parquet files."""
import io
import json

import pyarrow as pa
import pyarrow.parquet as pq

from src.kafka_stream import EVENT_SCHEMA

SOURCE_DIR = "/Volumes/workspace/marketing/landing/kafka_source"
OUTPUT_DIR = "/Volumes/workspace/marketing/landing/kafka_output"
FILE_SCHEMA = EVENT_SCHEMA + ", kafka_topic string, kafka_partition int, kafka_offset bigint"
ARROW_TYPES = {"string": pa.string(), "bigint": pa.int64(), "int": pa.int32(), "double": pa.float64()}


def arrow_schema():
    """The same columns for Parquet. Fixed types keep an all-empty column readable."""
    columns = (column.split() for column in FILE_SCHEMA.split(", "))
    return pa.schema([(name, ARROW_TYPES[kind]) for name, kind in columns])


def source_path(day) -> str:
    return f"{SOURCE_DIR}/events_{day:%Y%m%d}.parquet"


def download_events(dbx, day) -> list:
    """Get the day of events that 06_aws_kafka_export saved."""
    contents = dbx.files.download(source_path(day)).contents.read()
    return pq.read_table(io.BytesIO(contents)).to_pylist()


def messages_to_parquet(messages) -> io.BytesIO:
    rows = [
        {**json.loads(m.value()), "kafka_topic": m.topic(),
         "kafka_partition": m.partition(), "kafka_offset": m.offset()}
        for m in messages
    ]
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows, schema=arrow_schema()), buffer)
    buffer.seek(0)
    return buffer


def kafka_to_volume(consumer, dbx, batch_size: int = 10000, wait: float = 15) -> int:
    """Upload waiting messages in batches. Stops when no new message arrives for `wait` seconds.

    The place in the topic is saved only after a batch is uploaded, so a failure can repeat
    a batch but never lose one. The silver step removes repeats.
    """
    dbx.files.create_directory(OUTPUT_DIR)
    total = 0
    while messages := consumer.consume(batch_size, timeout=wait):
        for message in messages:
            if message.error():
                raise RuntimeError(f"Kafka read failed: {message.error()}")
        first = messages[0]
        # The send time keeps names unique when Kafka is started again from empty.
        name = f"{first.timestamp()[1]}_p{first.partition()}_o{first.offset()}.parquet"
        dbx.files.upload(f"{OUTPUT_DIR}/{name}", messages_to_parquet(messages), overwrite=True)
        consumer.commit(asynchronous=False)
        total += len(messages)
        print(f"{total:,} events uploaded to Databricks")
    return total
