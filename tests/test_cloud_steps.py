"""Test the ingest and AWS steps with stand-ins for BigQuery, Databricks and AWS."""
import json
import sys
from datetime import date
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from databricks.sdk.errors import NotFound
from moto import mock_aws

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.athena import copy_gold_to_s3, run_query, statements  # noqa: E402
from src.ingest import ingest_days  # noqa: E402
from src.kafka_files import FILE_SCHEMA, kafka_to_volume  # noqa: E402
from src.kafka_stream import (  # noqa: E402
    load_login, producer_config, read_key_file, replay, spark_kafka_options)


class FakeBigQuery:
    def __init__(self):
        self.queries = []

    def query(self, sql):
        self.queries.append(sql)
        return self

    def to_arrow(self, create_bqstorage_client):
        return pa.table({"event_name": ["purchase", "view_item"]})


class FakeDatabricks:
    def __init__(self):
        self.files, self.saved = self, {}

    def get_metadata(self, path):
        if path not in self.saved:
            raise NotFound("missing")

    def create_directory(self, path):
        pass

    def upload(self, path, contents, overwrite):
        self.saved[path] = contents.read()


class FakeCursor:
    def execute(self, sql):
        pass

    def fetchall_arrow(self):
        return pa.table({"sessions": [1, 2, 3]})


def test_rerun_and_second_day_load_only_new_days():
    bq, dbx = FakeBigQuery(), FakeDatabricks()
    first, second = date(2020, 11, 27), date(2020, 11, 28)
    assert ingest_days(bq, dbx, first, first) == {"2020-11-27": 2}
    assert ingest_days(bq, dbx, first, second) == {"2020-11-28": 2}
    assert ingest_days(bq, dbx, first, second) == {}
    assert len(bq.queries) == 2
    assert "events_20201127`" in bq.queries[0]
    assert pq.read_table(pa.BufferReader(list(dbx.saved.values())[0])).num_rows == 2


def test_dates_outside_the_dataset_are_rejected():
    with pytest.raises(ValueError):
        ingest_days(None, None, date(2022, 1, 1), date(2022, 1, 2))


def test_gold_reaches_s3_and_athena(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="demo")
        for _ in range(2):  # a rerun replaces the files
            assert copy_gold_to_s3(FakeCursor(), s3, "demo") == {
                "gold_sessions": 3, "gold_channel_daily": 3}
        assert s3.list_objects_v2(Bucket="demo")["KeyCount"] == 2

        sql = statements((ROOT / "aws/athena_tables.sql").read_text(), "demo")
        assert [s.split()[0] for s in sql] == ["CREATE", "CREATE", "CREATE", "SELECT"]
        assert "YOUR_BUCKET" not in " ".join(sql)
        athena = boto3.client("athena", region_name="us-east-1")
        for statement in sql:
            run_query(athena, statement, "demo", 0)


class FakeProducer:
    def __init__(self, error=None):
        self.sent, self.error, self.full_once = [], error, True

    def produce(self, topic, key, value, on_delivery):
        if self.full_once:
            self.full_once = False
            raise BufferError
        self.sent.append((key, value))
        on_delivery(self.error, None)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        return 0


EVENTS = [{"user_pseudo_id": "B", "event_timestamp": 2}, {"user_pseudo_id": "A", "event_timestamp": 1}]


def test_replay_sends_every_event_in_time_order():
    producer = FakeProducer()
    assert replay(producer, EVENTS, batch_size=1, pause=0) == 2
    assert [key for key, _ in producer.sent] == [b"A", b"B"]


def test_replay_fails_if_an_event_is_not_delivered():
    with pytest.raises(RuntimeError):
        replay(FakeProducer(error="refused"), EVENTS, pause=0)


@pytest.mark.parametrize("gap", [" ", "\n"])
def test_confluent_key_file_is_read(gap):
    text = f"=== Confluent Cloud API key ===\n\nAPI key:{gap}K1\n\nAPI secret:{gap}s/+=\n\n" \
           f"Bootstrap server:{gap}pkc-1.aws.confluent.cloud:9092\n"
    assert read_key_file(text) == {
        "kafka_key": "K1", "kafka_secret": "s/+=",
        "kafka_bootstrap": "pkc-1.aws.confluent.cloud:9092", "kafka_mechanism": "PLAIN"}
    assert read_key_file("nothing here")["kafka_key"] is None


def test_redpanda_login_reaches_both_clients():
    saved = read_key_file("Username: pipeline\nPassword: a\"b\\c\nBootstrap server: x.redpanda.com:9092\n")
    assert saved["kafka_mechanism"] == "SCRAM-SHA-256"
    login = load_login(saved.get)
    assert producer_config(**login)["sasl.password"] == 'a"b\\c'
    options = spark_kafka_options(**login)
    assert options["kafka.sasl.mechanism"] == "SCRAM-SHA-256"
    assert "scram.ScramLoginModule" in options["kafka.sasl.jaas.config"]
    assert 'password="a\\"b\\\\c";' in options["kafka.sasl.jaas.config"]


def test_confluent_login_uses_plain():
    options = spark_kafka_options("b:9092", "k", "s", "PLAIN")
    assert "plain.PlainLoginModule" in options["kafka.sasl.jaas.config"]


class FakeMessage:
    def __init__(self, offset):
        self.number = offset

    def error(self): return None
    def topic(self): return "ga4-events"
    def partition(self): return 0
    def offset(self): return self.number
    def timestamp(self): return 1, 1000 + self.number
    def value(self): return json.dumps({**EVENTS[0], "event_name": "purchase"}).encode()


class FakeConsumer:
    def __init__(self, count):
        self.waiting, self.commits = [FakeMessage(i) for i in range(count)], 0

    def consume(self, size, timeout):
        batch, self.waiting = self.waiting[:size], self.waiting[size:]
        return batch

    def commit(self, asynchronous):
        self.commits += 1


def test_kafka_messages_reach_the_volume_with_fixed_columns():
    consumer, dbx = FakeConsumer(5), FakeDatabricks()
    assert kafka_to_volume(consumer, dbx, batch_size=2) == 5
    assert consumer.commits == len(dbx.saved) == 3
    tables = [pq.read_table(pa.BufferReader(data)) for data in dbx.saved.values()]
    rows = pa.concat_tables(tables)
    assert rows.column_names == [column.split()[0] for column in FILE_SCHEMA.split(", ")]
    assert rows["kafka_offset"].to_pylist() == [0, 1, 2, 3, 4]
    assert str(rows.schema.field("purchase_revenue_in_usd").type) == "double"


def test_place_is_not_saved_when_an_upload_fails():
    class Broken(FakeDatabricks):
        def upload(self, path, contents, overwrite):
            raise OSError("no connection")

    consumer = FakeConsumer(2)
    with pytest.raises(OSError):
        kafka_to_volume(consumer, Broken())
    assert consumer.commits == 0
