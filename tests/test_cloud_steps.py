"""Test the ingest and AWS steps with stand-ins for BigQuery, Databricks and AWS."""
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
