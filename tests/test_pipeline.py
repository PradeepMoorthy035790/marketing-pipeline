"""Run the real silver function and the real gold SQL on a small made-up dataset."""
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.kafka_stream import EVENT_COLUMNS, parse_messages, to_message  # noqa: E402
from src.transforms import bronze_to_silver  # noqa: E402

SCHEMA = (
    "event_date string, event_timestamp bigint, event_name string, user_pseudo_id string, "
    "device_category string, country string, first_source string, first_medium string, "
    "first_campaign string, transaction_id string, purchase_revenue_in_usd double, "
    "event_params_json string, items_json string"
)
T0 = 1606471200000000  # 27 Nov 2020, Black Friday


def event(user, sec, name, medium="organic", session=1, txn=None, revenue=None):
    params = [] if session is None else [
        {"key": "ga_session_id", "value": {"string_value": None, "int_value": session,
                                           "float_value": None, "double_value": None}}]
    items = [{"item_id": "1", "item_name": "Shirt", "item_category": "Apparel",
              "price_in_usd": 22.0, "quantity": 1, "item_revenue_in_usd": revenue}]
    return ("20201127", T0 + sec * 1_000_000, name, user, "mobile", "US", "google", medium,
            "(organic)", txn, revenue, json.dumps(params), json.dumps(items))


def run_checks(spark):
    """Run the real queries from the quality notebook and return the bad row counts."""
    scope = {"spark": SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: True))}
    exec((ROOT / "notebooks/05_quality_checks.py").read_text().split("results =")[0], scope)
    return {name: int(spark.sql(sql.replace("workspace.marketing.", "")).first()[0])
            for name, sql in scope["CHECKS"].items()}


@pytest.fixture(scope="module")
def tables():
    spark = (SparkSession.builder.master("local[1]")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    rows = [
        event("A", 0, "session_start"), event("A", 1, "view_item"),
        event("A", 1, "view_item"),                                  # exact duplicate
        event("A", 2, "add_to_cart"), event("A", 3, "begin_checkout"),
        event("A", 4, "purchase", txn="T1", revenue=22.0),
        event("A", 5, "purchase", txn="T1", revenue=22.0),           # same order logged twice
        event("B", 0, "view_item", medium="cpc"),
        event("C", 0, "purchase", medium="(none)", txn="(not set)", revenue=10.0),
        event("D", 0, "purchase", medium="(none)", txn="(not set)", revenue=15.0),
        event("E", 0, "page_view", session=None),                    # no session id
    ]
    bronze = spark.createDataFrame(rows, SCHEMA)
    bronze.createOrReplaceTempView("bronze_events")
    # The same day again through Kafka, as the raw messages Databricks would read.
    messages = [to_message(dict(zip(EVENT_COLUMNS, row))) for row in rows]
    kafka = parse_messages(spark.createDataFrame(
        [(k, v, "ga4-events", 0, i) for i, (k, v) in enumerate(messages)],
        "key binary, value binary, topic string, partition int, offset bigint"))
    kafka.createOrReplaceTempView("bronze_kafka_events")
    silver = bronze_to_silver(bronze.unionByName(kafka.select(*EVENT_COLUMNS)))
    silver.createOrReplaceTempView("silver_events")
    result = {"silver": silver.collect()}
    text = (ROOT / "notebooks/04_gold.sql").read_text()
    for cell in text.split("-- COMMAND ----------"):
        stmt = re.sub(r"^--.*$", "", cell, flags=re.M).strip().rstrip(";")
        if stmt.startswith("USE"):
            continue
        out = spark.sql(stmt.replace("CREATE OR REPLACE TABLE", "CREATE OR REPLACE TEMP VIEW"))
        if stmt.startswith("SELECT"):
            result["summary"] = {r.first_touch_channel: r for r in out.collect()}
    result["sessions"] = {r.user_pseudo_id: r for r in spark.table("gold_sessions").collect()}
    result["types"] = dict(spark.table("gold_sessions").dtypes)
    result["daily_types"] = dict(spark.table("gold_channel_daily").dtypes)
    result["checks"] = run_checks(spark)
    # The same checks again, after a second day reaches bronze but not silver.
    late = spark.createDataFrame([("20201128", *event("F", 0, "view_item")[1:])], SCHEMA)
    bronze.union(late).createOrReplaceTempView("bronze_events")
    result["checks_missing_day"] = run_checks(spark)
    yield result
    spark.stop()


def test_duplicates_and_sessionless_events_are_removed(tables):
    # Every event arrived twice, once from a file and once through Kafka.
    assert len(tables["silver"]) == 9
    assert "E" not in tables["sessions"]


def test_nested_json_is_parsed(tables):
    row = tables["silver"][0]
    assert row.session_key.endswith("-1")
    assert row["items"][0].item_name == "Shirt"


def test_repeated_order_counts_once(tables):
    a = tables["sessions"]["A"]
    assert (a.orders, a.revenue_usd, a.funnel_stage) == (1, 22.0, 4)


def test_orders_without_an_id_are_not_merged(tables):
    assert tables["summary"]["Direct"].revenue_usd == 25.0


def test_channels_and_conversion(tables):
    assert float(tables["summary"]["Paid Search"].conversion_pct) == 0
    assert float(tables["summary"]["Organic Search"].conversion_pct) == 100


def test_types_match_athena(tables):
    ddl = (ROOT / "aws/athena_tables.sql").read_text()
    for table, key in (("gold_sessions", "types"), ("gold_channel_daily", "daily_types")):
        body = re.search(rf"marketing\.{table} \((.*?)\n\)", ddl, re.S).group(1)
        assert dict(c.split() for c in body.split(",")) == tables[key]


def test_quality_checks_pass_on_good_data(tables):
    assert set(tables["checks"].values()) == {0}


def test_quality_checks_catch_a_missing_day(tables):
    failed = {name for name, bad in tables["checks_missing_day"].items() if bad}
    assert failed == {"every bronze day is in silver"}
