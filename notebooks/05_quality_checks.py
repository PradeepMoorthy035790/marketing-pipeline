# Databricks notebook source
# MAGIC %md
# MAGIC # Quality checks: stop the pipeline if the data is wrong
# MAGIC Each query counts bad rows. Zero means the check passed.

# COMMAND ----------

S = "workspace.marketing"
CHECKS = {
    "silver has rows": f"SELECT IF(COUNT(*) = 0, 1, 0) FROM {S}.silver_events",
    "every bronze day is in silver": f"""SELECT COUNT(*) FROM (
        SELECT DISTINCT to_date(event_date, 'yyyyMMdd') AS day FROM {S}.bronze_events
        EXCEPT SELECT event_date FROM {S}.silver_events)""",
    "event_id is unique": f"SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM {S}.silver_events",
    "session_key is unique": f"SELECT COUNT(*) - COUNT(DISTINCT session_key) FROM {S}.gold_sessions",
    "no negative revenue": f"SELECT COUNT(*) FROM {S}.gold_sessions WHERE revenue_usd < 0",
    "dates are in range": f"""SELECT COUNT(*) FROM {S}.gold_sessions
        WHERE session_date NOT BETWEEN '2020-11-01' AND '2021-01-31'""",
    "daily totals match sessions": f"""SELECT ABS(
        (SELECT SUM(sessions) FROM {S}.gold_channel_daily) - (SELECT COUNT(*) FROM {S}.gold_sessions))""",
}

if spark.catalog.tableExists(f"{S}.bronze_kafka_events"):
    CHECKS["every Kafka day is in silver"] = f"""SELECT COUNT(*) FROM (
        SELECT DISTINCT to_date(event_date, 'yyyyMMdd') AS day FROM {S}.bronze_kafka_events
        EXCEPT SELECT event_date FROM {S}.silver_events)"""

results = [(name, int(spark.sql(sql).first()[0])) for name, sql in CHECKS.items()]
display(spark.createDataFrame(results, "check string, bad_rows bigint"))

failed = [name for name, bad in results if bad]
if failed:
    raise ValueError(f"Quality checks failed: {failed}")
