"""Copy gold tables from Databricks to S3 and query them with Athena."""
import io
import re
import time

import pyarrow.parquet as pq

TABLES = ["gold_sessions", "gold_channel_daily"]


def copy_gold_to_s3(cursor, s3, bucket: str) -> dict:
    counts = {}
    for name in TABLES:
        cursor.execute(f"SELECT * FROM workspace.marketing.{name}")
        table = cursor.fetchall_arrow()
        buf = io.BytesIO()
        pq.write_table(table, buf)
        # A fixed key means a rerun replaces the file instead of duplicating rows.
        s3.put_object(Bucket=bucket, Key=f"gold/{name}/data.parquet", Body=buf.getvalue())
        counts[name] = table.num_rows
    return counts


def statements(sql_text: str, bucket: str) -> list:
    """Split a .sql file into single statements, because Athena runs one at a time."""
    text = re.sub(r"^\s*--.*$", "", sql_text, flags=re.M).replace("YOUR_BUCKET", bucket)
    return [s.strip() for s in text.split(";") if s.strip()]


def run_query(athena, sql: str, bucket: str, wait_seconds: float = 1) -> list:
    """Run one statement, wait for it to finish, and return its rows."""
    query_id = athena.start_query_execution(
        QueryString=sql,
        ResultConfiguration={"OutputLocation": f"s3://{bucket}/athena-results/"},
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(wait_seconds)
    if status["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena query {status['State']}: {status.get('StateChangeReason')}\n{sql}")
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    return [[c.get("VarCharValue") for c in row["Data"]] for row in rows]
