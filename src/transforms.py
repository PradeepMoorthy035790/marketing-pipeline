"""Bronze -> silver logic for GA4 events. Plain functions, so they can be unit tested."""
from pyspark.sql import DataFrame, functions as F

# GA4 stores parameters as a list of key/value pairs. Each value sits in one typed slot.
PARAMS_SCHEMA = (
    "array<struct<key:string,value:struct<"
    "string_value:string,int_value:string,float_value:string,double_value:string>>>"
)
ITEMS_SCHEMA = (
    "array<struct<item_id:string,item_name:string,item_category:string,"
    "price_in_usd:double,quantity:bigint,item_revenue_in_usd:double>>"
)
PLACEHOLDERS = ["", "(not set)", "<Other>", "(data deleted)"]


def _param(key: str):
    """Return one event parameter as a string, or NULL if the event lacks it."""
    return F.expr(
        f"try_element_at(filter(params, p -> p.key = '{key}'), 1).value"
    )


def _clean(col: str):
    """Turn GA4 placeholder values into real NULLs."""
    return F.when(F.trim(F.col(col)).isin(PLACEHOLDERS), None).otherwise(F.trim(F.col(col)))


def channel_group():
    """Group the first-touch medium into a small set of readable channels."""
    m = F.lower(F.col("first_medium"))
    return (
        F.when(m == "organic", "Organic Search")
        .when(m.isin("cpc", "ppc", "paid"), "Paid Search")
        .when(m == "referral", "Referral")
        .when(m == "email", "Email")
        .when(m == "(none)", "Direct")
        .otherwise("Other / Unknown")
    )


def bronze_to_silver(bronze: DataFrame) -> DataFrame:
    """Parse nested JSON, build keys, clean values and remove duplicate events."""
    parsed = bronze.withColumn("params", F.from_json("event_params_json", PARAMS_SCHEMA))
    return (
        parsed
        # GA4 has no event id, so derive a stable one from the event's content.
        .withColumn(
            "event_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    *[
                        F.coalesce(F.col(c).cast("string"), F.lit("~"))
                        for c in (
                            "user_pseudo_id", "event_timestamp", "event_name",
                            "event_params_json", "items_json",
                        )
                    ],
                ),
                256,
            ),
        )
        .withColumn("ga_session_id", _param("ga_session_id")["int_value"])
        .withColumn("page_location", _param("page_location")["string_value"])
        .withColumn("items", F.from_json("items_json", ITEMS_SCHEMA))
        .withColumn("event_date", F.to_date("event_date", "yyyyMMdd"))
        .withColumn("event_ts", F.timestamp_micros("event_timestamp"))
        .withColumn("transaction_id", _clean("transaction_id"))
        .withColumn("channel", channel_group())
        # A session needs both ids; events without them cannot be placed in a session.
        .where("user_pseudo_id IS NOT NULL AND ga_session_id IS NOT NULL")
        .withColumn("session_key", F.concat_ws("-", "user_pseudo_id", "ga_session_id"))
        .dropDuplicates(["event_id"])
        .select(
            "event_id", "session_key", "user_pseudo_id", "event_date", "event_ts",
            "event_name", "channel", "first_source", "first_medium", "first_campaign",
            "device_category", "country", "page_location", "transaction_id",
            "purchase_revenue_in_usd", "items",
        )
    )
