-- The notebook aws/gold_to_athena.ipynb runs these statements and fills in YOUR_BUCKET.
CREATE DATABASE IF NOT EXISTS marketing;

CREATE EXTERNAL TABLE IF NOT EXISTS marketing.gold_sessions (
  session_key string, user_pseudo_id string, session_date date,
  first_touch_channel string, device_category string, country string,
  events bigint, funnel_stage int, orders bigint, revenue_usd double
)
STORED AS PARQUET LOCATION 's3://YOUR_BUCKET/gold/gold_sessions/';

CREATE EXTERNAL TABLE IF NOT EXISTS marketing.gold_channel_daily (
  session_date date, first_touch_channel string, device_category string,
  sessions bigint, viewed_item bigint, added_to_cart bigint,
  began_checkout bigint, purchased bigint, orders bigint, revenue_usd double
)
STORED AS PARQUET LOCATION 's3://YOUR_BUCKET/gold/gold_channel_daily/';

SELECT first_touch_channel, SUM(sessions) AS sessions, SUM(revenue_usd) AS revenue_usd
FROM marketing.gold_channel_daily
GROUP BY first_touch_channel
ORDER BY revenue_usd DESC;
