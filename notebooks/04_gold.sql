-- Databricks notebook source
USE CATALOG workspace;

-- COMMAND ----------

USE SCHEMA marketing;

-- COMMAND ----------

-- One row per visit. funnel_stage is the furthest step the visitor reached.
CREATE OR REPLACE TABLE gold_sessions AS
WITH purchases AS (
  -- The same order can be logged twice, so keep one row per transaction id.
  SELECT session_key, purchase_revenue_in_usd
  FROM silver_events
  WHERE event_name = 'purchase'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY COALESCE(transaction_id, event_id) ORDER BY event_ts, event_id
  ) = 1
),
revenue AS (
  SELECT session_key,
         COUNT(*) AS orders,
         COALESCE(SUM(purchase_revenue_in_usd), 0) AS revenue_usd
  FROM purchases
  GROUP BY session_key
),
sessions AS (
  SELECT session_key,
         MIN(user_pseudo_id)              AS user_pseudo_id,
         MIN(event_date)                  AS session_date,
         MIN_BY(channel, event_ts)         AS first_touch_channel,
         MIN_BY(device_category, event_ts) AS device_category,
         MIN_BY(country, event_ts)         AS country,
         COUNT(*)                         AS events,
         MAX(CASE event_name
               WHEN 'purchase'       THEN 4
               WHEN 'begin_checkout' THEN 3
               WHEN 'add_to_cart'    THEN 2
               WHEN 'view_item'      THEN 1
               ELSE 0 END)                AS funnel_stage
  FROM silver_events
  GROUP BY session_key
)
SELECT s.*,
       COALESCE(r.orders, 0)      AS orders,
       COALESCE(r.revenue_usd, 0) AS revenue_usd
FROM sessions s
LEFT JOIN revenue r USING (session_key);

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_channel_daily AS
SELECT session_date, first_touch_channel, device_category,
       COUNT(*)                                       AS sessions,
       SUM(CASE WHEN funnel_stage >= 1 THEN 1 ELSE 0 END) AS viewed_item,
       SUM(CASE WHEN funnel_stage >= 2 THEN 1 ELSE 0 END) AS added_to_cart,
       SUM(CASE WHEN funnel_stage >= 3 THEN 1 ELSE 0 END) AS began_checkout,
       SUM(CASE WHEN funnel_stage >= 4 THEN 1 ELSE 0 END) AS purchased,
       SUM(orders)                                    AS orders,
       SUM(revenue_usd)                               AS revenue_usd
FROM gold_sessions
GROUP BY session_date, first_touch_channel, device_category;

-- COMMAND ----------

-- The first answer to the business question.
SELECT first_touch_channel,
       SUM(sessions)                                       AS sessions,
       ROUND(100.0 * SUM(purchased) / SUM(sessions), 2)    AS conversion_pct,
       ROUND(SUM(revenue_usd), 0)                          AS revenue_usd,
       ROUND(SUM(revenue_usd) / SUM(sessions), 2)          AS revenue_per_session
FROM gold_channel_daily
GROUP BY first_touch_channel
ORDER BY revenue_usd DESC;
