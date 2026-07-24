-- models/gold/mart_top_movers.sql
-- Ranks symbols by hourly price movement, using the OHLC rollup.
{{
    config(
        materialized='table',
        schema='gold'
    )
}}


SELECT
    symbol,
    trade_hour,
    hour_open,
    hour_close,
    ROUND((hour_close - hour_open) / NULLIF(hour_open, 0) * 100, 2) AS pct_change_hour,
    RANK() OVER (
        PARTITION BY trade_hour
        ORDER BY (hour_close - hour_open) / NULLIF(hour_open, 0) DESC
    ) AS gain_rank,
    NTILE(4) OVER (
        PARTITION BY trade_hour
        ORDER BY (hour_close - hour_open) / NULLIF(hour_open, 0) DESC
    ) AS movement_quartile
FROM {{ ref('mart_hourly_ohlc') }}
WHERE hour_open IS NOT NULL AND hour_close IS NOT NULL