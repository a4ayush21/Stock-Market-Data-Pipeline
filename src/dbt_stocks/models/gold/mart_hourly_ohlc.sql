-- models/gold/mart_hourly_ohlc.sql
-- Hourly open/high/low/close per symbol, built from intraday quote snapshots.
{{
    config(
        materialized='table',
        schema='gold'
    )
}}

SELECT
    symbol,
    DATE_TRUNC('hour', fetched_at) AS trade_hour,
    MAX(day_high) AS hour_high,
    MIN(day_low) AS hour_low,
    MIN_BY(current_price, fetched_at) AS hour_open,
    MAX_BY(current_price, fetched_at) AS hour_close,
    COUNT(*) AS quotes_captured
FROM {{ ref('stocks_quotes') }}
GROUP BY symbol, DATE_TRUNC('hour', fetched_at)