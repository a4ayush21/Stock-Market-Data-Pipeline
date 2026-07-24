-- models/gold/mart_hourly_volatility.sql
-- Intraday range (high-low spread) per symbol per hour, as a simple
-- volatility proxy — which symbols are moving the most, hour by hour.

{{
    config(
        materialized='table',
        schema='gold'
    )
}}


SELECT
    symbol,
    trade_hour,
    hour_high,
    hour_low,
    ROUND((hour_high - hour_low) / NULLIF(hour_low, 0) * 100, 2) AS intraday_range_pct
FROM {{ ref('mart_hourly_ohlc') }}
ORDER BY trade_hour DESC, intraday_range_pct DESC