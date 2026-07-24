-- models/gold/mart_latest_quotes.sql
-- Current price + company metadata per symbol, right now.
{{
    config(
        materialized='table',
        schema='gold'
    )
}}
SELECT
    f.symbol,
    d.company_name,
    d.industry,
    d.exchange,
    d.market_cap_tier,
    f.current_price,
    f.day_high,
    f.day_low,
    f.previous_close,
    ROUND((f.current_price - f.previous_close) / f.previous_close * 100, 2) AS pct_change_today,
    f.fetched_at AS as_of
FROM {{ ref('stocks_quotes') }} f
LEFT JOIN {{ ref('dim_profiles') }} d
    ON f.symbol = d.symbol
    AND d.dbt_valid_to IS NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY f.symbol ORDER BY f.fetched_at DESC) = 1