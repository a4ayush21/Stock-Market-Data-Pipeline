-- Simple view, no aggregation, no incrementality — just typing/flattening.
-- This exists purely so the snapshot has real columns to compare against,
-- not raw VARIANT. Always reflects the LATEST row per symbol in bronze,
-- since the snapshot itself is what tracks history, not this model.
-- making it incremental would be redundant and potentially confusing, since the snapshot is already incremental.
{{
    config(
        materialized='table',
        schema='silver'
    )
}}

WITH source AS (
    SELECT raw_data
    FROM {{ source('bronze', 'SYMBOL_PROFILE_RAW') }}
),

flattened AS (
    SELECT
        raw_data:symbol::string                          AS symbol,
        raw_data:name::string                             AS company_name,
        raw_data:finnhubIndustry::string                  AS industry,
        raw_data:exchange::string                         AS exchange,
        raw_data:marketCapitalization::float              AS market_cap,
        CASE
            WHEN raw_data:marketCapitalization::float > 200000 THEN 'mega_cap'
            WHEN raw_data:marketCapitalization::float > 10000  THEN 'large_cap'
            ELSE 'mid_cap'
        END                                                AS market_cap_tier,
        TO_TIMESTAMP_NTZ(ROUND(raw_data:fetched_at::double * 1000000)::number(38,0), 6) AS fetched_at
    FROM source
)

-- Only the most recent profile fetch per symbol — the snapshot only needs
-- to see "current state as of this run", not every historical fetch.
SELECT *
FROM flattened
QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY fetched_at DESC) = 1