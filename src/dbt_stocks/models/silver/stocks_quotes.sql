{{
    config(
        materialized='incremental',
        unique_key='quote_sk',
        incremental_strategy='append',
        on_schema_change='append_new_columns',
        schema='silver'
    )
}}

WITH source AS (
    SELECT raw_data
    FROM {{ source('bronze', 'STOCK_QUOTES_RAW') }}

    {% if is_incremental() %}
    WHERE TO_TIMESTAMP_NTZ(ROUND(raw_data:fetched_at::double * 1000000)::number(38,0), 6) > (
        SELECT MAX(fetched_at) FROM {{ this }}
    )
    {% endif %}
),

renamed AS (
    SELECT
        raw_data:symbol::string                        AS symbol,
        raw_data:c::float                               AS current_price,
        raw_data:h::float                                AS day_high,
        raw_data:l::float                                AS day_low,
        raw_data:o::float                                AS day_open,
        raw_data:pc::float                               AS previous_close,
        TO_TIMESTAMP_NTZ(raw_data:t::number)             AS quote_timestamp,
        TO_TIMESTAMP_NTZ(ROUND(raw_data:fetched_at::double * 1000000)::number(38,0), 6) AS fetched_at
    FROM source
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['symbol', 'fetched_at']) }} AS quote_sk,
    symbol,
    current_price,
    day_high,
    day_low,
    day_open,
    previous_close,
    quote_timestamp,
    fetched_at
FROM renamed