-- snapshots/dim_profiles.sql
{% snapshot dim_profiles %}

{{
    config(
      target_schema='silver',
      unique_key='symbol',
      strategy='check',
      check_cols=['company_name', 'industry', 'exchange', 'market_cap_tier']
    )
}}

SELECT
    symbol,
    company_name,
    industry,
    exchange,
    market_cap,
    market_cap_tier
FROM {{ ref('stocks_profiles') }}

{% endsnapshot %}