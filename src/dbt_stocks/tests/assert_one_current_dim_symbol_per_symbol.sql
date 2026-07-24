-- tests/assert_one_current_dim_symbol_per_symbol.sql
-- An SCD2 dimension should never have more than one "currently valid"
-- row (dbt_valid_to IS NULL) per natural key. More than one means the
-- snapshot's change-detection or unique_key logic is broken.

SELECT symbol, COUNT(*) AS current_row_count
FROM {{ ref('dim_profiles') }}
WHERE dbt_valid_to IS NULL
GROUP BY symbol
HAVING COUNT(*) > 1