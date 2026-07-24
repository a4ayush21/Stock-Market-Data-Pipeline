{% test extreme_pct_swing(model, column_name, compare_to, max_pct=0.5) %}
 
-- Generic, reusable version of the price-swing check.
-- Fails if abs(column_name - compare_to) / compare_to exceeds max_pct.
-- Works on any two numeric columns in any model
select
    *,
    abs({{ column_name }} - {{ compare_to }}) / nullif({{ compare_to }}, 0) as pct_change
from {{ model }}
where abs({{ column_name }} - {{ compare_to }}) / nullif({{ compare_to }}, 0) > {{ max_pct }}
 
{% endtest %}