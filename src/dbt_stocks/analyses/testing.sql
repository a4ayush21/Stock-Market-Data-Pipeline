select *
from {{ref('stocks_quotes')}}
where fetched_at > current_timestamp()