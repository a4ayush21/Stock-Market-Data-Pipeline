-- tests/assert_no_duplicate_quotes_per_second.sql
-- Fails if the same symbol is fetched more than once within the same
-- second. Given a 10s polling interval, this should never happen under
-- normal operation — a violation signals a real bug (e.g. a duplicate
-- entry in the SYMBOLS list causing the same symbol to be fetched twice
-- in one cycle), not a false positive from normal polling cadence.
-- This is NOT redundant with unique(quote_sk): two calls to time.time()
-- milliseconds apart produce different fetched_at values, so quote_sk
-- would differ even though the fetches are effectively duplicates.

select
    symbol,
    date_trunc('second', fetched_at) as fetch_second,
    count(*) as quote_count
from {{ ref('stocks_quotes') }}
group by symbol, date_trunc('second', fetched_at)
having count(*) > 1