-- Dashboard tile: headline reconciliation health.
-- Uses sum(case ...) rather than count_if / FILTER so it runs identically on
-- Snowflake and DuckDB.
with f as (select * from {{ ref('fct_reconciled_transactions') }})
select
    count(*)                                                                 as total_txns,
    sum(case when status = 'matched' then 1 else 0 end)                      as matched,
    sum(case when status = 'mismatch' then 1 else 0 end)                     as mismatch,
    sum(case when status = 'missing_in_settlement' then 1 else 0 end)        as missing_in_settlement,
    sum(case when is_t1_breach then 1 else 0 end)                            as t1_breaches,
    sum(case when has_upi_error then 1 else 0 end)                           as upi_errors,
    round(100.0 * sum(case when status = 'matched' then 1 else 0 end)
                  / nullif(count(*), 0), 1)                                  as pct_matched
from f
