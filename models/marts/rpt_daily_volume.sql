-- Dashboard tile: daily transaction volume trend (from the reconciled fact).
with f as (select * from {{ ref('fct_reconciled_transactions') }})
select
    cast(txn_ts as date)                                        as txn_date,
    count(*)                                                    as txn_count,
    sum(case when status = 'matched' then 1 else 0 end)         as matched_count,
    sum(case when status <> 'matched' then 1 else 0 end)        as exception_count
from f
group by cast(txn_ts as date)
order by txn_date
