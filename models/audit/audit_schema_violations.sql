-- Data-quality quarantine: rows that fail schema rules and are therefore
-- excluded from the reconciled fact. Kept (not dropped) so violations are
-- auditable and alertable rather than silently lost.
--
-- Rule set (extend as needed):
--   NEGATIVE_AMOUNT   internal amount < 0
--   NULL_TXN_ID       missing primary key
--   NULL_AMOUNT       missing amount

with raw_txn as (
    select
        cast(txn_id as {{ dbt.type_string() }}) as txn_id,
        try_cast(amount as {{ dbt.type_float() }}) as internal_amount,
        cast(timestamp as {{ dbt.type_string() }}) as txn_ts_raw,
        _loaded_at
    from {{ source('raw', 'raw_transactions') }}
)

select txn_id, internal_amount, txn_ts_raw, 'NEGATIVE_AMOUNT' as violation, _loaded_at
from raw_txn where internal_amount < 0

union all
select txn_id, internal_amount, txn_ts_raw, 'NULL_TXN_ID' as violation, _loaded_at
from raw_txn where txn_id is null

union all
select txn_id, internal_amount, txn_ts_raw, 'NULL_AMOUNT' as violation, _loaded_at
from raw_txn where internal_amount is null
