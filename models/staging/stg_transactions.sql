-- Internal ledger, cleaned. STAGING RULE: typing + dedup only, zero business
-- logic (keeps this reusable). Reconciliation/quarantine decisions live
-- downstream in intermediate/audit.
--
-- Dedup: retries land the same txn_id more than once; we keep the latest by
-- event time so re-ingesting a file is idempotent from the very first model.

with source as (
    select * from {{ source('raw', 'raw_transactions') }}
),

typed as (
    select
        cast(txn_id as {{ dbt.type_string() }})           as txn_id,
        cast(amount as {{ dbt.type_float() }})             as internal_amount,
        cast(timestamp as {{ dbt.type_timestamp() }})      as txn_ts,
        cast(status as {{ dbt.type_string() }})            as ledger_status,
        cast(merchant_id as {{ dbt.type_string() }})       as merchant_id,
        _loaded_at,
        _source
    from source
),

deduped as (
    select *,
        row_number() over (
            partition by txn_id order by txn_ts desc, _loaded_at desc
        ) as _rn
    from typed
)

select
    txn_id, internal_amount, txn_ts, ledger_status, merchant_id, _loaded_at, _source
from deduped
where _rn = 1
