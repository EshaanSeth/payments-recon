-- Bank settlement file, cleaned. Typing + dedup only (staging rule).
with source as (
    select * from {{ source('raw', 'raw_settlements') }}
),

typed as (
    select
        cast(txn_id as {{ dbt.type_string() }})            as txn_id,
        cast(settled_amount as {{ dbt.type_float() }})     as settled_amount,
        cast(settlement_date as date)                      as settlement_date,
        cast(bank_ref as {{ dbt.type_string() }})          as bank_ref,
        _loaded_at,
        _source
    from source
),

deduped as (
    select *,
        row_number() over (
            partition by txn_id order by settlement_date desc, _loaded_at desc
        ) as _rn
    from typed
)

select txn_id, settled_amount, settlement_date, bank_ref, _loaded_at, _source
from deduped
where _rn = 1
