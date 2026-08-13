-- NPCI/UPI response log, cleaned. Typing + dedup only (staging rule).
-- Latest response per txn_id wins (a txn can be retried at the UPI layer too).
with source as (
    select * from {{ source('raw', 'raw_upi_responses') }}
),

typed as (
    select
        cast(txn_id as {{ dbt.type_string() }})            as txn_id,
        cast(response_code as {{ dbt.type_string() }})     as response_code,
        cast(timestamp as {{ dbt.type_timestamp() }})      as upi_ts,
        cast(error_message as {{ dbt.type_string() }})     as error_message,
        _loaded_at,
        _source
    from source
),

deduped as (
    select *,
        row_number() over (
            partition by txn_id order by upi_ts desc, _loaded_at desc
        ) as _rn
    from typed
)

select txn_id, response_code, upi_ts, error_message, _loaded_at, _source
from deduped
where _rn = 1
