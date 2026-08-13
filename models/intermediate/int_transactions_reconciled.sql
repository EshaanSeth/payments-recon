-- Core reconciliation. The internal ledger is the spine (LEFT JOINs out to the
-- other two sources) because it is the system of record for "did we intend to
-- move this money". Orphans that appear only in settlement/UPI are handled
-- separately in models/audit (they are exceptions, not reconciled txns).
--
-- Status is enumerated exhaustively and in priority order:
--   1. no settlement row            -> missing_in_settlement
--   2. settled, |diff| > tolerance  -> mismatch
--   3. otherwise                    -> matched
-- Each *flag* is an independent boolean so downstream can slice freely
-- (e.g. a txn can be `matched` on amount yet carry a UPI error — the two
-- dimensions are orthogonal).

{% set tol = var('amount_tolerance') %}
{% set as_of = var('recon_as_of_date') %}

with ledger as (
    -- DQ quarantine boundary: schema-invalid rows (negative or null amount)
    -- are excluded from reconciliation here and captured in
    -- audit_schema_violations for alerting. Staging stays pure (all rows);
    -- this is where the business/DQ decision lives.
    select * from {{ ref('stg_transactions') }}
    where internal_amount >= 0 and txn_id is not null
),
settlements as (
    select * from {{ ref('stg_settlements') }}
),
upi as (
    select * from {{ ref('stg_upi_responses') }}
),

joined as (
    select
        l.txn_id,
        l.merchant_id,
        l.txn_ts,
        l.internal_amount,
        s.settled_amount,
        s.settlement_date,
        s.bank_ref,
        u.response_code                                       as upi_response_code,
        u.error_message                                       as upi_error_message,
        -- signed difference, only meaningful when a settlement exists
        case when s.txn_id is not null
             then round(l.internal_amount - s.settled_amount, 2)
        end                                                   as difference,
        (s.txn_id is not null)                                as has_settlement,
        (u.txn_id is not null)                                as has_upi_response,
        l._loaded_at
    from ledger l
    left join settlements s on l.txn_id = s.txn_id
    left join upi u         on l.txn_id = u.txn_id
)

select
    txn_id,
    merchant_id,
    txn_ts,
    internal_amount,
    settled_amount,
    difference,
    settlement_date,
    bank_ref,
    upi_response_code,
    upi_error_message,

    -- reconciliation status (settlement dimension)
    case
        when not has_settlement                          then 'missing_in_settlement'
        when abs(difference) > {{ tol }}                 then 'mismatch'
        else 'matched'
    end                                                  as status,

    -- independent flags
    (has_settlement and abs(difference) > {{ tol }})     as is_amount_mismatch,
    (not has_settlement)                                 as is_missing_in_settlement,
    (not has_settlement
        and datediff('day', cast(txn_ts as date), date '{{ as_of }}') > 1)
                                                         as is_t1_breach,
    (not has_upi_response)                               as is_missing_in_upi,
    (upi_response_code is not null and upi_response_code <> 'SUCCESS')
                                                         as has_upi_error,

    _loaded_at
from joined
