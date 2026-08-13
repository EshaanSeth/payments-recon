-- Schema violations (negative amounts) must be quarantined, never served.
-- Returns offending rows; passes only when empty.
select txn_id, internal_amount
from {{ ref('fct_reconciled_transactions') }}
where internal_amount < 0
