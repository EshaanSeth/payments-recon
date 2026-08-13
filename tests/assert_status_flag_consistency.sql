-- Guards against logic drift between `status` and the derived flags / amounts.
-- Every violation of the intended contract is returned; passes only when empty.
{% set tol = var('amount_tolerance') %}

with f as (select * from {{ ref('fct_reconciled_transactions') }})

-- a 'mismatch' must actually exceed tolerance
select txn_id, 'mismatch_within_tolerance' as problem
from f
where status = 'mismatch' and abs(difference) <= {{ tol }}

union all
-- a 'matched' row with a settlement must be within tolerance
select txn_id, 'matched_but_out_of_tolerance' as problem
from f
where status = 'matched' and settled_amount is not null and abs(difference) > {{ tol }}

union all
-- missing_in_settlement must have no settlement
select txn_id, 'missing_flag_but_has_settlement' as problem
from f
where status = 'missing_in_settlement' and settled_amount is not null
