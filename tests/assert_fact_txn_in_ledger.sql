-- Referential integrity: the fact is ledger-spined, so every fact row must
-- trace back to a staged ledger txn. Passes only when empty.
select f.txn_id
from {{ ref('fct_reconciled_transactions') }} f
left join {{ ref('stg_transactions') }} t on f.txn_id = t.txn_id
where t.txn_id is null
