-- Orphans: txns that exist in a downstream source (settlement / UPI) but have
-- NO row in the internal ledger. These can't be reconciled against intent and
-- usually signal a ledger gap, a wrong-account credit, or a duplicate bank
-- push — high-priority exceptions for ops to investigate.

with ledger as (select txn_id from {{ ref('stg_transactions') }}),

settlement_orphans as (
    select s.txn_id, 'settlement_without_ledger' as orphan_type, s.bank_ref as ref
    from {{ ref('stg_settlements') }} s
    left join ledger l on s.txn_id = l.txn_id
    where l.txn_id is null
),

upi_orphans as (
    select u.txn_id, 'upi_without_ledger' as orphan_type, u.response_code as ref
    from {{ ref('stg_upi_responses') }} u
    left join ledger l on u.txn_id = l.txn_id
    where l.txn_id is null
)

select txn_id, orphan_type, ref from settlement_orphans
union all
select txn_id, orphan_type, ref from upi_orphans
