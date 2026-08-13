-- Serving table: reconciled_transactions (the assignment's required output).
--
-- IDEMPOTENCY: incremental + unique_key on txn_id. On Snowflake dbt compiles
-- this to a MERGE keyed on txn_id, so re-running a file/window upserts in place
-- rather than duplicating — a re-run converges to the same state. The
-- is_incremental() filter only recomputes rows landed since the last run.
--
-- AUDITABILITY: every row carries ingestion_timestamp, source, and the
-- transformation logic version.

{{ config(
    materialized = 'incremental',
    unique_key   = 'txn_id',
    on_schema_change = 'sync_all_columns'
) }}

with recon as (
    select * from {{ ref('int_transactions_reconciled') }}

    {% if is_incremental() %}
    -- only reprocess rows ingested after what we already have (watermark)
    where _loaded_at > (select coalesce(max(ingestion_timestamp), '1900-01-01') from {{ this }})
    {% endif %}
)

select
    txn_id,
    merchant_id,
    internal_amount,
    settled_amount,
    difference,
    status,                       -- matched / mismatch / missing_in_settlement
    upi_response_code,
    upi_error_message,

    is_amount_mismatch,
    is_missing_in_settlement,
    is_t1_breach,
    is_missing_in_upi,
    has_upi_error,

    txn_ts,
    settlement_date,
    bank_ref,

    -- audit trail
    _loaded_at                                as ingestion_timestamp,
    'internal_ledger+bank+upi'                as source,
    '{{ var("recon_logic_version") }}'        as recon_logic_version,
    {{ dbt.current_timestamp() }}             as reconciled_at
from recon
