# Operations

**Part 3 deliverable.** Monitoring, backfill, and security for the
reconciliation pipeline.

## 1. Monitoring — what to alert on

Alert on business + freshness signals, not just "did the job run":

1. **Reconciliation rate drop.** `pct_matched` (from `rpt_recon_summary`)
   falling below a threshold, or dropping sharply vs the trailing baseline — the
   single most important signal that something upstream broke.
2. **T+1 breach count.** Rising `is_t1_breach` means settlements aren't landing
   on time (bank feed delayed or partially missing). Page when it crosses a
   per-day threshold.
3. **Mismatch value, not just count.** Sum of `|difference|` on `mismatch` rows
   — a few high-value mismatches matter more than many tiny ones. Alert on
   absolute exposure.
4. **Source freshness / ingestion lag.** Time since last `RAW` load per source
   (dbt source freshness). Backs the <15-min SLA and catches a dead feed before
   it shows up as "missing" transactions.
5. **DQ volume.** Spikes in `audit_schema_violations` or `audit_orphan_records`
   — a schema drift or a wrong-account credit surfacing.

Delivery: dbt test failures + freshness → CI/alerting; the metric thresholds →
a scheduled check on the `rpt_*` models feeding PagerDuty/Slack.

## 2. Backfill — reprocessing after a logic bug

The fact is incremental (`MERGE` on `txn_id`), which shapes the backfill:

1. **Fix + verify first.** Correct the model; confirm on the DuckDB target (or a
   dev schema) that tests pass before touching prod — the same
   verify-before-deploy step used to build this.
2. **Bounded reprocess.** If the bug changed *values*, a scoped
   `dbt build --select fct_reconciled_transactions` over the affected window
   re-merges corrected rows in place (idempotent — safe to re-run).
3. **Membership changes need `--full-refresh`.** If the fix changes which rows
   *belong* in the fact (e.g. newly quarantining a class of rows), an
   incremental run won't delete the now-invalid rows — it only upserts. Rebuild
   with `dbt build --full-refresh` (or a partition-scoped full refresh) so stale
   rows are cleared. This is the one gotcha to remember.
4. **Auditability makes it safe.** `recon_logic_version` on every row lets you
   see which logic produced which output; Snowflake Time Travel lets you diff
   pre/post-backfill and recover if needed.
5. **Replay, don't mutate sources.** Re-ingesting last week's raw files is safe
   because dedup + `MERGE` are idempotent — reprocessing converges rather than
   duplicating.

## 3. Security — handling PII

Merchant names, UPI IDs (VPAs), and bank refs are sensitive under RBI norms:

- **Don't log raw PII.** Structured logs carry `txn_id` and codes, never VPAs or
  merchant names. Error payloads are redacted at the source.
- **Tokenize/hash identifiers.** VPAs and merchant identifiers are hashed
  (salted) or tokenized on ingest; joins run on the token, and raw values live
  only in a restricted vault table.
- **Column-level access control.** Snowflake dynamic data masking + column
  masking policies — analysts see masked VPAs, only a privileged role sees raw.
  Row-access policies scope data by entity where needed.
- **Encryption + retention.** Encrypted at rest (Snowflake-managed) and in
  transit; PII columns carry a shorter retention than reconciliation facts and
  are purged on schedule per policy.
- **Least privilege + audit.** The transform role can read `RAW` and write
  marts but cannot read the raw-PII vault; access to unmasked PII is logged and
  reviewed.
