# Near-Real-Time Payments Reconciliation — Design

**Part 1 deliverable.** Design of a modular, production-grade pipeline that
ingests, transforms, validates, and serves reconciled payment data for
analytics and alerting. The `/models` implementation is the batch core of the
transformation layer described here; this document covers the full production
system it slots into.

---

## 1. Problem

Three systems should agree about every payment but frequently don't:

| Source | System of record for | Arrival |
|---|---|---|
| Internal transaction ledger (Postgres/MySQL) | *intent* — did we mean to move this money | continuous |
| Bank settlement file (CSV/Parquet in S3) | *money actually moved* | daily, T+1 |
| NPCI/UPI response log (JSON) | *network outcome* — success/failure/error | near-real-time |

Reconciliation makes the disagreements — mismatched amounts, missing
settlements, network failures — **visible, fast, and auditable**. The internal
ledger is the spine: every reconciled row is anchored to a ledger transaction,
and records that appear only in the bank/UPI feeds are treated as orphan
exceptions, not reconciled transactions.

## 2. Requirements → design response

- **Near-real-time (<15 min for 95% of records).** Continuous micro-batch
  reconciliation, not a nightly job. See ingestion (§3) and the streaming
  extension (§6).
- **Idempotent processing.** Every layer keys on `txn_id`; the serving table
  upserts via **`MERGE`** so replaying a file or event converges to the same
  state — a re-run is a no-op, never a duplicate. Dedup happens at the first
  (staging) model, so retries are collapsed immediately.
- **Data-quality checks.** Schema validation, null handling, and referential
  integrity as first-class pipeline stages, with a quarantine lane for
  violations rather than silent drops (§5).
- **Auditability.** Every reconciled row carries `ingestion_timestamp`,
  `source`, and `recon_logic_version`. Snowflake Time Travel gives per-run
  point-in-time recall of the fact.

## 3. Architecture

See `docs/architecture.svg`. Ingestion is **event-driven, pull-based** — no
component pushes into Kafka:

- **Internal ledger →** change-data-capture (Debezium) onto a Kafka topic, or
  periodic DB export to S3. Consumers **pull** from the topic.
- **Bank settlement files →** land in S3; the **S3 `PutObject` event**
  notification triggers auto-ingest (Snowpipe / a Lambda loader) into the `RAW`
  layer. The file arriving is the trigger; nothing is pushed to Kafka.
- **UPI/NPCI logs →** produced to a Kafka topic upstream; our **consumers pull**
  (or Snowpipe Streaming ingests) into `RAW`. Kafka consumers are always
  pull-based — near-real-time comes from continuous polling, not a push.

```
ledger  ─CDC─▶ Kafka ─pull─┐
settle  ─S3 PutObject────────┼─▶  RAW (Snowflake)  ─▶  staging  ─▶  reconciliation  ─▶  serving  ─▶  BI / alerts
upi     ─Kafka ─pull────────┘     (typed, deduped)     (dbt views)   (MERGE on txn_id)   (fct + rpt_*)
                                            │                                 │
                                     malformed ─▶ DLQ                 schema fails ─▶ quarantine (audit_schema_violations)
```

**Layers (as implemented in `/models`):**

- `staging/` — one model per source. Typing + dedup only, **zero business
  logic**, so each stays reusable and debuggable.
- `intermediate/int_transactions_reconciled` — three-way join on the ledger
  spine; derives `status` and independent exception flags. The DQ quarantine
  boundary lives here.
- `marts/fct_reconciled_transactions` — the served `reconciled_transactions`
  table; incremental `MERGE` on `txn_id`.
- `marts/rpt_*` — analyst/dashboard views (% matched, top errors, daily volume).
- `audit/` — quarantined schema violations and orphan records.

## 4. Reconciliation logic

Status is enumerated exhaustively, in priority order:

1. no settlement row → `missing_in_settlement`
2. settled but `|internal − settled| > ₹1` (tolerance) → `mismatch`
3. otherwise → `matched`

Flags are independent booleans so slices compose freely — critically,
**settlement status is orthogonal to UPI outcome**: a transaction can be
`matched` on amount yet carry `has_upi_error` (e.g. a `TIMEOUT`). Flags:
`is_amount_mismatch`, `is_missing_in_settlement`, `is_t1_breach`
(missing *and* older than T+1 relative to the run's as-of date),
`is_missing_in_upi`, `has_upi_error`.

## 5. Failure handling

- **Malformed events / unparseable rows →** dead-letter queue; the main stream
  is never blocked by a poison record.
- **Schema violations (negative/null amounts) →** quarantined into
  `audit_schema_violations` (kept and alertable), excluded from the served fact.
- **Retries / duplicates →** absorbed by `txn_id` dedup + idempotent `MERGE`.
- **Late settlement →** `missing_in_settlement` now, escalated to `is_t1_breach`
  once past T+1; when the file finally lands, the next run upserts it to
  `matched` in place.
- **Bad logic deploy →** because the fact is incremental, a membership-changing
  fix requires a `--full-refresh` (or a bounded backfill window). This is the
  one incremental gotcha to remember and is covered in operations.

## 6. Scalability — 10x festival spike

- **Compute/storage decoupled.** Snowflake multi-cluster warehouse auto-scales
  out under concurrency; storage is unaffected. No re-architecture to absorb 10x.
- **Partition/prune by date.** Reconciliation and the fact are naturally
  partitioned by transaction date; a spike touches only the hot partitions.
- **Ingestion elasticity.** Kafka scales by adding partitions/consumers; S3
  auto-ingest is inherently elastic.
- **Micro-batch, not per-record.** Reconciliation runs on small windows, so
  throughput scales with warehouse size rather than record count.
- **Production near-real-time path.** The same reconciliation logic runs as a
  **Spark Structured Streaming** job (Scala) doing a Delta/Snowflake `MERGE` on
  `txn_id` per micro-batch — exactly-once, and horizontally scalable by adding
  executors. The dbt batch core here *is* that logic, expressed for the warehouse.

## 7. Assumptions

- Amount tolerance ₹1 and the T+1 window are configurable (`dbt vars`); tune per
  network/product.
- `recon_as_of_date` stands in for `run_started_at::date` and is pinned for
  reproducible sample output.
