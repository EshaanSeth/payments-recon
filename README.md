# Near-Real-Time Payments Reconciliation Pipeline

Reconciles payment transactions across three sources — the **internal ledger**,
**bank settlement files**, and **UPI/NPCI response logs** — into a served
`reconciled_transactions` table with per-transaction status, exception flags,
data-quality quarantine, and a live reconciliation dashboard.

**Stack:** dbt (transform + tests) · DuckDB / Snowflake (warehouse) · Python
(ingestion). Runs on **DuckDB** with zero setup (the target used here) and,
unchanged, on **Snowflake** — a profile is included. Same models, same 17 tests
on either. DuckDB keeps the whole thing runnable by a reviewer in one command
with no credentials.

| Assignment part | Where |
|---|---|
| Part 1 — Design & architecture | [`docs/DESIGN.md`](docs/DESIGN.md), [`docs/architecture.svg`](docs/architecture.svg) |
| Part 2 — Implementation | `ingestion/`, `models/`, `tests/` |
| Part 3 — Operational thinking | [`docs/OPERATIONS.md`](docs/OPERATIONS.md) |
| Bonus — DQ dashboard | [`dashboard/dashboard.html`](dashboard/dashboard.html) |

---

## Quickstart (DuckDB — no credentials, ~30s)

```bash
pip install -r requirements.txt
python ingestion/generate_sample_data.py      # writes data/*.csv, *.json
python ingestion/load_raw.py --target duckdb   # lands RAW tables
dbt build --target duckdb --profiles-dir ci    # run models + tests
python dashboard/export.py --target duckdb      # refresh dashboard data
# open dashboard/dashboard.html
```

## Run on Snowflake

```bash
cp profiles.example.yml ~/.dbt/profiles.yml     # then fill in / set SNOWFLAKE_* env vars
python ingestion/load_raw.py --target snowflake
dbt deps
dbt build --target snowflake                    # runs 6 models + 17 tests
python dashboard/export.py --target snowflake
```

Snowflake env vars: `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`,
`SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`.

## Verify the logic independently

`python ingestion/verify_logic.py` reproduces the full reconciliation in a
single DuckDB query and **asserts every engineered case** (matched, tolerance,
mismatch, missing-in-settlement recent vs T+1 breach, missing-in-UPI, UPI error,
negative quarantined, duplicate collapsed, orphan excluded). Handy for reviewing
the intended contract without dbt.

---

## Pipeline layers

```
RAW ─▶ staging ─▶ intermediate ─▶ marts ─▶ dashboard
                  (reconciliation)  (fct + rpt_*)
                                    audit (violations, orphans)
```

- **staging/** — one model per source. Typing + dedup only, **zero business
  logic** (keeps each reusable). Dedup on `txn_id` makes retries idempotent from
  the first model.
- **intermediate/int_transactions_reconciled** — three-way join on the ledger
  spine; derives `status` + independent flags; DQ quarantine boundary.
- **marts/fct_reconciled_transactions** — served output. **Incremental `MERGE`
  on `txn_id`** → re-running never duplicates. Carries `ingestion_timestamp`,
  `source`, `recon_logic_version` for audit.
- **marts/rpt_\*** — dashboard views (% matched, top errors, daily volume).
- **audit/** — quarantined schema violations + orphan records.

## Reconciliation status (enumerated, priority order)

1. no settlement row → `missing_in_settlement`
2. settled, `|internal − settled| > ₹1` → `mismatch`
3. else → `matched`

Flags are independent booleans — settlement status is **orthogonal to UPI
outcome** (a txn can be `matched` yet carry a UPI `TIMEOUT`).

## Data quality (Part 2.3)

| Rule | Handling |
|---|---|
| `difference > ₹1` | `is_amount_mismatch` flag + `mismatch` status |
| missing in settlement after T+1 | `is_t1_breach` flag |
| negative / null amount (schema violation) | quarantined → `audit_schema_violations`, excluded from fact |
| duplicate `txn_id` | collapsed in staging (latest wins) |
| settlement/UPI with no ledger row | `audit_orphan_records` |

Enforced by 17 tests: schema tests (`unique`, `not_null`, `accepted_values`) +
singular tests for negative-amount leakage, status/flag consistency, and
referential integrity.

## Key design decisions

- **Ingestion is event-driven and pull-based** — settlement files land in S3 and
  an `S3 PutObject` event triggers auto-ingest; Kafka consumers **pull**. Nothing
  is pushed to Kafka. (See `docs/DESIGN.md`.)
- **Idempotency via `MERGE` on `txn_id`** — the correct primitive for a
  retry-heavy payments feed; a re-run converges to the same state.
- **Near-real-time lives in the design** — the dbt models are the batch core; in
  production the same logic runs as a Spark Structured Streaming `MERGE` per
  micro-batch for the <15-min SLA.
- **Incremental gotcha, handled** — membership-changing logic fixes require
  `--full-refresh`; documented in `docs/OPERATIONS.md`.

## CI

`.github/workflows/ci.yml` runs the full pipeline + all tests on **DuckDB** on
every push (hermetic, no cloud creds), then `dbt docs generate`.

## Sample results

12 reconciled txns · **66.7% matched** · 1 mismatch · 3 missing (1 past T+1) ·
2 UPI errors · 1 quarantined · 1 orphan.
