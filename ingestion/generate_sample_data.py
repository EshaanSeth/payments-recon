"""
Generate the three sample sources for the reconciliation pipeline.

Data is engineered so that EVERY reconciliation outcome and data-quality
edge case is represented at least once. The enumeration below is the
contract the pipeline must satisfy — see docs/DESIGN.md.

Reconciliation cases engineered:
  1. matched              amounts agree in all three sources
  2. matched (tolerance)  settled differs by <= Rs.1  -> still matched
  3. mismatch             settled differs by  > Rs.1
  4. missing_in_settlement (recent, within T+1)  -> flagged, not yet breach
  5. missing_in_settlement (old,   beyond T+1)   -> T+1 breach
  6. missing_in_upi        no NPCI response for a ledger txn
  7. upi error             response_code != SUCCESS (feeds top-error-codes)
Data-quality edge cases:
  8. negative amount       schema violation -> DQ audit, quarantined
  9. duplicate txn_id      idempotency/dedup -> collapsed in staging
 10. orphan settlement     settlement/upi txn with no ledger row -> audit

Run:  python ingestion/generate_sample_data.py
"""
import csv, json, os

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(HERE, "data")
os.makedirs(DATA, exist_ok=True)

# The "as-of" the reconciliation runs. T+1 breach = ledger txn older than
# this minus 1 day that is still missing in settlement. Kept in sync with
# the dbt var `recon_as_of_date` in dbt_project.yml.
AS_OF = "2026-08-13"

# (txn_id, amount, ts, status, merchant_id, note)
ledger = [
    ("T1001", 1500.00, "2026-08-13T09:12:03", "SUCCESS", "M01", "matched"),
    ("T1002", 2499.50, "2026-08-13T09:15:44", "SUCCESS", "M02", "matched"),
    ("T1003",  899.00, "2026-08-13T09:20:10", "SUCCESS", "M01", "matched, settled off by <=Rs.1 (tolerance)"),
    ("T1004", 5000.00, "2026-08-13T09:31:59", "SUCCESS", "M03", "mismatch, settled off by >Rs.1"),
    ("T1005",  325.75, "2026-08-13T09:40:22", "SUCCESS", "M02", "missing in settlement, recent (no T+1 breach)"),
    ("T1006", 1200.00, "2026-08-11T18:05:00", "SUCCESS", "M04", "missing in settlement, OLD -> T+1 breach"),
    ("T1007",  750.00, "2026-08-13T10:02:41", "SUCCESS", "M01", "missing in UPI response"),
    ("T1008", 4300.00, "2026-08-13T10:11:08", "FAILED",  "M05", "UPI error (INSUFFICIENT_FUNDS)"),
    ("T1009",  680.00, "2026-08-13T10:15:30", "FAILED",  "M03", "UPI error (TIMEOUT)"),
    ("T1010", 2100.00, "2026-08-13T10:20:00", "SUCCESS", "M02", "matched"),
    ("T1011",  -50.00, "2026-08-13T10:25:00", "SUCCESS", "M06", "SCHEMA VIOLATION: negative amount"),
    ("T1012",  999.00, "2026-08-13T10:30:00", "SUCCESS", "M01", "duplicate txn_id in ledger (idempotency)"),
    ("T1012",  999.00, "2026-08-13T10:30:05", "SUCCESS", "M01", "duplicate txn_id in ledger (idempotency)"),
    ("T1013", 1750.00, "2026-08-13T10:35:00", "SUCCESS", "M04", "matched"),
]

settlements = [
    # txn_id, settled_amount, settlement_date, bank_ref
    ("T1001", 1500.00, "2026-08-13", "BR-90001"),
    ("T1002", 2499.50, "2026-08-13", "BR-90002"),
    ("T1003",  898.50, "2026-08-13", "BR-90003"),   # off by 0.50 -> within tolerance
    ("T1004", 4800.00, "2026-08-13", "BR-90004"),   # off by 200 -> mismatch
    # T1005 intentionally absent (recent missing)
    # T1006 intentionally absent (old missing -> breach)
    ("T1007",  750.00, "2026-08-13", "BR-90007"),
    ("T1008", 4300.00, "2026-08-13", "BR-90008"),
    ("T1009",  680.00, "2026-08-13", "BR-90009"),
    ("T1010", 2100.00, "2026-08-13", "BR-90010"),
    ("T1013", 1750.00, "2026-08-13", "BR-90013"),
    ("T9999",  500.00, "2026-08-13", "BR-99999"),   # orphan: no ledger row
]

upi = [
    # txn_id, response_code, timestamp, error_message
    ("T1001", "SUCCESS", "2026-08-13T09:12:05", None),
    ("T1002", "SUCCESS", "2026-08-13T09:15:46", None),
    ("T1003", "SUCCESS", "2026-08-13T09:20:12", None),
    ("T1004", "SUCCESS", "2026-08-13T09:32:01", None),
    ("T1005", "SUCCESS", "2026-08-13T09:40:24", None),
    ("T1006", "SUCCESS", "2026-08-11T18:05:03", None),
    # T1007 intentionally absent (missing in UPI)
    ("T1008", "INSUFFICIENT_FUNDS", "2026-08-13T10:11:10", "Insufficient balance in payer account"),
    ("T1009", "TIMEOUT", "2026-08-13T10:15:33", "No response from remitter bank within SLA"),
    ("T1010", "SUCCESS", "2026-08-13T10:20:02", None),
    ("T1013", "SUCCESS", "2026-08-13T10:35:02", None),
    ("T9999", "SUCCESS", "2026-08-13T09:00:00", None),   # orphan matches settlement orphan
]

with open(os.path.join(DATA, "transactions.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["txn_id", "amount", "timestamp", "status", "merchant_id"])
    for r in ledger:
        w.writerow(r[:5])

with open(os.path.join(DATA, "settlements.csv"), "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["txn_id", "settled_amount", "settlement_date", "bank_ref"])
    for r in settlements:
        w.writerow(r)

with open(os.path.join(DATA, "upi_responses.json"), "w") as f:
    json.dump(
        [
            {"txn_id": t, "response_code": rc, "timestamp": ts, "error_message": em}
            for (t, rc, ts, em) in upi
        ],
        f,
        indent=2,
    )

print("Wrote transactions.csv, settlements.csv, upi_responses.json to", DATA)
print(f"Ledger rows: {len(ledger)} | Settlements: {len(settlements)} | UPI: {len(upi)}")
print(f"AS_OF (recon run date): {AS_OF}")
