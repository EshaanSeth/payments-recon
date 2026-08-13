"""
Prove the reconciliation logic BEFORE it becomes dbt models.

This mirrors, in one query, exactly what the dbt layers will do:
  staging  -> dedup + type + quarantine negatives
  int      -> three-way join (ledger spine) + status + flags
  audit    -> orphans, negatives, dedup accounting

We print every row and assert each engineered case lands on the right
status/flag. If this passes, the dbt SQL is just this logic split into
files.  Run:  python ingestion/verify_logic.py
"""
import duckdb

AS_OF = "2026-08-13"          # matches dbt var recon_as_of_date
TOLERANCE = 1.00              # Rs.1 amount tolerance

con = duckdb.connect()
con.execute("SET timezone='UTC';")

# ---- raw loads (this is what the Snowflake COPY INTO / stage does) --------
con.execute("""
create table raw_transactions as
select * from read_csv_auto('data/transactions.csv', header=true);
""")
con.execute("""
create table raw_settlements as
select * from read_csv_auto('data/settlements.csv', header=true);
""")
con.execute("""
create table raw_upi as
select * from read_json_auto('data/upi_responses.json');
""")

# ---- staging: dedup + type + split out negatives ------------------------
con.execute("""
create table stg_transactions as
with ranked as (
  select txn_id,
         cast(amount as double)      as internal_amount,
         cast(timestamp as timestamp) as txn_ts,
         status                       as ledger_status,
         merchant_id,
         row_number() over (partition by txn_id order by cast(timestamp as timestamp) desc) as rn
  from raw_transactions
)
select txn_id, internal_amount, txn_ts, ledger_status, merchant_id
from ranked
where rn = 1                 -- collapse duplicate txn_id (idempotency at source)
  and internal_amount >= 0;  -- quarantine schema violations (negatives)
""")

con.execute("""
create table stg_settlements as
with ranked as (
  select txn_id,
         cast(settled_amount as double) as settled_amount,
         cast(settlement_date as date)  as settlement_date,
         bank_ref,
         row_number() over (partition by txn_id order by cast(settlement_date as date) desc) as rn
  from raw_settlements
)
select txn_id, settled_amount, settlement_date, bank_ref from ranked where rn = 1;
""")

con.execute("""
create table stg_upi as
with ranked as (
  select txn_id,
         response_code,
         cast(timestamp as timestamp) as upi_ts,
         error_message,
         row_number() over (partition by txn_id order by cast(timestamp as timestamp) desc) as rn
  from raw_upi
)
select txn_id, response_code, upi_ts, error_message from ranked where rn = 1;
""")

# ---- intermediate: reconciliation (ledger is the spine) -----------------
recon = con.execute(f"""
select
  t.txn_id,
  t.internal_amount,
  s.settled_amount,
  case when s.txn_id is not null then round(t.internal_amount - s.settled_amount, 2) end as difference,
  case
    when s.txn_id is null                                          then 'missing_in_settlement'
    when abs(t.internal_amount - s.settled_amount) > {TOLERANCE}   then 'mismatch'
    else 'matched'
  end as status,
  u.response_code as upi_response_code,
  -- flags (each an independent boolean, enumerated explicitly)
  (s.txn_id is not null and abs(t.internal_amount - s.settled_amount) > {TOLERANCE}) as is_amount_mismatch,
  (s.txn_id is null)                                               as is_missing_in_settlement,
  (s.txn_id is null and datediff('day', cast(t.txn_ts as date), date '{AS_OF}') > 1) as is_t1_breach,
  (u.txn_id is null)                                               as is_missing_in_upi,
  (u.response_code is not null and u.response_code <> 'SUCCESS')   as has_upi_error
from stg_transactions t
left join stg_settlements s on t.txn_id = s.txn_id
left join stg_upi u        on t.txn_id = u.txn_id
order by t.txn_id;
""").fetchall()

cols = ["txn_id","internal","settled","diff","status","upi_code",
        "mismatch","miss_settle","t1_breach","miss_upi","upi_err"]
print("=== RECONCILED FACT (ledger-spined) ===")
print("  ".join(f"{c:<12}" for c in cols))
for r in recon:
    print("  ".join(f"{str(v):<12}" for v in r))

# ---- audit tables --------------------------------------------------------
negatives = con.execute("""
select txn_id, cast(amount as double) amt from raw_transactions where cast(amount as double) < 0;
""").fetchall()
orphans = con.execute("""
select s.txn_id from stg_settlements s left join stg_transactions t using(txn_id) where t.txn_id is null
union
select u.txn_id from stg_upi u left join stg_transactions t using(txn_id) where t.txn_id is null;
""").fetchall()
dupes = con.execute("""
select txn_id, count(*) c from raw_transactions group by 1 having count(*) > 1;
""").fetchall()

print("\n=== DQ AUDIT ===")
print("negative amounts (quarantined):", negatives)
print("orphans (no ledger row)       :", orphans)
print("duplicate txn_ids (collapsed) :", dupes)

# ---- dashboard aggregates ------------------------------------------------
print("\n=== DASHBOARD METRICS ===")
total = len(recon)
matched = sum(1 for r in recon if r[4] == 'matched')
print(f"total reconciled: {total} | matched: {matched} | pct_matched: {round(100*matched/total,1)}%")
top_err = con.execute("""
select response_code, count(*) c from stg_upi where response_code <> 'SUCCESS' group by 1 order by c desc limit 5;
""").fetchall()
print("top error codes:", top_err)
vol = con.execute("""
select cast(txn_ts as date) d, count(*) c from stg_transactions group by 1 order by 1;
""").fetchall()
print("daily volume:", vol)

# ---- assertions: every engineered case must land correctly ---------------
byid = {r[0]: r for r in recon}
def status_of(t): return byid[t][4]
checks = {
    "T1001 matched":                 status_of("T1001") == "matched",
    "T1003 matched (<=Rs1 tol)":     status_of("T1003") == "matched",
    "T1004 mismatch (>Rs1)":         status_of("T1004") == "mismatch",
    "T1005 missing_in_settlement":   status_of("T1005") == "missing_in_settlement",
    "T1005 NOT t1_breach (recent)":  byid["T1005"][8] == False,
    "T1006 t1_breach (old)":         byid["T1006"][8] == True,
    "T1007 missing_in_upi":          byid["T1007"][9] == True,
    "T1008 has_upi_error":           byid["T1008"][10] == True,
    "T1011 negative quarantined":    "T1011" not in byid,
    "T1012 dedup -> single row":     sum(1 for r in recon if r[0]=="T1012") == 1,
    "T9999 orphan not in fact":      "T9999" not in byid,
}
print("\n=== ASSERTIONS ===")
ok = True
for name, passed in checks.items():
    print(f"  [{'PASS' if passed else 'FAIL'}] {name}")
    ok = ok and passed
print("\nALL GREEN" if ok else "\n*** LOGIC BUG — fix before writing dbt models ***")
