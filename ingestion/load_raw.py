"""
Ingestion layer: land the three raw sources into RAW tables that dbt sources
point at. This stands in for what production does with Snowpipe / COPY INTO
(Snowflake) or an object-store landing zone. Untyped, append-only, no logic —
staging does all typing and dedup.

Usage:
    python ingestion/load_raw.py --target duckdb      # offline fallback
    python ingestion/load_raw.py --target snowflake   # reads SNOWFLAKE_* env vars

Each row is stamped with _loaded_at and _source for auditability.
"""
import argparse, json, os, csv, datetime

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(HERE, "data")
NOW = datetime.datetime.utcnow().isoformat()


def read_sources():
    with open(os.path.join(DATA, "transactions.csv")) as f:
        txns = list(csv.DictReader(f))
    with open(os.path.join(DATA, "settlements.csv")) as f:
        setts = list(csv.DictReader(f))
    with open(os.path.join(DATA, "upi_responses.json")) as f:
        upi = json.load(f)
    return txns, setts, upi


def load_duckdb():
    import duckdb
    con = duckdb.connect(os.path.join(HERE, "recon.duckdb"))
    con.execute("create schema if not exists raw;")
    # DuckDB can read the files directly; we add audit columns.
    con.execute(f"""
        create or replace table raw.raw_transactions as
        select *, timestamp '{NOW}' as _loaded_at, 'internal_ledger' as _source
        from read_csv_auto('{DATA}/transactions.csv', header=true);
    """)
    con.execute(f"""
        create or replace table raw.raw_settlements as
        select *, timestamp '{NOW}' as _loaded_at, 'bank_settlement_file' as _source
        from read_csv_auto('{DATA}/settlements.csv', header=true);
    """)
    con.execute(f"""
        create or replace table raw.raw_upi_responses as
        select *, timestamp '{NOW}' as _loaded_at, 'npci_upi_log' as _source
        from read_json_auto('{DATA}/upi_responses.json');
    """)
    for t in ("raw_transactions", "raw_settlements", "raw_upi_responses"):
        n = con.execute(f"select count(*) from raw.{t}").fetchone()[0]
        print(f"  raw.{t}: {n} rows")
    con.close()
    print("Loaded into recon.duckdb (schema RAW).")


def load_snowflake():
    import snowflake.connector
    txns, setts, upi = read_sources()
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE", "TRANSFORMER"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ.get("SNOWFLAKE_DATABASE", "RECON"),
    )
    cur = conn.cursor()
    cur.execute("create schema if not exists RAW;")
    cur.execute("use schema RAW;")

    cur.execute("""create or replace table RAW_TRANSACTIONS(
        txn_id string, amount string, timestamp string, status string,
        merchant_id string, _loaded_at timestamp_ntz, _source string);""")
    cur.executemany(
        "insert into RAW_TRANSACTIONS values (%s,%s,%s,%s,%s,%s,%s)",
        [(r["txn_id"], r["amount"], r["timestamp"], r["status"],
          r["merchant_id"], NOW, "internal_ledger") for r in txns])

    cur.execute("""create or replace table RAW_SETTLEMENTS(
        txn_id string, settled_amount string, settlement_date string,
        bank_ref string, _loaded_at timestamp_ntz, _source string);""")
    cur.executemany(
        "insert into RAW_SETTLEMENTS values (%s,%s,%s,%s,%s,%s)",
        [(r["txn_id"], r["settled_amount"], r["settlement_date"], r["bank_ref"],
          NOW, "bank_settlement_file") for r in setts])

    cur.execute("""create or replace table RAW_UPI_RESPONSES(
        txn_id string, response_code string, timestamp string,
        error_message string, _loaded_at timestamp_ntz, _source string);""")
    cur.executemany(
        "insert into RAW_UPI_RESPONSES values (%s,%s,%s,%s,%s,%s)",
        [(r["txn_id"], r["response_code"], r["timestamp"],
          r.get("error_message"), NOW, "npci_upi_log") for r in upi])

    conn.commit()
    print(f"  RAW_TRANSACTIONS: {len(txns)} | RAW_SETTLEMENTS: {len(setts)} | RAW_UPI_RESPONSES: {len(upi)}")
    cur.close(); conn.close()
    print("Loaded into Snowflake (schema RAW).")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", choices=["duckdb", "snowflake"], default="duckdb")
    args = ap.parse_args()
    print(f"Ingesting sources -> {args.target} (RAW)")
    (load_duckdb if args.target == "duckdb" else load_snowflake)()
