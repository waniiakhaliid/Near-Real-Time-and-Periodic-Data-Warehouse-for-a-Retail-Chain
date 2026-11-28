"""
setup_db.py - one-time preparation (run before the main MESHJOIN program).

  1. create the database (if missing), the DW, and the working tables
  2. clean the raw file, build both Master Data tables
  3. load Master Data and the 48 periodic groups into MySQL

Usage (from the project folder):
    uv run python Mesh-Join/setup_db.py
"""
from pathlib import Path

import prep
from db import connect, prompt_credentials, run_script

HERE = Path(__file__).resolve().parent
DW_SCRIPT = HERE.parent / "Create-DW" / "create_dw.sql"
WORK_SCRIPT = HERE / "create_working_tables.sql"
BATCH = 5000


def insert_batches(conn, sql, rows):
    cur = conn.cursor()
    for i in range(0, len(rows), BATCH):
        cur.executemany(sql, rows[i:i + BATCH])
    conn.commit()
    cur.close()


def main():
    creds = prompt_credentials()
    xlsx = input("Path of the raw transaction file [Online Retail.xlsx]: ").strip().strip('"') \
        or "Online Retail.xlsx"
    if not Path(xlsx).is_file():
        raise SystemExit(f"File not found: {xlsx}\n"
                         f"Run this from the project folder, or type the full path.")

    conn = connect(creds, create_database=True)

    print("Creating the DW and the working tables ...")
    run_script(conn, DW_SCRIPT)
    run_script(conn, WORK_SCRIPT)

    print("Reading and cleaning the transaction file ...")
    raw = prep.load_raw(xlsx)
    cleaned, before, after = prep.clean(raw)
    print(f"  transactions before cleaning: {before}")
    print(f"  transactions after cleaning:  {after}")

    cust = prep.build_customer_master(cleaned)
    prod = prep.build_product_master(cleaned)
    periodic = prep.split_periodic(prep.add_sales_mode(cleaned))

    # explicit row_id 1..N -> contiguous, so partition k is a clean row_id range
    print("Loading customer master ...")
    rows = [(i + 1, *r) for i, r in enumerate(cust[
        ["customer_id", "gender", "age_group", "occupation", "city_category",
         "stay_in_current_city_years", "marital_status"]].itertuples(index=False, name=None))]
    insert_batches(conn,
        "INSERT INTO customer_master (row_id, customer_id, gender, age_group, occupation, "
        "city_category, stay_in_current_city_years, marital_status) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", rows)

    print("Loading product master ...")
    rows = [(i + 1, *r) for i, r in enumerate(prod[
        ["product_id", "product_name", "product_category", "supplier_id",
         "supplier_name"]].itertuples(index=False, name=None))]
    insert_batches(conn,
        "INSERT INTO product_master (row_id, product_id, product_name, product_category, "
        "supplier_id, supplier_name) VALUES (%s,%s,%s,%s,%s,%s)", rows)

    print("Loading periodic_sales_data (48 groups) ...")
    rows = [(r.transaction_id, r.customer_id, r.product_id, int(r.quantity),
             float(r.unit_price), r.event_time, r.sales_mode, int(r.release_hour), 0)
            for r in periodic.itertuples(index=False)]
    insert_batches(conn,
        "INSERT INTO periodic_sales_data (transaction_id, customer_id, product_id, quantity, "
        "unit_price, event_time, sales_mode, release_hour, released) "
        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)", rows)

    cur = conn.cursor()
    print("\nVerification:")
    for t in ("customer_master", "product_master", "periodic_sales_data"):
        cur.execute(f"SELECT COUNT(*) FROM {t}")
        print(f"  {t}: {cur.fetchone()[0]} rows")
    cur.execute("SELECT MIN(c), MAX(c) FROM (SELECT COUNT(*) AS c FROM periodic_sales_data "
                "GROUP BY release_hour) g")
    lo, hi = cur.fetchone()
    print(f"  periodic group sizes: smallest {lo}, largest {hi}")
    cur.close()
    conn.close()
    print("Setup complete.")


if __name__ == "__main__":
    main()