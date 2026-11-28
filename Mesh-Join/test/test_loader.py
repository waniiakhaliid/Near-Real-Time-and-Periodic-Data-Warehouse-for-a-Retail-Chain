"""
test_loader.py - runs transactions through MESHJOIN, loads them into the DW, and checks
the fact table against the same data computed in Python.

    uv run python Mesh-Join/test_loader.py

NOTE: it appends to fact_sales. Re-run setup_db.py afterwards for a clean warehouse.
"""
import csv
from decimal import Decimal

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prep
from db import connect, prompt_credentials
from loader import DWLoader, revenue_of, time_attrs
from meshjoin import (CUSTOMER_COLS, PRODUCT_COLS, DBMasterReader, MeshJoin, StreamBuffer,
                      Txn)


def run(creds, path, n):
    with open(path, newline="", encoding="utf-8") as f:
        rows = []
        for r in csv.DictReader(f):
            rows.append(Txn(r["transaction_id"], r["customer_id"], r["product_id"],
                            int(r["quantity"]), float(r["unit_price"]),
                            r["event_time"], r["sales_mode"]))
            if len(rows) == n:
                break

    join_conn = connect(creds)          # MESHJOIN reads Master Data on this one
    load_conn = connect(creds)          # the loader writes the DW on this one
    sb = StreamBuffer()
    mj = MeshJoin(sb, DBMasterReader(join_conn, "customer_master", CUSTOMER_COLS),
                  DBMasterReader(join_conn, "product_master", PRODUCT_COLS))
    loader = DWLoader(load_conn)

    out, i, loaded = [], 0, 0
    while i < len(rows) or not mj.idle:
        while i < len(rows) and sb.put(rows[i], block=False):
            i += 1
        done = mj.iterate()
        loaded += loader.load(done)
        out += done

    cur = load_conn.cursor()
    ok = True

    def check(label, got, expected):
        nonlocal ok
        good = got == expected
        ok &= good
        print(f"  {'ok ' if good else 'BAD'} {label}: {got}" + ("" if good else f" (expected {expected})"))

    print(f"\nLoaded {loaded} of {len(rows)} transactions")
    cur.execute("SELECT COUNT(*), SUM(revenue) FROM fact_sales")
    count, total = cur.fetchone()
    check("fact rows", count, len(rows))
    check("total revenue", total, sum((revenue_of(t.quantity, t.unit_price) for t in rows),
                                      Decimal("0")))
    for table, expected in (
            ("dim_customer", len({t.customer_id for t in rows})),
            ("dim_product", len({t.product_id for t in rows})),
            ("dim_store", len({prep.store_id_for(t.transaction_id) for t in rows})),
            ("dim_time", len({(time_attrs(t.event_time)["full_date"],
                               time_attrs(t.event_time)["hour_of_day"]) for t in rows}))):
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        check(table + " rows", cur.fetchone()[0], expected)
    cur.execute("SELECT COUNT(*) FROM fact_sales f JOIN dim_time d ON d.time_key=f.time_key "
                "WHERE d.day_type='Weekend'")
    check("weekend fact rows", cur.fetchone()[0],
          sum(time_attrs(t.event_time)["day_type"] == "Weekend" for t in rows))
    cur.execute("SELECT COUNT(*) FROM fact_sales f JOIN dim_store s ON s.store_key=f.store_key "
                "WHERE (f.sales_mode='Online') <> (s.store_id=1)")
    check("online <-> store 1 mismatches", cur.fetchone()[0], 0)
    print("PASS" if ok else "FAIL")
    cur.close()
    join_conn.close()
    load_conn.close()
    return ok


def main():
    creds = prompt_credentials()
    path = input("Path of online_sales_stream.csv: ").strip().strip('"')
    n = int(input("How many transactions to test with [3000]: ").strip() or "3000")
    run(creds, path, n)


if __name__ == "__main__":
    main()
