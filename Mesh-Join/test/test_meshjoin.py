"""
test_meshjoin.py - runs the MESHJOIN core against the real Master Data in MySQL.

    uv run python Mesh-Join/test_meshjoin.py

Checks: nothing lost, nothing unmatched, and every enriched attribute equals what the
MD5 rules give (an independent check, no lookup structure involved).
"""
import csv
import time

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import prep
from db import connect, prompt_credentials
from meshjoin import (CUSTOMER_COLS, PRODUCT_COLS, STREAM_BUFFER_LIMIT, DBMasterReader,
                      MeshJoin, StreamBuffer, Txn)


def correct(t):
    c, p = t.cust, t.prod
    return (c[0] == t.customer_id
            and c[1] == prep.GENDERS[prep.stable(c[0], 2)]
            and c[2] == prep.AGE_GROUPS[prep.stable(c[0] + "age", 7)]
            and c[3] == prep.OCCUPATIONS[prep.stable(c[0] + "occ", 10)]
            and c[5] == prep.STAY_YEARS[prep.stable(c[0] + "stay", 5)]
            and c[6] == prep.MARITAL[prep.stable(c[0] + "mar", 2)]
            and p[0] == t.product_id
            and p[2] == prep.CATEGORIES[prep.stable(p[0] + "cat", 10)]
            and p[3] == prep.SUPPLIERS[prep.stable(p[0], 5)][0])


def main():
    creds = prompt_credentials()
    path = input("Path of online_sales_stream.csv: ").strip().strip('"')
    n = int(input("How many transactions to test with [3000]: ").strip() or "3000")

    with open(path, newline="", encoding="utf-8") as f:
        rows = []
        for r in csv.DictReader(f):
            rows.append(Txn(r["transaction_id"], r["customer_id"], r["product_id"],
                            int(r["quantity"]), float(r["unit_price"]),
                            r["event_time"], r["sales_mode"]))
            if len(rows) == n:
                break

    conn = connect(creds)
    cust_reader = DBMasterReader(conn, "customer_master", CUSTOMER_COLS)
    prod_reader = DBMasterReader(conn, "product_master", PRODUCT_COLS)
    sb = StreamBuffer()
    mj = MeshJoin(sb, cust_reader, prod_reader)
    print(f"Customer partitions: {cust_reader.n_partitions}, "
          f"product partitions: {prod_reader.n_partitions}, "
          f"a chunk stays {mj.cycle} iterations, stream buffer limit {STREAM_BUFFER_LIMIT}")

    out, i, start = [], 0, time.time()
    while i < len(rows) or not mj.idle:
        while i < len(rows) and sb.put(rows[i], block=False):
            i += 1
        out += mj.iterate()
    secs = time.time() - start

    wrong = sum(not correct(t) for t in out)
    print(f"\nIn: {len(rows)}  Out: {len(out)}  Unmatched: {mj.unmatched}  Wrong: {wrong}")
    print(f"Iterations: {mj.iteration}  Time: {secs:.1f}s  "
          f"Throughput: {len(out) / secs:.0f} txn/s")
    print(f"H after run: {mj.H.size} (should be 0)")
    print("PASS" if len(out) == len(rows) and not wrong and not mj.unmatched
          and mj.H.size == 0 else "FAIL")
    conn.close()


if __name__ == "__main__":
    main()
