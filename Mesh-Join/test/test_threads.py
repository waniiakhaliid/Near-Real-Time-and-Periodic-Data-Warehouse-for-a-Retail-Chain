"""
test_threads.py - runs the three threads briefly and checks the DW.

    uv run python Mesh-Join/test_threads.py

Uses a short simulated hour (3 s), 2000 online rows and the first 3 periodic groups, so it
finishes in about 15 seconds. It ADDS rows to fact_sales: re-run setup_db.py afterwards.
"""
import time

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from db import connect, prompt_credentials
from meshjoin import StreamBuffer
from threads import Control, MeshJoinThread, OnlineThread, PeriodicThread


def run(creds, csv_path, online_rows=2000, groups=3, hour_seconds=3, rate=500):
    c = Control(peak_rate=rate, nonpeak_rate=rate, hour_seconds=hour_seconds, arrival="peak")
    buf = StreamBuffer()
    on = OnlineThread(c, buf, csv_path, limit=online_rows)
    pe = PeriodicThread(c, buf, creds, max_groups=groups)
    mj = MeshJoinThread(c, buf, creds)
    mj.online_thread, mj.periodic_thread = on, pe

    conn = connect(creds)
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM fact_sales")
    before = cur.fetchone()[0]

    start = time.time()
    mj.start(); on.start(); pe.start()
    while not (on.finished and pe.finished) and time.time() - start < 120:
        time.sleep(0.2)
    c.shutdown(on, pe, mj)
    print(f"Finished in {time.time() - start:.1f}s | online read {c.online_read}, "
          f"groups extracted {c.groups_extracted}")

    conn.commit()
    ok = True

    def check(label, got, expected):
        nonlocal ok
        good = got == expected
        ok &= good
        print(f"  {'ok ' if good else 'BAD'} {label}: {got}" + ("" if good else f" (expected {expected})"))

    cur.execute("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1")
    released = cur.fetchone()[0]
    cur.execute("SELECT COUNT(DISTINCT release_hour), MIN(release_hour), MAX(release_hour) "
                "FROM periodic_sales_data WHERE released = 1")
    n_groups, lo, hi = cur.fetchone()
    cur.execute("SELECT sales_mode, COUNT(*) FROM fact_sales GROUP BY sales_mode")
    by_mode = dict(cur.fetchall())
    cur.execute("SELECT COUNT(*) FROM fact_sales")
    after = cur.fetchone()[0]

    check("groups released", n_groups, groups)
    check("released groups are 0..n-1", (lo, hi), (0, groups - 1))
    check("online rows loaded (this run)", c.loaded_online, online_rows)
    check("periodic rows loaded (this run)", c.loaded_periodic, released)
    check("fact rows added", after - before, online_rows + released)
    check("Online rows in fact", by_mode.get("Online", 0) >= online_rows, True)
    print("PASS" if ok else "FAIL")
    cur.close()
    conn.close()
    return ok


def main():
    creds = prompt_credentials()
    path = input("Path of online_sales_stream.csv: ").strip().strip('"')
    run(creds, path)


if __name__ == "__main__":
    main()
