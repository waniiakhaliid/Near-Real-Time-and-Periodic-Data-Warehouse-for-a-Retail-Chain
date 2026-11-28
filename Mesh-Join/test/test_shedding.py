"""
test_shedding.py - checks priority and load shedding.

    uv run python Mesh-Join/test_shedding.py

Phase A (peak): periodic cap 0, so every periodic row is shed to disk; online keeps flowing.
Phase B (non-peak): no new groups; the shed rows are read back and loaded.
Uses a 2 s simulated hour, 1000 online rows and 2 periodic groups (~15 s in total).
Adds rows to fact_sales / shed_table: re-run setup_db.py afterwards.
"""
import time

import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from db import connect, prompt_credentials
from meshjoin import StreamBuffer
from threads import Control, MeshJoinThread, OnlineThread, PeriodicThread


def start(creds, csv_path, control, online_rows, groups):
    buf = StreamBuffer()
    on = OnlineThread(control, buf, csv_path, limit=online_rows)
    pe = PeriodicThread(control, buf, creds, max_groups=groups)
    mj = MeshJoinThread(control, buf, creds)
    mj.online_thread, mj.periodic_thread = on, pe
    mj.start(); on.start(); pe.start()
    return on, pe, mj


def run(creds, csv_path, online_rows=1000, groups=2, hour_seconds=2, rate=500):
    conn = connect(creds)
    cur = conn.cursor()

    def scalar(sql):
        conn.commit()
        cur.execute(sql)
        return cur.fetchone()[0]

    ok = True

    def check(label, got, expected):
        nonlocal ok
        good = got == expected
        ok &= good
        print(f"  {'ok ' if good else 'BAD'} {label}: {got}" + ("" if good else f" (expected {expected})"))

    fact0 = scalar("SELECT COUNT(*) FROM fact_sales")
    rel0 = scalar("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1")

    # ---- Phase A: peak, periodic cap 0 -> everything periodic is shed -------------
    print("Phase A: peak")
    a = Control(peak_rate=rate, nonpeak_rate=rate, hour_seconds=hour_seconds,
                arrival="peak", periodic_cap=0)
    on, pe, mj = start(creds, csv_path, a, online_rows, groups)
    while not (on.finished and pe.finished):
        time.sleep(0.2)
    a.shutdown(on, pe, mj)
    released = scalar("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1") - rel0
    check("online rows loaded", a.loaded_online, online_rows)
    check("periodic rows shed (peak)", a.shed_out, released)
    check("periodic rows loaded while shedding", a.loaded_periodic, 0)
    check("rows waiting on shed disk", scalar("SELECT COUNT(*) FROM shed_table WHERE shed_flag = 0"),
          released)

    # ---- Phase B: non-peak, no new groups -> shed rows are read back --------------
    print("Phase B: non-peak")
    b = Control(peak_rate=rate, nonpeak_rate=rate, hour_seconds=hour_seconds,
                arrival="non-peak", periodic_cap=500)
    on, pe, mj = start(creds, csv_path, b, 0, 0)
    t0 = time.time()
    while time.time() - t0 < 60 and not (b.shed_on_disk == 0 and b.mj is not None and b.mj.idle):
        time.sleep(0.2)
    b.shutdown(on, pe, mj)
    check("shed rows read back (non-peak)", b.shed_in, released)
    check("shed rows loaded", b.loaded_periodic, released)
    check("rows left on shed disk", scalar("SELECT COUNT(*) FROM shed_table WHERE shed_flag = 0"), 0)
    check("fact rows marked 'Shed'", scalar("SELECT COUNT(*) FROM fact_sales "
                                             "WHERE processing_mode = 'Shed'"), released)
    check("fact rows added in total", scalar("SELECT COUNT(*) FROM fact_sales") - fact0,
          online_rows + released)
    print(f"Shed counts for the report: peak shed = {a.shed_out}, non-peak read back = {b.shed_in}")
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
