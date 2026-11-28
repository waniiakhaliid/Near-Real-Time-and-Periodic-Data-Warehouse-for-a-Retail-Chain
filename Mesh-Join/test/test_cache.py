"""
test_cache.py - checks the bonus (online results cached first, copied in slow periods).

    uv run python Mesh-Join/test_cache.py

Phase 1: peak -> online results stay in live_cache (none in the fact table), periodic
         results are never cached; switching to non-peak drains the cache into the DW.
Phase 2: quit while results are still cached -> the DW is completed before exit.
Adds rows to fact_sales / live_cache: re-run setup_db.py afterwards.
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


def wait_until(cond, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout and not cond():
        time.sleep(0.1)
    return cond()


def run(creds, csv_path, rate=500, hour_seconds=2):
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

    fact = lambda mode: scalar(f"SELECT COUNT(*) FROM fact_sales WHERE sales_mode = '{mode}'")
    on0, pe0 = fact("Online"), fact("Periodic")
    rel0 = scalar("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1")

    # ---------------- Phase 1 ----------------
    print("Phase 1: peak, then non-peak")
    c = Control(peak_rate=rate, nonpeak_rate=rate, hour_seconds=hour_seconds, arrival="peak",
                periodic_cap=500, cache_enabled=True)
    on, pe, mj = start(creds, csv_path, c, 800, 1)
    wait_until(lambda: on.finished and pe.finished and c.mj is not None and c.mj.idle)
    time.sleep(0.5)
    released = scalar("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1") - rel0
    check("rows in live_cache (peak)", scalar("SELECT COUNT(*) FROM live_cache"), 800)
    check("online rows in fact during peak", fact("Online") - on0, 0)
    check("periodic rows in live_cache", scalar(
        "SELECT COUNT(*) FROM live_cache WHERE sales_mode <> 'Online'"), 0)
    check("periodic rows loaded directly", fact("Periodic") - pe0, released)

    c.arrival = "non-peak"                       # slow period starts
    wait_until(lambda: c.cache_backlog == 0)
    time.sleep(0.3)
    check("live_cache after non-peak", scalar("SELECT COUNT(*) FROM live_cache"), 0)
    check("online rows copied into fact", fact("Online") - on0, 800)
    check("copied rows marked 'Cached'", scalar(
        "SELECT COUNT(*) FROM fact_sales WHERE processing_mode = 'Cached'"), 800)
    c.shutdown(on, pe, mj)

    # ---------------- Phase 2 ----------------
    print("Phase 2: quit while cached")
    on1 = fact("Online")
    c2 = Control(peak_rate=rate, nonpeak_rate=rate, hour_seconds=hour_seconds, arrival="peak",
                 periodic_cap=500, cache_enabled=True)
    on, pe, mj = start(creds, csv_path, c2, 500, 0)
    wait_until(lambda: on.finished and c2.mj is not None and c2.mj.idle)
    time.sleep(0.5)
    check("rows in live_cache before quit", scalar("SELECT COUNT(*) FROM live_cache"), 500)
    c2.shutdown(on, pe, mj)
    check("live_cache after quit", scalar("SELECT COUNT(*) FROM live_cache"), 0)
    check("online rows added by quit-flush", fact("Online") - on1, 500)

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
