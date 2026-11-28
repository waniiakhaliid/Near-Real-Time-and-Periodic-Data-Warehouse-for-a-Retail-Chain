"""
main.py - near-real-time + periodic DW loader (MESHJOIN).

    uv run python Mesh-Join/main.py [--peak-rate 80] [--nonpeak-rate 10] [--arrival non-peak]
                                    [--hour-seconds 60]

Run setup_db.py once first. While running, choose an option from the numbered menu.
Typed commands still work too:
    online | periodic | both | peak | non-peak | status | quit
    rate peak N | rate non-peak N        (change a stream speed while running)
"""
import argparse

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from db import connect, prompt_credentials
from meshjoin import STREAM_BUFFER_LIMIT, StreamBuffer
from threads import Control, MeshJoinThread, OnlineThread, PeriodicThread

N_GROUPS = 48
QUIT = object()
MENU = """\
  1  Online only
  2  Periodic only
  3  Both
  4  Peak arrival
  5  Non-peak arrival
  6  Set rates
  7  Status
  8  Quit"""
HELP = "choose a number from the menu (or type a command like 'peak')"
NUMBER_TO_COMMAND = {"1": "online", "2": "periodic", "3": "both",
                     "4": "peak", "5": "non-peak", "7": "status", "8": "quit"}


def check_ready(creds):
    """Make sure setup_db.py has been run; warn if the DW is not empty."""
    conn = connect(creds)
    cur = conn.cursor()
    try:
        counts = {}
        for table in ("customer_master", "product_master", "periodic_sales_data", "fact_sales"):
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cur.fetchone()[0]
    except Exception:
        raise SystemExit("The tables are missing. Run setup_db.py first.")
    finally:
        cur.close()
        conn.close()
    if not (counts["customer_master"] and counts["product_master"]
            and counts["periodic_sales_data"]):
        raise SystemExit("Master Data / staging table is empty. Run setup_db.py first.")
    if counts["fact_sales"]:
        print(f"Note: fact_sales already holds {counts['fact_sales']} rows "
              f"(run setup_db.py for a clean run).")


def print_startup(c):
    print("\nMESHJOIN near-real-time DW loader")
    print(f"  Stream arrival mode : {c.arrival}")
    print(f"  Peak rate           : {c.peak_rate:g} transactions/second")
    print(f"  Non-peak rate       : {c.nonpeak_rate:g} transactions/second")
    print(f"  One simulated hour  : {c.hour_seconds:g} seconds of real time")
    print(f"  Stream-buffer limit : {STREAM_BUFFER_LIMIT} transactions "
          f"(periodic may use at most {c.periodic_cap})")
    print(MENU + "\n")


def status_text(c, buffer):
    online, periodic = buffer.counts()
    h = c.mj.H.size if c.mj is not None else 0
    lines = [
        f"mode={c.mode}  arrival={c.arrival} ({c.rate:g} txn/s)  "
        f"stream buffer={online + periodic} (online {online}, periodic {periodic})  "
        f"H={h}  on shed disk={c.shed_on_disk}",
        f"online read={c.online_read}  groups extracted={c.groups_extracted}/{N_GROUPS}  "
        f"loaded: online={c.loaded_online}, periodic={c.loaded_periodic}  "
        f"shed out={c.shed_out}, read back={c.shed_in}",
    ]
    if c.stop.is_set():
        lines.append("warning: a thread stopped because of an error (see messages above)")
    return "\n".join(lines)


def handle(cmd, c, buffer):
    """Apply one command. Returns the text to print, or QUIT."""
    parts = cmd.strip().lower().split()
    if not parts:
        return None
    word = parts[0]
    if word in ("quit", "exit"):
        return QUIT
    if word in ("online", "periodic", "both"):
        c.mode = word
        return f"mode -> {word}"
    if word in ("peak", "non-peak", "nonpeak"):
        c.arrival = "peak" if word == "peak" else "non-peak"
        note = "shedding periodic to disk allowed" if c.arrival == "peak" \
            else "processing shed transactions allowed"
        return f"arrival -> {c.arrival} ({c.rate:g} txn/s; {note})"
    if word == "status":
        return status_text(c, buffer)
    if word == "rate" and len(parts) == 3 and parts[1] in ("peak", "non-peak", "nonpeak"):
        try:
            value = float(parts[2])
            if value <= 0:
                raise ValueError
        except ValueError:
            return "rate must be a positive number, e.g.  rate peak 100"
        if parts[1] == "peak":
            c.peak_rate = value
        else:
            c.nonpeak_rate = value
        return f"peak rate = {c.peak_rate:g}, non-peak rate = {c.nonpeak_rate:g} txn/s"
    return "unknown command.  " + HELP


def handle_menu(choice, c, buffer, input_fn=input):
    """Number -> the same command handle() already understands. 6 asks follow-ups."""
    choice = choice.strip().lower()
    if choice == "6":
        which = input_fn("  Which rate?  1 = peak, 2 = non-peak: ").strip()
        if which not in ("1", "2"):
            return "invalid choice, rates unchanged"
        name = "peak" if which == "1" else "non-peak"
        value = input_fn(f"  New {name} rate (transactions/second): ").strip()
        return handle(f"rate {name} {value}", c, buffer)
    return handle(NUMBER_TO_COMMAND.get(choice, choice), c, buffer)


def run_session(creds, online_path, control, input_fn=input, out=print):
    buffer = StreamBuffer()
    on = OnlineThread(control, buffer, online_path)
    pe = PeriodicThread(control, buffer, creds)
    mj = MeshJoinThread(control, buffer, creds)
    mj.online_thread, mj.periodic_thread = on, pe
    mj.start()
    on.start()
    pe.start()

    try:
        while True:
            try:
                reply = handle_menu(input_fn("Choose: "), control, buffer, input_fn)
            except (EOFError, KeyboardInterrupt):
                reply = QUIT
            if reply is QUIT:
                break
            if reply:
                out(reply)
                out(MENU)
    finally:
        out("Stopping threads and finishing what is already in memory ...")
        control.shutdown(on, pe, mj)

    out("\nSummary")
    out(f"  online transactions read     : {control.online_read}")
    out(f"  periodic groups extracted    : {control.groups_extracted}/{N_GROUPS}")
    out(f"  loaded into the DW           : online {control.loaded_online}, "
        f"periodic {control.loaded_periodic}")
    out(f"  shed to disk (peak)          : {control.shed_out}")
    out(f"  read back (non-peak)         : {control.shed_in}")
    out(f"  still on the shed disk       : {control.shed_backlog}")
    return control


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--peak-rate", type=float, default=80, help="peak transactions/second")
    ap.add_argument("--nonpeak-rate", type=float, default=10, help="non-peak transactions/second")
    ap.add_argument("--hour-seconds", type=float, default=60, help="seconds per simulated hour")
    ap.add_argument("--arrival", choices=("peak", "non-peak"), default="non-peak")
    ap.add_argument("--periodic-cap", type=int, default=500,
                    help="most buffer slots periodic transactions may use")
    args = ap.parse_args()

    creds = prompt_credentials()
    path = input("Path of the online file [Data/online_sales_stream.csv]: ").strip().strip('"') \
        or "Data/online_sales_stream.csv"
    check_ready(creds)

    control = Control(peak_rate=args.peak_rate, nonpeak_rate=args.nonpeak_rate,
                      hour_seconds=args.hour_seconds, arrival=args.arrival,
                      periodic_cap=args.periodic_cap)
    print_startup(control)
    run_session(creds, path, control)
    sys.exit(0)


if __name__ == "__main__":
    main()