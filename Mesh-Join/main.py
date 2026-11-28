"""
main.py - near-real-time + periodic DW loader (MESHJOIN).

    uv run python Mesh-Join/main.py [--peak-rate 80] [--nonpeak-rate 10] [--arrival non-peak]
                                    [--hour-seconds 60]

Run setup_db.py once first. While running, choose an option from the numbered menu.
The program closes by itself once every row has been loaded (option 8 quits early).
Typed commands still work too:
    online | periodic | both | peak | non-peak | status | quit
    rate peak N | rate non-peak N        (change a stream speed while running)
    hour N                               (real seconds per simulated hour)
    cap N                                (most buffer slots periodic rows may use)
"""
import argparse
import os
import sys
import threading
import time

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
  7  Set simulated hour
  8  Set periodic cap
  9  Status
  10 Quit"""
HELP = "choose a number from the menu (or type a command like 'peak')"
NUMBER_TO_COMMAND = {"1": "online", "2": "periodic", "3": "both",
                     "4": "peak", "5": "non-peak", "9": "status", "10": "quit"}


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
    if word in ("hour", "hour-seconds") and len(parts) == 2:
        try:
            value = float(parts[1])
            if value <= 0:
                raise ValueError
        except ValueError:
            return "hour must be a positive number of seconds, e.g.  hour 30"
        c.hour_seconds = value
        return (f"1 simulated hour = {value:g} s "
                f"(takes effect from the next group extraction)")
    if word == "cap" and len(parts) == 2:
        try:
            value = int(parts[1])
            if not 1 <= value <= STREAM_BUFFER_LIMIT:
                raise ValueError
        except ValueError:
            return f"cap must be a whole number from 1 to {STREAM_BUFFER_LIMIT}, e.g.  cap 300"
        c.periodic_cap = value
        return f"periodic cap = {value} of {STREAM_BUFFER_LIMIT} buffer slots"
    return "unknown command.  " + HELP


def handle_menu(choice, c, buffer, input_fn=input):
    """Number -> the same command handle() already understands. 6, 7, 8 ask follow-ups."""
    choice = choice.strip().lower()
    if choice == "6":
        which = input_fn("  Which rate?  1 = peak, 2 = non-peak: ").strip()
        if which not in ("1", "2"):
            return "invalid choice, rates unchanged"
        name = "peak" if which == "1" else "non-peak"
        value = input_fn(f"  New {name} rate (transactions/second): ").strip()
        return handle(f"rate {name} {value}", c, buffer)
    if choice == "7":
        value = input_fn(f"  Real seconds per simulated hour (now {c.hour_seconds:g}): ").strip()
        return handle(f"hour {value}", c, buffer)
    if choice == "8":
        value = input_fn(f"  Periodic cap, 1-{STREAM_BUFFER_LIMIT} buffer slots "
                         f"(now {c.periodic_cap}): ").strip()
        return handle(f"cap {value}", c, buffer)
    return handle(NUMBER_TO_COMMAND.get(choice, choice), c, buffer)


def fmt_duration(sec):
    m, s = divmod(sec, 60)
    h, m = divmod(int(m), 60)
    return f"{h:02d}:{m:02d}:{s:05.2f}  ({sec:.1f} s)"


def run_session(creds, online_path, control, input_fn=input, out=print):
    buffer = StreamBuffer()
    on = OnlineThread(control, buffer, online_path)
    pe = PeriodicThread(control, buffer, creds)
    mj = MeshJoinThread(control, buffer, creds)
    mj.online_thread, mj.periodic_thread = on, pe
    started = time.perf_counter()
    mj.start()
    on.start()
    pe.start()

    quit_event = threading.Event()

    def console():
        """Menu input runs in its own thread so the main thread can watch for 'all loaded'."""
        while not quit_event.is_set():
            try:
                reply = handle_menu(input_fn("Choose: "), control, buffer, input_fn)
            except (EOFError, KeyboardInterrupt):
                reply = QUIT
            if reply is QUIT:
                quit_event.set()
                return
            if reply:
                out(reply)
                out(MENU)

    threading.Thread(target=console, name="Console", daemon=True).start()

    auto = error = False
    try:
        while not quit_event.wait(0.5):
            if on.finished and pe.finished:      # both sources have handed over every row
                auto = True
                error = control.stop.is_set()    # a thread died instead of finishing
                break
    except KeyboardInterrupt:
        pass
    finally:
        out("\nAll data has been read. Finishing what is in memory and closing ..." if auto
            else "Stopping threads and finishing what is already in memory ...")
        control.shutdown(on, pe, mj)
    elapsed = time.perf_counter() - started

    out("\nSummary")
    if error:
        out("  warning: a thread stopped because of an error (see messages above)")
    out(f"  online transactions read     : {control.online_read}")
    out(f"  periodic groups extracted    : {control.groups_extracted}/{N_GROUPS}")
    out(f"  loaded into the DW           : online {control.loaded_online}, "
        f"periodic {control.loaded_periodic}")
    out(f"  shed to disk (peak)          : {control.shed_out}")
    out(f"  read back (non-peak)         : {control.shed_in}")
    out(f"  still on the shed disk       : {control.shed_backlog}")
    out(f"  total loading time           : {fmt_duration(elapsed)}")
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
    sys.stdout.flush()
    os._exit(0)      # the menu thread may still be waiting on input(); close right away


if __name__ == "__main__":
    main()
