"""
threads.py - OnlineThread, PeriodicThread, MeshJoinThread and the shared Control object.
"""
import csv
import queue
import threading
import time

from db import connect
from loader import DWLoader
from meshjoin import (CUSTOMER_COLS, PRODUCT_COLS, DBMasterReader, MeshJoin, Txn)

SLICE = 500   # periodic rows delivered / marked released per step


class Control:
    """Shared settings and counters. Commands (online/periodic/both/peak/non-peak) change it."""

    def __init__(self, peak_rate=80, nonpeak_rate=10, hour_seconds=60, arrival="non-peak",
                 periodic_cap=500, cache_enabled=True):
        self.mode = "both"              # online | periodic | both
        self.arrival = arrival          # peak | non-peak
        self.peak_rate = peak_rate
        self.nonpeak_rate = nonpeak_rate
        self.hour_seconds = hour_seconds
        self.stop = threading.Event()   # stop the producers
        self.drain = threading.Event()  # producers are done: MESHJOIN may finish and exit
        self.hour_ticks = 0             # +1 every time PeriodicThread releases a group
        self.groups_extracted = 0
        self.online_read = 0
        self.loaded_online = 0
        self.loaded_periodic = 0
        self.mj = None                  # set by MeshJoinThread (used by status)
        # load shedding
        self.periodic_cap = periodic_cap    # periodic may fill at most this much of the buffer
        self.shed_queue = queue.Queue()     # PeriodicThread -> MeshJoinThread hand-over
        self.shed_out = 0                   # periodic rows shed to disk (peak)
        self.shed_in = 0                    # shed rows read back and processed (non-peak)
        self.shed_backlog = 0               # rows waiting on the shed disk (shed_flag = 0)
        # bonus: online results are cached first, copied to the DW in slow (non-peak) periods
        self.cache_enabled = cache_enabled
        self.cached_in = 0                  # online results written to live_cache
        self.cache_backlog = 0              # rows currently in live_cache

    @property
    def rate(self):
        return self.peak_rate if self.arrival == "peak" else self.nonpeak_rate

    @property
    def shed_on_disk(self):
        """Rows still to be processed: on the shed table, or on their way to it."""
        return self.shed_backlog + self.shed_queue.qsize()

    def shutdown(self, online, periodic, meshjoin):
        """Stop producers, then let MESHJOIN finish what is already in memory."""
        self.stop.set()
        online.join()
        periodic.join()
        self.drain.set()
        meshjoin.join()


class OnlineThread(threading.Thread):
    """Reads online_sales_stream.csv and feeds the stream buffer at the current rate."""

    def __init__(self, control, buffer, csv_path, limit=None):
        super().__init__(name="OnlineThread", daemon=True)
        self.control, self.buffer, self.csv_path, self.limit = control, buffer, csv_path, limit
        self.finished = False

    def run(self):
        c = self.control
        try:
            with open(self.csv_path, newline="", encoding="utf-8") as f:
                next_t = time.monotonic()
                for row in csv.DictReader(f):
                    if self.limit is not None and c.online_read >= self.limit:
                        break
                    while c.mode == "periodic" and not c.stop.is_set():   # reader paused
                        c.stop.wait(0.1)
                        next_t = time.monotonic()
                    if c.stop.is_set():
                        return
                    txn = Txn(row["transaction_id"], row["customer_id"], row["product_id"],
                              int(row["quantity"]), float(row["unit_price"]),
                              row["event_time"], row["sales_mode"])
                    while not self.buffer.put(txn, block=True, timeout=0.2):   # back-pressure
                        if c.stop.is_set():
                            return
                    c.online_read += 1
                    next_t += 1.0 / c.rate
                    delay = next_t - time.monotonic()
                    if delay > 0:
                        c.stop.wait(delay)
                    else:
                        next_t = time.monotonic()      # behind schedule: do not burst
        except Exception as exc:
            print(f"[OnlineThread] error: {exc}")
            c.stop.set()
        finally:
            self.finished = True


class PeriodicThread(threading.Thread):
    """Once per simulated hour: extract the next group from the staging table."""

    def __init__(self, control, buffer, creds, max_groups=None):
        super().__init__(name="PeriodicThread", daemon=True)
        self.control, self.buffer, self.creds, self.max_groups = control, buffer, creds, max_groups
        self.finished = False

    @staticmethod
    def _next_group(cur):
        cur.execute("SELECT MIN(release_hour) FROM periodic_sales_data WHERE released = 0")
        return cur.fetchone()[0]

    def _deliver(self, txns):
        """Hand periodic transactions over. Returns how many were taken care of.
        Peak: take what fits under periodic_cap, shed the rest. Non-peak: wait for room."""
        c = self.control
        n = 0
        for t in txns:
            if c.arrival == "peak":
                if not self.buffer.put(t, block=False, cap=c.periodic_cap):
                    c.shed_queue.put(t)         # MeshJoinThread writes it to the shed table
            else:
                while not self.buffer.put(t, block=True, timeout=0.2, cap=c.periodic_cap):
                    if c.stop.is_set():
                        return n
            n += 1
        return n

    def _extract_group(self, conn, cur, g):
        cur.execute("SELECT row_id, transaction_id, customer_id, product_id, quantity, "
                    "unit_price, event_time, sales_mode FROM periodic_sales_data "
                    "WHERE release_hour = %s AND released = 0 ORDER BY row_id", (g,))
        rows = cur.fetchall()
        for i in range(0, len(rows), SLICE):
            part = rows[i:i + SLICE]
            txns = [Txn(r[1], r[2], r[3], int(r[4]), float(r[5]), r[6], r[7]) for r in part]
            n = self._deliver(txns)
            if n:   # flag exactly the rows that were handed over
                cur.execute("UPDATE periodic_sales_data SET released = 1 WHERE release_hour = %s "
                            "AND row_id BETWEEN %s AND %s", (g, part[0][0], part[n - 1][0]))
                conn.commit()
            if n < len(part):
                return False
        return True

    def run(self):
        c = self.control
        conn = None
        try:
            conn = connect(self.creds)
            cur = conn.cursor()
            sent, next_time = 0, time.monotonic()      # first group may go straight away
            g = self._next_group(cur)
            while g is not None and not c.stop.is_set() \
                    and (self.max_groups is None or sent < self.max_groups):
                if c.mode == "online":                  # periodic extraction paused
                    c.stop.wait(0.1)
                    continue
                now = time.monotonic()
                if now < next_time:
                    c.stop.wait(min(0.2, next_time - now))
                    continue
                ok = self._extract_group(conn, cur, g)
                c.hour_ticks += 1
                if not ok:
                    break
                c.groups_extracted += 1
                sent += 1
                next_time = now + c.hour_seconds
                conn.commit()                           # fresh view for the next MIN()
                g = self._next_group(cur)
        except Exception as exc:
            print(f"[PeriodicThread] error: {exc}")
            c.stop.set()
        finally:
            self.finished = True
            if conn:
                conn.close()


class MeshJoinThread(threading.Thread):
    """Runs MESHJOIN and loads finished transactions into the DW."""

    def __init__(self, control, buffer, creds):
        super().__init__(name="MeshJoinThread", daemon=True)
        self.control, self.buffer, self.creds = control, buffer, creds
        self.online_thread = None       # set by the starter, used to detect "all done"
        self.periodic_thread = None
        self._pending = []              # finished periodic transactions waiting for the hour
        self._seen_tick = 0

    def _load_online(self, txns):
        c = self.control
        if c.cache_enabled:                 # bonus: cache first, the DW gets it later
            if txns:
                self.loader.cache(txns)
                c.cached_in += len(txns)
                c.cache_backlog += len(txns)
        else:
            c.loaded_online += self.loader.load(txns)

    def _flush_cache(self, everything=False):
        """Slow period (non-peak): copy cached online results into the DW.
        everything=True (shutdown) copies all of them regardless of the mode."""
        c = self.control
        if not c.cache_enabled or c.cache_backlog <= 0:
            return
        if not everything and c.arrival != "non-peak":
            return
        while c.cache_backlog > 0:
            n = self.loader.flush_cache()
            if n == 0:
                c.cache_backlog = 0
                break
            c.cache_backlog -= n
            c.loaded_online += n
            if not everything:
                break

    def _flush_periodic(self):
        if self._pending:
            self.control.loaded_periodic += self.loader.load(self._pending)
            self._pending = []

    def _route(self, done):
        online = [t for t in done if t.sales_mode == "Online"]
        self._pending.extend(t for t in done if t.sales_mode != "Online")
        self._load_online(online)

    # ---- load shedding module -------------------------------------------------
    def _shed_write(self):
        """Write the periodic rows PeriodicThread could not fit to the shed table."""
        c, q = self.control, self.control.shed_queue
        batch = []
        while len(batch) < 2000:
            try:
                batch.append(q.get_nowait())
            except queue.Empty:
                break
        if not batch:
            return
        cur = self.shed_conn.cursor()
        try:
            cur.executemany(
                "INSERT INTO shed_table (transaction_id, customer_id, product_id, quantity, "
                "unit_price, event_time, sales_mode, shed_flag) VALUES (%s,%s,%s,%s,%s,%s,%s,0)",
                [(t.transaction_id, t.customer_id, t.product_id, t.quantity, t.unit_price,
                  t.event_time, t.sales_mode) for t in batch])
            self.shed_conn.commit()
        except Exception:
            self.shed_conn.rollback()
            raise
        finally:
            cur.close()
        c.shed_out += len(batch)
        c.shed_backlog += len(batch)

    def _read_back(self, force=False):
        """Non-peak only: when the buffer has room, take shed rows back (oldest first).
        force=True (shutdown): ignore the arrival mode and use the whole buffer."""
        c = self.control
        if c.shed_backlog <= 0:
            return
        if not force and (c.arrival != "non-peak" or c.mode == "online"):
            return
        cap = self.buffer.limit if force else c.periodic_cap
        room = min(SLICE, cap - len(self.buffer))
        if room <= 0:
            return
        cur = self.shed_conn.cursor()
        cur.execute("SELECT shed_id, transaction_id, customer_id, product_id, quantity, "
                    "unit_price, event_time, sales_mode FROM shed_table "
                    "WHERE shed_flag = 0 ORDER BY shed_id LIMIT %s", (room,))
        rows = cur.fetchall()
        n = 0
        for r in rows:
            t = Txn(r[1], r[2], r[3], int(r[4]), float(r[5]), r[6], r[7],
                    processing_mode="Shed")
            if not self.buffer.put(t, block=False, cap=cap):
                break
            n += 1
        if n:                       # flag exactly the rows that were handed over
            cur.execute("UPDATE shed_table SET shed_flag = 1 WHERE shed_flag = 0 "
                        "AND shed_id BETWEEN %s AND %s", (rows[0][0], rows[n - 1][0]))
            c.shed_in += n
            c.shed_backlog -= n
        self.shed_conn.commit()
        cur.close()

    def _maybe_flush(self):
        """Periodic results load once per simulated hour (and when the last group is done)."""
        c = self.control
        last_group_done = self.periodic_thread is not None and self.periodic_thread.finished \
            and self.mj.idle
        if c.hour_ticks != self._seen_tick or last_group_done:
            self._seen_tick = c.hour_ticks
            self._flush_periodic()

    def run(self):
        c = self.control
        join_conn = load_conn = self.shed_conn = None
        try:
            join_conn = connect(self.creds)
            load_conn = connect(self.creds)
            self.shed_conn = connect(self.creds)
            self.loader = DWLoader(load_conn)
            cur = self.shed_conn.cursor()
            cur.execute("SELECT COUNT(*) FROM shed_table WHERE shed_flag = 0")
            c.shed_backlog = cur.fetchone()[0]      # rows left on disk by an earlier run
            self.shed_conn.commit()
            cur.execute("SELECT COUNT(*) FROM live_cache")
            c.cache_backlog = cur.fetchone()[0]     # cached rows left by an earlier run
            self.shed_conn.commit()
            cur.close()
            self.mj = c.mj = MeshJoin(
                self.buffer,
                DBMasterReader(join_conn, "customer_master", CUSTOMER_COLS),
                DBMasterReader(join_conn, "product_master", PRODUCT_COLS))
            while not c.drain.is_set():
                self._shed_write()
                self._read_back()
                self._flush_cache()
                if self.mj.idle:
                    self._maybe_flush()
                    c.drain.wait(0.01)
                else:
                    self._route(self.mj.iterate())
                    self._maybe_flush()
            while not c.shed_queue.empty():  # nothing handed over may be lost
                self._shed_write()
            # shutdown: bring back everything still on the shed disk, then finish it
            while c.shed_backlog > 0:
                self._read_back(force=True)
                self._route(self.mj.iterate())
            while not self.mj.idle:          # finish everything already accepted
                self._route(self.mj.iterate())
            self._flush_periodic()
            self._flush_cache(everything=True)      # the DW must be complete at exit
        except Exception as exc:
            print(f"[MeshJoinThread] error: {exc}")
            c.stop.set()
        finally:
            for conn in (join_conn, load_conn, self.shed_conn):
                if conn:
                    conn.close()
