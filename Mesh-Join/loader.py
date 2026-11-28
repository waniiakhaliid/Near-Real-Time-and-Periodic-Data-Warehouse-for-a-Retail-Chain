"""
loader.py - data consolidation + loading into the star schema.

Takes finished (fully enriched) transactions from MESHJOIN and, for each one:
  * computes revenue = quantity * unit_price
  * derives the store (MD5 rule, done here, outside MESHJOIN)
  * builds the time row from event_time
  * inserts any missing dimension row first, then the fact row
"""
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal

import prep

DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
STORE_BY_ID = {sid: (sid, name, city) for sid, name, city in prep.STORES}


def revenue_of(quantity, unit_price):
    """SALE = quantity * price, kept exact to 2 decimals."""
    return (Decimal(str(unit_price)) * int(quantity)).quantize(Decimal("0.01"), ROUND_HALF_UP)


def season_of(month):
    if month in (3, 4, 5):
        return "Spring"
    if month in (6, 7, 8):
        return "Summer"
    if month in (9, 10, 11):
        return "Fall"
    return "Winter"            # Dec, Jan, Feb


def time_attrs(event_time):
    """All time columns for one event_time (string 'YYYY-MM-DD HH:MM:SS' or datetime)."""
    dt = event_time if isinstance(event_time, datetime) else \
        datetime.strptime(event_time, "%Y-%m-%d %H:%M:%S")
    dow = dt.weekday()                       # Monday = 0
    return {
        "full_date": dt.date(),
        "hour_of_day": dt.hour,
        "day_of_month": dt.day,
        "month_num": dt.month,
        "quarter_num": (dt.month - 1) // 3 + 1,
        "year_num": dt.year,
        "day_of_week": DAYS[dow],
        "day_type": "Weekday" if dow < 5 else "Weekend",
        "season": season_of(dt.month),
        "half_year": 1 if dt.month <= 6 else 2,
    }


FACT_SQL = ("INSERT INTO fact_sales (transaction_id, customer_key, product_key, supplier_key, "
            "store_key, time_key, quantity, revenue, sales_mode, processing_mode) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)")


class DWLoader:
    """Use its own connection (separate from the one MESHJOIN reads Master Data with)."""

    def __init__(self, conn):
        self.conn = conn
        self._warm()

    def _warm(self):
        """Load the keys already in the dimensions (so a restart never duplicates)."""
        self._cust, self._prod, self._sup, self._store, self._time = {}, {}, {}, {}, {}
        cur = self.conn.cursor()
        for cache, sql in ((self._cust, "SELECT customer_id, customer_key FROM dim_customer"),
                           (self._prod, "SELECT product_id, product_key FROM dim_product"),
                           (self._sup, "SELECT supplier_id, supplier_key FROM dim_supplier"),
                           (self._store, "SELECT store_id, store_key FROM dim_store")):
            cur.execute(sql)
            cache.update(cur.fetchall())
        cur.execute("SELECT full_date, hour_of_day, time_key FROM dim_time")
        for d, h, k in cur.fetchall():
            self._time[(d.isoformat(), h)] = k
        cur.close()

    # ---- find-or-create: insert the dimension row first if it is missing ----------
    def _customer_key(self, cur, row):
        key = self._cust.get(row[0])
        if key is None:
            cur.execute("INSERT INTO dim_customer (customer_id, gender, age_group, occupation, "
                        "city_category, stay_in_current_city_years, marital_status) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s)", row)
            key = self._cust[row[0]] = cur.lastrowid
        return key

    def _product_key(self, cur, row):
        key = self._prod.get(row[0])
        if key is None:
            cur.execute("INSERT INTO dim_product (product_id, product_name, product_category) "
                        "VALUES (%s,%s,%s)", row[:3])
            key = self._prod[row[0]] = cur.lastrowid
        return key

    def _supplier_key(self, cur, row):
        key = self._sup.get(row[3])
        if key is None:
            cur.execute("INSERT INTO dim_supplier (supplier_id, supplier_name) VALUES (%s,%s)",
                        (row[3], row[4]))
            key = self._sup[row[3]] = cur.lastrowid
        return key

    def _store_key(self, cur, store_id):
        key = self._store.get(store_id)
        if key is None:
            cur.execute("INSERT INTO dim_store (store_id, store_name, city) VALUES (%s,%s,%s)",
                        STORE_BY_ID[store_id])
            key = self._store[store_id] = cur.lastrowid
        return key

    def _time_key(self, cur, a):
        cache_key = (a["full_date"].isoformat(), a["hour_of_day"])
        key = self._time.get(cache_key)
        if key is None:
            cur.execute("INSERT INTO dim_time (full_date, hour_of_day, day_of_month, month_num, "
                        "quarter_num, year_num, day_of_week, day_type, season, half_year) "
                        "VALUES (%(full_date)s,%(hour_of_day)s,%(day_of_month)s,%(month_num)s,"
                        "%(quarter_num)s,%(year_num)s,%(day_of_week)s,%(day_type)s,%(season)s,"
                        "%(half_year)s)", a)
            key = self._time[cache_key] = cur.lastrowid
        return key

    # ---- consolidation + load ---------------------------------------------------
    def load(self, txns, after_insert=None):
        """Load a batch of finished transactions. All-or-nothing. Returns rows inserted.
        after_insert(cur): optional extra statement run in the SAME transaction."""
        if not txns:
            return 0
        cur = self.conn.cursor()
        try:
            rows = []
            for t in txns:
                a = time_attrs(t.event_time)
                rows.append((
                    t.transaction_id,
                    self._customer_key(cur, t.cust),
                    self._product_key(cur, t.prod),
                    self._supplier_key(cur, t.prod),
                    self._store_key(cur, prep.store_id_for(t.transaction_id)),
                    self._time_key(cur, a),
                    int(t.quantity),
                    revenue_of(t.quantity, t.unit_price),
                    t.sales_mode,
                    t.processing_mode,
                ))
            cur.executemany(FACT_SQL, rows)
            if after_insert:
                after_insert(cur)
            self.conn.commit()
            return len(rows)
        except Exception:
            self.conn.rollback()
            self._warm()          # caches may hold keys of rolled-back rows
            raise
        finally:
            cur.close()

    # ---- bonus: Live results go to live_cache first ------------------------------
    def cache(self, txns):
        """Write finished ONLINE transactions to live_cache (not to the fact table)."""
        cur = self.conn.cursor()
        try:
            cur.executemany(
                "INSERT INTO live_cache (transaction_id, customer_id, gender, age_group, "
                "occupation, city_category, stay_in_current_city_years, marital_status, "
                "product_id, product_name, product_category, supplier_id, supplier_name, "
                "store_id, quantity, unit_price, event_time, sales_mode) "
                "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                [(t.transaction_id, *t.cust, *t.prod, prep.store_id_for(t.transaction_id),
                  t.quantity, t.unit_price, t.event_time, t.sales_mode) for t in txns])
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise
        finally:
            cur.close()

    def flush_cache(self, limit=2000):
        """Copy the oldest cached transactions into the DW and delete exactly those
        from live_cache, in one transaction. Returns how many were moved."""
        from meshjoin import Txn
        cur = self.conn.cursor()
        cur.execute("SELECT cache_id, transaction_id, customer_id, gender, age_group, occupation, "
                    "city_category, stay_in_current_city_years, marital_status, product_id, "
                    "product_name, product_category, supplier_id, supplier_name, quantity, "
                    "unit_price, event_time, sales_mode FROM live_cache "
                    "ORDER BY cache_id LIMIT %s", (limit,))
        rows = cur.fetchall()
        cur.close()
        if not rows:
            self.conn.commit()
            return 0
        txns = []
        for r in rows:
            t = Txn(r[1], r[2], r[9], int(r[14]), float(r[15]), r[16], r[17],
                    processing_mode="Cached")
            t.cust = (r[2], r[3], r[4], r[5], r[6], r[7], r[8])
            t.prod = (r[9], r[10], r[11], r[12], r[13])
            txns.append(t)
        first, last = rows[0][0], rows[-1][0]
        return self.load(txns, after_insert=lambda c: c.execute(
            "DELETE FROM live_cache WHERE cache_id BETWEEN %s AND %s", (first, last)))
