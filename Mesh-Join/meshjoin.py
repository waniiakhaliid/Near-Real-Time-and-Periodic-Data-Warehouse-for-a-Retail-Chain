"""
meshjoin.py - MESHJOIN core (single-threaded logic; the threads come later).

Components (names as in the spec):
    StreamBuffer  - holds incoming transactions, limit 1000, online served first
    HashTable     - H, multi-map of the actual transactions in memory
    Chunk/queue   - one chunk = up to 500 transactions, oldest chunk leaves first
    disk buffers  - one customer partition + one product partition (500 tuples each)
    Master Data   - stays in MySQL, read one partition per table per iteration
"""
import threading
from collections import defaultdict, deque
from math import ceil

PARTITION_SIZE = 500
CHUNK_SIZE = 500
STREAM_BUFFER_LIMIT = 1000

CUSTOMER_COLS = ("customer_id", "gender", "age_group", "occupation", "city_category",
                 "stay_in_current_city_years", "marital_status")
PRODUCT_COLS = ("product_id", "product_name", "product_category", "supplier_id",
                "supplier_name")


class Txn:
    """One transaction (one product in one cart). Enrichment fills cust and prod."""
    __slots__ = ("transaction_id", "customer_id", "product_id", "quantity", "unit_price",
                 "event_time", "sales_mode", "processing_mode", "cust", "prod")

    def __init__(self, transaction_id, customer_id, product_id, quantity, unit_price,
                 event_time, sales_mode, processing_mode="Direct"):
        self.transaction_id = transaction_id
        self.customer_id = customer_id
        self.product_id = product_id
        self.quantity = quantity
        self.unit_price = unit_price
        self.event_time = event_time
        self.sales_mode = sales_mode
        self.processing_mode = processing_mode
        self.cust = None   # customer master tuple, set by the customer pass
        self.prod = None   # product master tuple, set by the product pass

    @property
    def complete(self):
        return self.cust is not None and self.prod is not None


class StreamBuffer:
    """Thread-safe waiting area. Shared limit across both lanes; online taken first."""

    def __init__(self, limit=STREAM_BUFFER_LIMIT):
        self.limit = limit
        self._online = deque()
        self._periodic = deque()
        self._cond = threading.Condition()

    def _size(self):
        return len(self._online) + len(self._periodic)

    def __len__(self):
        with self._cond:
            return self._size()

    def counts(self):
        with self._cond:
            return len(self._online), len(self._periodic)

    def put(self, txn, block=True, timeout=None, cap=None):
        """Add a transaction. Returns False if the buffer is full (or timed out).
        cap: a lower limit for this caller (periodic uses it to leave room for online)."""
        with self._cond:
            limit = self.limit if cap is None else min(self.limit, cap)
            if block:
                if not self._cond.wait_for(lambda: self._size() < limit, timeout):
                    return False
            elif self._size() >= limit:
                return False
            lane = self._online if txn.sales_mode == "Online" else self._periodic
            lane.append(txn)
            return True

    def take(self, n):
        """Remove up to n transactions: online first, then periodic."""
        with self._cond:
            out = []
            while len(out) < n and self._online:
                out.append(self._online.popleft())
            while len(out) < n and self._periodic:
                out.append(self._periodic.popleft())
            self._cond.notify_all()
            return out


class HashTable:
    """H: multi-map. One index per join attribute; both point at the SAME Txn objects."""

    def __init__(self):
        self.by_customer = defaultdict(list)
        self.by_product = defaultdict(list)
        self.size = 0

    def add(self, t):
        self.by_customer[t.customer_id].append(t)
        self.by_product[t.product_id].append(t)
        self.size += 1

    def remove(self, t):
        for index, key in ((self.by_customer, t.customer_id), (self.by_product, t.product_id)):
            bucket = index[key]
            bucket.remove(t)          # Txn has no __eq__, so this removes by identity
            if not bucket:
                del index[key]
        self.size -= 1


class Chunk:
    """A queue node: pointers to one chunk's transactions plus its age in iterations."""
    __slots__ = ("txns", "age")

    def __init__(self, txns):
        self.txns = txns
        self.age = 0


class DBMasterReader:
    """Reads one 500-tuple partition of a master table from MySQL per call.
    Partition k (0-based) = rows with row_id in (k*500, (k+1)*500]."""

    def __init__(self, conn, table, columns, partition_size=PARTITION_SIZE):
        self.conn = conn
        self.table = table
        self.columns = ", ".join(columns)
        self.size = partition_size
        cur = conn.cursor()
        cur.execute(f"SELECT COUNT(*) FROM {table}")
        self.n_rows = cur.fetchone()[0]
        cur.close()
        self.n_partitions = ceil(self.n_rows / partition_size)

    def read_partition(self, k):
        cur = self.conn.cursor()
        cur.execute(f"SELECT {self.columns} FROM {self.table} "
                    f"WHERE row_id > %s AND row_id <= %s ORDER BY row_id",
                    (k * self.size, (k + 1) * self.size))
        rows = cur.fetchall()
        cur.close()
        return rows


class MeshJoin:
    def __init__(self, stream_buffer, cust_reader, prod_reader, chunk_size=CHUNK_SIZE):
        self.stream_buffer = stream_buffer
        self.cust_reader = cust_reader
        self.prod_reader = prod_reader
        self.chunk_size = chunk_size
        # a chunk must meet every page of BOTH tables -> stays max(#pages) iterations
        self.cycle = max(cust_reader.n_partitions, prod_reader.n_partitions)
        self.H = HashTable()
        self.queue = deque()            # left = oldest chunk, right = newest
        self.iteration = 0
        self.unmatched = 0              # finished txns missing a master match (should be 0)
        self._c = 0                     # next customer partition
        self._p = 0                     # next product partition
        self.cust_buffer = []           # disk buffer (customer partition)
        self.prod_buffer = []           # disk buffer (product partition)

    @property
    def idle(self):
        """Nothing buffered and nothing in memory."""
        return not self.queue and len(self.stream_buffer) == 0

    def iterate(self):
        """Run one MESHJOIN iteration. Returns the transactions that finished it."""
        # 1. next partition of each master table into its disk buffer (cyclic)
        self.cust_buffer = self.cust_reader.read_partition(self._c)
        self._c = (self._c + 1) % self.cust_reader.n_partitions
        self.prod_buffer = self.prod_reader.read_partition(self._p)
        self._p = (self._p + 1) % self.prod_reader.n_partitions

        # 2. up to 500 transactions from the stream buffer -> H, one chunk -> queue
        txns = self.stream_buffer.take(self.chunk_size)
        if txns:
            for t in txns:
                self.H.add(t)
            self.queue.append(Chunk(txns))

        # 3. probe H with every master tuple in the disk buffers
        for row in self.cust_buffer:
            for t in self.H.by_customer.get(row[0], ()):
                t.cust = row
        for row in self.prod_buffer:
            for t in self.H.by_product.get(row[0], ()):
                t.prod = row

        # 4. age every chunk; the oldest leaves only after meeting all pages of both tables
        for chunk in self.queue:
            chunk.age += 1
        finished = []
        while self.queue and self.queue[0].age >= self.cycle:
            chunk = self.queue.popleft()
            for t in chunk.txns:
                self.H.remove(t)
                if t.complete:
                    finished.append(t)
                else:
                    self.unmatched += 1
        self.iteration += 1
        return finished
