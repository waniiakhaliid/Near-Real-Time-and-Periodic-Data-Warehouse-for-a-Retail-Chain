# Near-Real-Time and Periodic Data Warehouse for a Retail Chain

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8.0.12%2B-4479A1?logo=mysql&logoColor=white)
![Course](https://img.shields.io/badge/FAST--NUCES-DS3003%20%26%20DS3004-blue)

A MySQL star-schema data warehouse fed by a Python pipeline that implements the **MESHJOIN**
stream-relation join. Online sales are loaded in near real time; store sales are extracted once
per simulated hour. Twenty OLAP queries then analyse shopping behaviour.

*Course project for Data Warehousing & Business Intelligence (DS3003 & DS3004), Fall 2026,
FAST-NUCES. Author: Wania Khalid (24i2608).*

---

## Table of contents

1. [The problem](#1-the-problem)
2. [How it works](#2-how-it-works)
3. [Results](#3-results)
4. [Project structure](#4-project-structure)
5. [Requirements](#5-requirements)
6. [Quick start](#6-quick-start)
7. [Runtime commands and options](#7-runtime-commands-and-options)
8. [OLAP queries](#8-olap-queries)
9. [Optional checks](#9-optional-checks)
10. [Design notes](#10-design-notes)
11. [Dataset and citation](#11-dataset-and-citation)

---

## 1. The problem

A retail chain sells on its website and in four physical stores, but only one transaction file
is available and there is no Master Data.

* **Online sales** must reach the warehouse soon after they happen (a stream).
* **Store sales** are extracted from the operational sources once an hour and loaded in groups.
* Every transaction is incomplete (no gender, age, category, supplier, store) and must be
  **enriched from Master Data on disk** without one random disk lookup per transaction and
  without waiting for a full hour to close.
* When the stream is too fast, **online data has priority** and periodic data may be shed to
  disk and processed later.

## 2. How it works

![Pipeline diagram](assets/pipeline_diagram.png)

| Stage | What happens |
|---|---|
| **Clean** | Keep rows with quantity > 0, unit price > 0 and a customer id; drop cancellations (invoice starts with `C`). 541,909 rows become 397,884. |
| **Split** | `int(MD5(invoice)[:8], 16) % 10`: 0 to 6 is online, 7 to 9 is a store cart. Every row of a cart gets the same mode. Stores 2 to 5 use `2 + (same number % 4)`; online uses store 1. |
| **Master Data** | Gender, age group, occupation, city category, years in city, marital status, product category and supplier are generated deterministically from MD5 of the ids. No random numbers. |
| **MESHJOIN** | Each iteration reads one 500-tuple customer partition and one product partition from MySQL, moves up to 500 stream transactions into the hash table as one chunk, probes both partitions, and releases a chunk only after it has met every partition of both tables. |
| **Priority and shedding** | Online first, then periodic, then shed. In peak mode periodic rows may use at most 500 of the 1,000 buffer slots; the rest go to `shed_table` and are read back in non-peak mode. |
| **Bonus** | Online results are written to `live_cache` first and copied into the DW (and deleted from the cache in the same transaction) in non-peak mode. |

## 3. Results

Full run with the project settings (80 / 10 transactions per second, 60-second simulated hour):

| Measure | Value |
|---|---|
| Transactions before / after cleaning | 541,909 / 397,884 |
| Online / periodic split | 278,740 (70.05%) / 119,144 (29.95%) |
| Periodic groups | 48 (forty of 2,482 and eight of 2,483 rows) |
| Master Data partitions | customer 9, product 8 (500 tuples each) |
| MESHJOIN speed in isolation | about 43,000 transactions per second (3,000-row test) |
| Unmatched transactions | 0 |
| Shed to disk (peak) / read back (non-peak) / left on disk | 108 / 108 / 0 |
| Loaded by processing mode | Online Cached 278,740, Periodic Direct 119,036, Periodic Shed 108 |
| Total loading time | 01:04:05 |

## 4. Project structure

```
.
├── Create-DW/
│   └── create_dw.sql              star schema (drops any old copy first)
├── Mesh-Join/
│   ├── prep.py                    cleaning, Master Data, online/periodic split
│   ├── setup_db.py                creates the DB and tables, loads Master Data and staging
│   ├── db.py                      connection prompt and SQL-script runner
│   ├── meshjoin.py                stream buffer, hash table H, queue, disk buffers
│   ├── loader.py                  consolidation and loading (and cache copy)
│   ├── threads.py                 OnlineThread, PeriodicThread, MeshJoinThread
│   ├── main.py                    startup, threads, commands
│   ├── create_working_tables.sql  Master Data, staging, shed table, live_cache
│   └── test_*.py                  optional checks
├── Queries-DW/
│   └── queries.sql                Q1 to Q20 and the view STORE_QUARTERLY_SALES
├── Data/
│   ├── online_sales_stream.csv
│   ├── customer_master_data.csv
│   ├── product_master_data.csv
│   └── data_note.txt
├── Project-Report/
└── ReadMe/
```

The raw `Online Retail.xlsx` is **not** included; download it from the link in
[section 11](#11-dataset-and-citation).

## 5. Requirements

* Python 3.10 or newer and [uv](https://docs.astral.sh/uv/) (plain `pip` also works)
* MySQL **8.0.12 or newer** (the queries use window functions, CTEs and `WITH ROLLUP`)
* A MySQL account that may create a database (for example `root`)

```bash
uv init            # once, if there is no pyproject.toml
uv add pandas numpy openpyxl mysql-connector-python
```

## 6. Quick start

Run every command from the project folder (the one that contains `Mesh-Join`).

**Step 1. Prepare the data.** Put `Online Retail.xlsx` in the project folder, then:

```bash
uv run python Mesh-Join/prep.py --xlsx "Online Retail.xlsx" --out Data --downloaded 2026-11-09
```

This cleans the file (program-driven, nothing edited by hand), prints the counts before and
after cleaning, and writes the files in `Data/`. `--downloaded` only sets the date in the note.

**Step 2. Create the database and load the working data.**

```bash
uv run python Mesh-Join/setup_db.py
```

You are prompted for host (default `localhost`), port (default `3306`), database name (for
example `retail_dw`), user, password (typed hidden, never stored) and the path of
`Online Retail.xlsx`. The script creates the database, runs `Create-DW/create_dw.sql` and
`create_working_tables.sql`, then loads the Master Data and the 48 periodic groups. It is safe
to re-run; it rebuilds everything. To create only the star schema, run `create_dw.sql` on its
own in MySQL.

**Step 3. Start the program.**

```bash
uv run python Mesh-Join/main.py
```

Enter the connection details and the online file path (press Enter for
`Data/online_sales_stream.csv`). The program prints the stream arrival mode, both speeds, the
length of one simulated hour and the buffer limit, starts the three threads, and shows a `>`
prompt for [commands](#7-runtime-commands-and-options).

A complete run needs at least 48 minutes (48 groups at one per 60-second hour). For a quick
demonstration use a shorter hour:

```bash
uv run python Mesh-Join/main.py --hour-seconds 5 --peak-rate 200
```

**Step 4. Run the queries** once the run has finished (after `quit`):

```bash
mysql -u root -p retail_dw < Queries-DW/queries.sql
```

or open `Queries-DW/queries.sql` in MySQL Workbench after `USE retail_dw;`.

### Which load is used for online results

**The bonus is implemented.** Online results go to `live_cache` first and are copied into the
fact table in non-peak mode. Periodic results are never cached; they load on the hour.
Anything still cached at `quit` is copied before the program exits. Start with `--no-cache`
to insert online results directly into the fact table instead.

## 7. Runtime commands and options

**Commands** (typed at the `>` prompt while the program runs):

| Command | Effect |
|---|---|
| `online` | online form only; periodic groups are not extracted |
| `periodic` | periodic groups only; the stream reader is paused |
| `both` | both forms; online transactions are taken first |
| `peak` | fast speed; periodic transactions that do not fit are shed to disk |
| `non-peak` | slow speed; shed transactions are processed; cached online results are copied to the DW |
| `status` | mode, speed, buffer count, transactions in H, rows on the shed disk, rows in the cache, counters |
| `rate peak N` / `rate non-peak N` | change a stream speed while running |
| `quit` | stops the threads, finishes what is in memory, prints a summary and closes |

On `quit` the summary lists online transactions read, periodic groups extracted, rows loaded,
rows shed (peak), rows read back (non-peak) and rows still on the shed disk.

**Options** (all optional):

| Option | Default | Meaning |
|---|---|---|
| `--peak-rate N` | 80 | online transactions per second in peak mode |
| `--nonpeak-rate N` | 10 | online transactions per second in non-peak mode |
| `--arrival peak\|non-peak` | non-peak | mode at startup |
| `--hour-seconds N` | 60 | real seconds that make one simulated hour |
| `--periodic-cap N` | 500 | most buffer slots periodic transactions may use |
| `--no-cache` | off | skip the bonus; insert online results directly |

## 8. OLAP queries

`Queries-DW/queries.sql` holds Q1 to Q20. All use the `revenue` stored on the fact table.

| Query | Topic | OLAP operation |
|---|---|---|
| Q1, Q11 | Top 5 products by revenue, weekday vs weekend, by month | slice, dice, drill-down |
| Q2, Q4 | Purchases by gender and age group (city category, quarterly trend) | dice, drill-down |
| Q3, Q5 | Category sales by occupation; top 5 occupations per category | dice, ranking |
| Q6 | City category and marital status, latest six months, monthly | slice, drill-down |
| Q7 | Average purchase by stay duration and gender | dice |
| Q8 | City categories ranked by revenue inside each category | ranking |
| Q9, Q12 | Monthly growth by category; quarterly growth by store | drill-down with `LAG` |
| Q10 | Weekend vs weekday sales by age group | slice, pivot |
| Q13 | Supplier contribution by store, supplier, product name | drill-down, share of total |
| Q14, Q18 | Seasonal sales per product; the two halves of the year | pivot |
| Q15 | Monthly revenue volatility per store and supplier | `LAG` |
| Q16 | Top 5 product pairs in the same cart (distinct carts) | self-join |
| Q17 | Yearly revenue by store, supplier, product | `ROLLUP` |
| Q19 | Days when a product's revenue exceeds twice its daily average | window average |
| Q20 | View `STORE_QUARTERLY_SALES` plus snapshot table `mv_store_quarterly_sales` | view |

**Dates assumed** (also written at the top of the script): loaded dates are 2010-12-01 to
2011-12-09; "the loaded year" is 2011; "the latest six months" is computed from the data (July
to December 2011). Growth and volatility are `(current - previous) / previous * 100`, and the
first period is `NULL`. MySQL has no materialized view, so Q20 adds a snapshot table that is
refreshed by re-running two statements.

## 9. Optional checks

Each test prompts for the connection details and the path of `Data/online_sales_stream.csv`:

```bash
uv run python Mesh-Join/test_meshjoin.py     # MESHJOIN only (no writes)
uv run python Mesh-Join/test_loader.py       # MESHJOIN + loading
uv run python Mesh-Join/test_threads.py      # the three threads
uv run python Mesh-Join/test_shedding.py     # priority and load shedding
uv run python Mesh-Join/test_cache.py        # the bonus (cache first)
```

> All tests except `test_meshjoin.py` **add rows to the warehouse**. Run `setup_db.py` again
> before the real run.

## 10. Design notes

* **Star schema.** One fact table (`fact_sales`, grain: one product in one cart) and five
  dimensions (customer, product, supplier, store, time at hour grain), each with an
  auto-increment surrogate key and the original id kept as a unique column.
* **Why shedding uses the buffer fill level.** MESHJOIN processed about 43,000 transactions per
  second against a peak stream of 80, so it never was the bottleneck. "Cannot cope" is therefore
  defined by the stream buffer: periodic rows may fill at most half of it.
* **Nothing is lost.** Every periodic transaction is in the buffer, on its way to the shed
  table, on the shed disk, or already in the DW. Each batch loads in one database transaction,
  and the cache copy and delete happen together.
* **Known limitations of MESHJOIN** observed here: every tuple waits for a full cycle of the
  Master Data (9 iterations), partitions are read even when no transaction needs them, and the
  fixed buffer sizes cannot adapt to bursts (load shedding had to be added outside the algorithm).

## 11. Dataset and citation

Online and periodic sales both come from one file. The Master Data is generated by rules from
the cleaned ids; no random numbers are used.

Chen, D., Sain, S. L., and Guo, K. *Online Retail*. UCI Machine Learning Repository.
https://archive.ics.uci.edu/dataset/352/online+retail
(file `Online Retail.xlsx`, downloaded on 2026-11-09).

Polyzotis, N., Skiadopoulos, S., Vassiliadis, P., Simitsis, A., and Frantzell, N.-E.
*Meshing Streaming Updates with Persistent Data in an Active Data Warehouse.* IEEE Transactions
on Knowledge and Data Engineering, 20(7), 2008.# Near-Real-Time and Periodic Data Warehouse for a Retail Chain

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?logo=python&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8.0.12%2B-4479A1?logo=mysql&logoColor=white)
![Course](https://img.shields.io/badge/FAST--NUCES-DS3003%20%26%20DS3004-blue)

A MySQL star-schema data warehouse fed by a Python pipeline that implements the **MESHJOIN**
stream-relation join. Online sales are loaded in near real time; store sales are extracted once
per simulated hour. Twenty OLAP queries then analyse shopping behaviour.

*Course project for Data Warehousing & Business Intelligence (DS3003 & DS3004), Fall 2026,
FAST-NUCES. Author: Wania Khalid (24i2608).*

---

## Table of contents

1. [The problem](#1-the-problem)
2. [How it works](#2-how-it-works)
3. [Results](#3-results)
4. [Project structure](#4-project-structure)
5. [Requirements](#5-requirements)
6. [Quick start](#6-quick-start)
7. [Runtime commands and options](#7-runtime-commands-and-options)
8. [OLAP queries](#8-olap-queries)
9. [Optional checks](#9-optional-checks)
10. [Design notes](#10-design-notes)
11. [Dataset and citation](#11-dataset-and-citation)

---

## 1. The problem

A retail chain sells on its website and in four physical stores, but only one transaction file
is available and there is no Master Data.

* **Online sales** must reach the warehouse soon after they happen (a stream).
* **Store sales** are extracted from the operational sources once an hour and loaded in groups.
* Every transaction is incomplete (no gender, age, category, supplier, store) and must be
  **enriched from Master Data on disk** without one random disk lookup per transaction and
  without waiting for a full hour to close.
* When the stream is too fast, **online data has priority** and periodic data may be shed to
  disk and processed later.

## 2. How it works

```
Online Retail.xlsx --> clean --> split by MD5 rule on the invoice number
                                   |                          |
                        online (~70%)                  periodic (~30%)
                                   |                          |
                online_sales_stream.csv        staging table, 48 groups
                                   |                          |
                         OnlineThread               PeriodicThread (1 group / simulated hour)
                                   \                          /
                                    stream buffer (limit 1,000, online lane first)
                                                |
                                  MeshJoinThread: MESHJOIN
                          hash table H + queue + 500-tuple disk buffers
                          (customer table, product table; store added outside)
                                                |
                          consolidation: revenue = quantity x price
                                                |
                      live_cache (online, bonus)  /  direct (periodic)
                                                |
                                       star schema in MySQL
```

| Stage | What happens |
|---|---|
| **Clean** | Keep rows with quantity > 0, unit price > 0 and a customer id; drop cancellations (invoice starts with `C`). 541,909 rows become 397,884. |
| **Split** | `int(MD5(invoice)[:8], 16) % 10`: 0 to 6 is online, 7 to 9 is a store cart. Every row of a cart gets the same mode. Stores 2 to 5 use `2 + (same number % 4)`; online uses store 1. |
| **Master Data** | Gender, age group, occupation, city category, years in city, marital status, product category and supplier are generated deterministically from MD5 of the ids. No random numbers. |
| **MESHJOIN** | Each iteration reads one 500-tuple customer partition and one product partition from MySQL, moves up to 500 stream transactions into the hash table as one chunk, probes both partitions, and releases a chunk only after it has met every partition of both tables. |
| **Priority and shedding** | Online first, then periodic, then shed. In peak mode periodic rows may use at most 500 of the 1,000 buffer slots; the rest go to `shed_table` and are read back in non-peak mode. |
| **Bonus** | Online results are written to `live_cache` first and copied into the DW (and deleted from the cache in the same transaction) in non-peak mode. |

## 3. Results

Full run with the project settings (80 / 10 transactions per second, 60-second simulated hour):

| Measure | Value |
|---|---|
| Transactions before / after cleaning | 541,909 / 397,884 |
| Online / periodic split | 278,740 (70.05%) / 119,144 (29.95%) |
| Periodic groups | 48 (forty of 2,482 and eight of 2,483 rows) |
| Master Data partitions | customer 9, product 8 (500 tuples each) |
| MESHJOIN speed in isolation | about 43,000 transactions per second (3,000-row test) |
| Unmatched transactions | 0 |
| Shed to disk (peak) / read back (non-peak) / left on disk | 108 / 108 / 0 |
| Loaded by processing mode | Online Cached 278,740, Periodic Direct 119,036, Periodic Shed 108 |
| Total loading time | 01:04:05 |

## 4. Project structure

```
.
├── Create-DW/
│   └── create_dw.sql              star schema (drops any old copy first)
├── Mesh-Join/
│   ├── prep.py                    cleaning, Master Data, online/periodic split
│   ├── setup_db.py                creates the DB and tables, loads Master Data and staging
│   ├── db.py                      connection prompt and SQL-script runner
│   ├── meshjoin.py                stream buffer, hash table H, queue, disk buffers
│   ├── loader.py                  consolidation and loading (and cache copy)
│   ├── threads.py                 OnlineThread, PeriodicThread, MeshJoinThread
│   ├── main.py                    startup, threads, commands
│   ├── create_working_tables.sql  Master Data, staging, shed table, live_cache
│   └── test_*.py                  optional checks
├── Queries-DW/
│   └── queries.sql                Q1 to Q20 and the view STORE_QUARTERLY_SALES
├── Data/
│   ├── online_sales_stream.csv
│   ├── customer_master_data.csv
│   ├── product_master_data.csv
│   └── data_note.txt
├── Project-Report/
└── ReadMe/
```

The raw `Online Retail.xlsx` is **not** included; download it from the link in
[section 11](#11-dataset-and-citation).

## 5. Requirements

* Python 3.10 or newer and [uv](https://docs.astral.sh/uv/) (plain `pip` also works)
* MySQL **8.0.12 or newer** (the queries use window functions, CTEs and `WITH ROLLUP`)
* A MySQL account that may create a database (for example `root`)

```bash
uv init            # once, if there is no pyproject.toml
uv add pandas numpy openpyxl mysql-connector-python
```

## 6. Quick start

Run every command from the project folder (the one that contains `Mesh-Join`).

**Step 1. Prepare the data.** Put `Online Retail.xlsx` in the project folder, then:

```bash
uv run python Mesh-Join/prep.py --xlsx "Online Retail.xlsx" --out Data --downloaded 2026-11-09
```

This cleans the file (program-driven, nothing edited by hand), prints the counts before and
after cleaning, and writes the files in `Data/`. `--downloaded` only sets the date in the note.

**Step 2. Create the database and load the working data.**

```bash
uv run python Mesh-Join/setup_db.py
```

You are prompted for host (default `localhost`), port (default `3306`), database name (for
example `retail_dw`), user, password (typed hidden, never stored) and the path of
`Online Retail.xlsx`. The script creates the database, runs `Create-DW/create_dw.sql` and
`create_working_tables.sql`, then loads the Master Data and the 48 periodic groups. It is safe
to re-run; it rebuilds everything. To create only the star schema, run `create_dw.sql` on its
own in MySQL.

**Step 3. Start the program.**

```bash
uv run python Mesh-Join/main.py
```

Enter the connection details and the online file path (press Enter for
`Data/online_sales_stream.csv`). The program prints the stream arrival mode, both speeds, the
length of one simulated hour and the buffer limit, starts the three threads, and shows a `>`
prompt for [commands](#7-runtime-commands-and-options).

A complete run needs at least 48 minutes (48 groups at one per 60-second hour). For a quick
demonstration use a shorter hour:

```bash
uv run python Mesh-Join/main.py --hour-seconds 5 --peak-rate 200
```

**Step 4. Run the queries** once the run has finished (after `quit`):

```bash
mysql -u root -p retail_dw < Queries-DW/queries.sql
```

or open `Queries-DW/queries.sql` in MySQL Workbench after `USE retail_dw;`.

### Which load is used for online results

**The bonus is implemented.** Online results go to `live_cache` first and are copied into the
fact table in non-peak mode. Periodic results are never cached; they load on the hour.
Anything still cached at `quit` is copied before the program exits. Start with `--no-cache`
to insert online results directly into the fact table instead.

## 7. Runtime commands and options

**Commands** (typed at the `>` prompt while the program runs):

| Command | Effect |
|---|---|
| `online` | online form only; periodic groups are not extracted |
| `periodic` | periodic groups only; the stream reader is paused |
| `both` | both forms; online transactions are taken first |
| `peak` | fast speed; periodic transactions that do not fit are shed to disk |
| `non-peak` | slow speed; shed transactions are processed; cached online results are copied to the DW |
| `status` | mode, speed, buffer count, transactions in H, rows on the shed disk, rows in the cache, counters |
| `rate peak N` / `rate non-peak N` | change a stream speed while running |
| `quit` | stops the threads, finishes what is in memory, prints a summary and closes |

On `quit` the summary lists online transactions read, periodic groups extracted, rows loaded,
rows shed (peak), rows read back (non-peak) and rows still on the shed disk.

**Options** (all optional):

| Option | Default | Meaning |
|---|---|---|
| `--peak-rate N` | 80 | online transactions per second in peak mode |
| `--nonpeak-rate N` | 10 | online transactions per second in non-peak mode |
| `--arrival peak\|non-peak` | non-peak | mode at startup |
| `--hour-seconds N` | 60 | real seconds that make one simulated hour |
| `--periodic-cap N` | 500 | most buffer slots periodic transactions may use |
| `--no-cache` | off | skip the bonus; insert online results directly |

## 8. OLAP queries

`Queries-DW/queries.sql` holds Q1 to Q20. All use the `revenue` stored on the fact table.

| Query | Topic | OLAP operation |
|---|---|---|
| Q1, Q11 | Top 5 products by revenue, weekday vs weekend, by month | slice, dice, drill-down |
| Q2, Q4 | Purchases by gender and age group (city category, quarterly trend) | dice, drill-down |
| Q3, Q5 | Category sales by occupation; top 5 occupations per category | dice, ranking |
| Q6 | City category and marital status, latest six months, monthly | slice, drill-down |
| Q7 | Average purchase by stay duration and gender | dice |
| Q8 | City categories ranked by revenue inside each category | ranking |
| Q9, Q12 | Monthly growth by category; quarterly growth by store | drill-down with `LAG` |
| Q10 | Weekend vs weekday sales by age group | slice, pivot |
| Q13 | Supplier contribution by store, supplier, product name | drill-down, share of total |
| Q14, Q18 | Seasonal sales per product; the two halves of the year | pivot |
| Q15 | Monthly revenue volatility per store and supplier | `LAG` |
| Q16 | Top 5 product pairs in the same cart (distinct carts) | self-join |
| Q17 | Yearly revenue by store, supplier, product | `ROLLUP` |
| Q19 | Days when a product's revenue exceeds twice its daily average | window average |
| Q20 | View `STORE_QUARTERLY_SALES` plus snapshot table `mv_store_quarterly_sales` | view |

**Dates assumed** (also written at the top of the script): loaded dates are 2010-12-01 to
2011-12-09; "the loaded year" is 2011; "the latest six months" is computed from the data (July
to December 2011). Growth and volatility are `(current - previous) / previous * 100`, and the
first period is `NULL`. MySQL has no materialized view, so Q20 adds a snapshot table that is
refreshed by re-running two statements.

## 9. Optional checks

Each test prompts for the connection details and the path of `Data/online_sales_stream.csv`:

```bash
uv run python Mesh-Join/test_meshjoin.py     # MESHJOIN only (no writes)
uv run python Mesh-Join/test_loader.py       # MESHJOIN + loading
uv run python Mesh-Join/test_threads.py      # the three threads
uv run python Mesh-Join/test_shedding.py     # priority and load shedding
uv run python Mesh-Join/test_cache.py        # the bonus (cache first)
```

> All tests except `test_meshjoin.py` **add rows to the warehouse**. Run `setup_db.py` again
> before the real run.

## 10. Design notes

* **Star schema.** One fact table (`fact_sales`, grain: one product in one cart) and five
  dimensions (customer, product, supplier, store, time at hour grain), each with an
  auto-increment surrogate key and the original id kept as a unique column.
* **Why shedding uses the buffer fill level.** MESHJOIN processed about 43,000 transactions per
  second against a peak stream of 80, so it never was the bottleneck. "Cannot cope" is therefore
  defined by the stream buffer: periodic rows may fill at most half of it.
* **Nothing is lost.** Every periodic transaction is in the buffer, on its way to the shed
  table, on the shed disk, or already in the DW. Each batch loads in one database transaction,
  and the cache copy and delete happen together.
* **Known limitations of MESHJOIN** observed here: every tuple waits for a full cycle of the
  Master Data (9 iterations), partitions are read even when no transaction needs them, and the
  fixed buffer sizes cannot adapt to bursts (load shedding had to be added outside the algorithm).

## 11. Dataset and citation

Online and periodic sales both come from one file. The Master Data is generated by rules from
the cleaned ids; no random numbers are used.

Chen, D., Sain, S. L., and Guo, K. *Online Retail*. UCI Machine Learning Repository.
https://archive.ics.uci.edu/dataset/352/online+retail
(file `Online Retail.xlsx`, downloaded on 2026-11-09).

Polyzotis, N., Skiadopoulos, S., Vassiliadis, P., Simitsis, A., and Frantzell, N.-E.
*Meshing Streaming Updates with Persistent Data in an Active Data Warehouse.* IEEE Transactions
on Knowledge and Data Engineering, 20(7), 2008.