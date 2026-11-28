"""
prep.py - cleaning, Master Data generation, online/periodic split.

Used two ways:
  * imported by the main MESHJOIN program (clean, build_*, split_*, store_id_for)
  * run as a script to write the Data folder files:
        uv run python Mesh-Join/prep.py --xlsx "Online Retail.xlsx" --out Data --downloaded 2026-11-09
"""
import argparse
import hashlib
import math
import os

import numpy as np
import pandas as pd

# ----------------------------------------------------------------------------
# Fixed lists (index 0 is the first value, as the spec requires)
# ----------------------------------------------------------------------------
GENDERS = ["Male", "Female"]
AGE_GROUPS = ["0-17", "18-25", "26-35", "36-45", "46-50", "51-55", "55+"]
OCCUPATIONS = ["Student", "Engineer", "Teacher", "Executive", "Clerk",
               "Healthcare", "Retail", "Homemaker", "Artist", "Other"]
CITY_CATEGORIES = ["A", "B", "C"]
STAY_YEARS = ["0", "1", "2", "3", "4+"]
MARITAL = ["Single", "Married"]
CATEGORIES = ["Home Decor", "Kitchen", "Stationery", "Toys", "Seasonal Gifts",
              "Bags", "Jewelry", "Garden", "Party", "Other"]
SUPPLIERS = [("SUP01", "Northwind Supplies"), ("SUP02", "Atlantic Gifts Ltd"),
             ("SUP03", "Midlands Wholesale"), ("SUP04", "Celtic Craft Co"),
             ("SUP05", "EuroPack Partners")]

# Store list: kept in memory, enriched outside MESHJOIN
STORES = [(1, "Online", "Web"),
          (2, "London Bridge", "London"),
          (3, "Manchester Arndale", "Manchester"),
          (4, "Birmingham Bullring", "Birmingham"),
          (5, "Edinburgh Princes", "Edinburgh")]

N_GROUPS = 48
PARTITION_SIZE = 500

TXN_COLS = ["transaction_id", "customer_id", "product_id", "quantity",
            "unit_price", "event_time", "sales_mode"]


# ----------------------------------------------------------------------------
# Deterministic hashing
# ----------------------------------------------------------------------------
def stable(text, n):
    """MD5(text, UTF-8) -> first 8 hex chars -> int -> modulo n."""
    return int(hashlib.md5(str(text).encode("utf-8")).hexdigest()[:8], 16) % n


def sales_mode_for(transaction_id):
    return "Online" if stable(transaction_id, 10) <= 6 else "Periodic"


def store_id_for(transaction_id):
    """Online cart -> store 1; store cart -> 2 + (MD5 number % 4)."""
    if sales_mode_for(transaction_id) == "Online":
        return 1
    return 2 + stable(transaction_id, 4)


# ----------------------------------------------------------------------------
# Step 1: read + clean
# ----------------------------------------------------------------------------
def load_raw(xlsx_path):
    df = pd.read_excel(xlsx_path, dtype={"InvoiceNo": str, "StockCode": str})
    df = df.rename(columns={
        "InvoiceNo": "transaction_id", "StockCode": "product_id",
        "Description": "product_name", "Quantity": "quantity",
        "InvoiceDate": "event_time", "UnitPrice": "unit_price",
        "CustomerID": "customer_id", "Country": "country"})
    return df


def clean(df):
    """Return (cleaned_df, count_before, count_after)."""
    df = df.copy()
    before = len(df)

    df["transaction_id"] = df["transaction_id"].astype(str).str.strip()
    df["product_id"] = df["product_id"].astype(str).str.strip()
    df["product_name"] = df["product_name"].fillna("").astype(str).str.strip()
    df["country"] = df["country"].fillna("").astype(str).str.strip()
    # Excel gives CustomerID as float (17850.0) -> plain string "17850"
    df["customer_id"] = df["customer_id"].apply(
        lambda v: None if pd.isna(v) else str(int(float(v))))

    keep = ((df["quantity"] > 0)
            & (df["unit_price"] > 0)
            & df["customer_id"].notna()
            & ~df["transaction_id"].str.startswith("C"))
    df = df[keep].reset_index(drop=True)   # file order kept: "first" = first row
    return df, before, len(df)


# ----------------------------------------------------------------------------
# Step 2: Master Data
# ----------------------------------------------------------------------------
def build_customer_master(clean_df):
    first_country = (clean_df.drop_duplicates("customer_id", keep="first")
                     .set_index("customer_id")["country"])
    rows = []
    for cid in sorted(first_country.index, key=int):
        country = first_country[cid]
        rows.append({
            "customer_id": cid,
            "gender": GENDERS[stable(cid, 2)],
            "age_group": AGE_GROUPS[stable(cid + "age", 7)],
            "occupation": OCCUPATIONS[stable(cid + "occ", 10)],
            "city_category": CITY_CATEGORIES[stable(cid + country, 3)],
            "stay_in_current_city_years": STAY_YEARS[stable(cid + "stay", 5)],
            "marital_status": MARITAL[stable(cid + "mar", 2)],
        })
    return pd.DataFrame(rows)


def build_product_master(clean_df):
    # longest Description per product_id; ties -> first seen; empty -> UNKNOWN
    longest = clean_df.groupby("product_id", sort=False)["product_name"].agg(
        lambda s: max(s, key=len))
    rows = []
    for pid in sorted(longest.index):
        sup_id, sup_name = SUPPLIERS[stable(pid, 5)]
        rows.append({
            "product_id": pid,
            "product_name": longest[pid] or "UNKNOWN",
            "product_category": CATEGORIES[stable(pid + "cat", 10)],
            "supplier_id": sup_id,
            "supplier_name": sup_name,
        })
    return pd.DataFrame(rows)


# ----------------------------------------------------------------------------
# Step 3: online / periodic split
# ----------------------------------------------------------------------------
def add_sales_mode(clean_df):
    df = clean_df.copy()
    mode_of = {t: sales_mode_for(t) for t in df["transaction_id"].unique()}
    df["sales_mode"] = df["transaction_id"].map(mode_of)
    return df


def format_for_output(df):
    out = df[TXN_COLS].copy()
    out["event_time"] = pd.to_datetime(out["event_time"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    return out


def split_online(df_with_mode):
    on = df_with_mode[df_with_mode["sales_mode"] == "Online"]
    on = on.sort_values("event_time", kind="mergesort")
    return format_for_output(on)


def split_periodic(df_with_mode):
    """Sort by event_time, cut into 48 near-equal groups (release_hour 0..47)."""
    pe = df_with_mode[df_with_mode["sales_mode"] == "Periodic"]
    pe = pe.sort_values("event_time", kind="mergesort").reset_index(drop=True)
    out = format_for_output(pe)
    out["release_hour"] = 0
    for g, idx in enumerate(np.array_split(np.arange(len(out)), N_GROUPS)):
        out.loc[idx, "release_hour"] = g
    out["released"] = 0
    return out


# ----------------------------------------------------------------------------
# CLI: write Data folder
# ----------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", required=True, help="path to Online Retail.xlsx")
    ap.add_argument("--out", default="../Data", help="output folder")
    ap.add_argument("--downloaded", default="FILL-IN", help="date you downloaded the file")
    args = ap.parse_args()
    os.makedirs(args.out, exist_ok=True)

    raw = load_raw(args.xlsx)
    cleaned, before, after = clean(raw)
    print(f"Transactions before cleaning: {before}")
    print(f"Transactions after cleaning:  {after}")

    cust = build_customer_master(cleaned)
    prod = build_product_master(cleaned)
    tagged = add_sales_mode(cleaned)
    online = split_online(tagged)
    periodic = split_periodic(tagged)

    sizes = periodic.groupby("release_hour").size()
    cust_parts = math.ceil(len(cust) / PARTITION_SIZE)
    prod_parts = math.ceil(len(prod) / PARTITION_SIZE)

    online.to_csv(os.path.join(args.out, "online_sales_stream.csv"), index=False)
    cust.to_csv(os.path.join(args.out, "customer_master_data.csv"), index=False)
    prod.to_csv(os.path.join(args.out, "product_master_data.csv"), index=False)

    lines = [
        "Source: Chen, D., Sain, S. L., and Guo, K. Online Retail. UCI Machine Learning Repository.",
        "        https://archive.ics.uci.edu/dataset/352/online+retail",
        f"Downloaded: {args.downloaded}",
        "Cleaning rules: quantity > 0, unit_price > 0, customer_id present, drop invoices starting with C.",
        f"Transactions before cleaning: {before}",
        f"Transactions after cleaning:  {after}",
        "sales_mode rule: int(MD5(transaction_id)[:8],16) % 10 -> 0..6 Online, 7..9 Periodic.",
        "store_id (periodic) = 2 + (int(MD5(transaction_id)[:8],16) % 4); online = 1.",
        f"Online transactions:   {len(online)}",
        f"Periodic transactions: {len(periodic)}",
        f"Periodic groups: {N_GROUPS}; smallest = {sizes.min()}, largest = {sizes.max()}",
        f"Customer master tuples: {len(cust)} ({cust_parts} partitions of {PARTITION_SIZE})",
        f"Product master tuples:  {len(prod)} ({prod_parts} partitions of {PARTITION_SIZE})",
    ]
    with open(os.path.join(args.out, "data_note.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
