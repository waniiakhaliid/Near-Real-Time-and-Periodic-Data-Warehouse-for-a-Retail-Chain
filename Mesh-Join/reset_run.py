"""reset_run.py - clear what a run produced; keep Master Data, staging rows and the CSV.

    uv run python Mesh-Join/reset_run.py
"""
from db import connect, prompt_credentials

TABLES = ("fact_sales", "dim_customer", "dim_product", "dim_supplier",
          "dim_store", "dim_time", "shed_table", "live_cache")


def main():
    creds = prompt_credentials()
    conn = connect(creds)
    cur = conn.cursor()
    cur.execute("SET FOREIGN_KEY_CHECKS = 0")      # the fact table references the dimensions
    for t in TABLES:
        cur.execute(f"TRUNCATE TABLE {t}")
    cur.execute("SET FOREIGN_KEY_CHECKS = 1")
    cur.execute("UPDATE periodic_sales_data SET released = 0")
    conn.commit()

    print("Reset done:")
    for t in TABLES + ("customer_master", "product_master", "periodic_sales_data"):
        cur.execute(f"SELECT COUNT(*) FROM {t}")
        print(f"  {t}: {cur.fetchone()[0]} rows")
    cur.execute("SELECT COUNT(*) FROM periodic_sales_data WHERE released = 1")
    print(f"  periodic rows still marked released: {cur.fetchone()[0]}")
    cur.close()
    conn.close()


if __name__ == "__main__":
    main()