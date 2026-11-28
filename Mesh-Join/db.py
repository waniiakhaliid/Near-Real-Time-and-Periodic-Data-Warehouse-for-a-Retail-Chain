"""db.py - connection details prompt, connection, and SQL-script runner."""
import getpass
import re
from pathlib import Path

import mysql.connector


def prompt_credentials():
    """Ask for connection details. The password is never written anywhere."""
    host = input("Host [localhost]: ").strip() or "localhost"
    port = input("Port [3306]: ").strip() or "3306"
    database = input("Database name: ").strip()
    user = input("User name: ").strip()
    password = getpass.getpass("Password: ")
    if not re.fullmatch(r"[A-Za-z0-9_]+", database):
        raise SystemExit("Database name may contain only letters, digits and underscore.")
    return {"host": host, "port": int(port), "database": database,
            "user": user, "password": password}


def connect(creds, create_database=False):
    """Open a connection. With create_database=True, create the DB first if missing."""
    if create_database:
        boot = mysql.connector.connect(host=creds["host"], port=creds["port"],
                                       user=creds["user"], password=creds["password"])
        cur = boot.cursor()
        cur.execute(f"CREATE DATABASE IF NOT EXISTS `{creds['database']}`")
        boot.commit()
        cur.close()
        boot.close()
    return mysql.connector.connect(**creds)


def split_statements(sql_text):
    """Drop '--' comment lines, split on ';'. Fine for our scripts (no ';' inside strings)."""
    lines = [ln for ln in sql_text.splitlines() if not ln.strip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def run_script(conn, path):
    sql_text = Path(path).read_text(encoding="utf-8")
    cur = conn.cursor()
    for stmt in split_statements(sql_text):
        cur.execute(stmt)
    conn.commit()
    cur.close()
