#!/usr/bin/env python3
"""
Load one month of HDB resale data into Snowflake via S3.

    python load_to_snowflake.py --month 2024-01             # dry run (default)
    python load_to_snowflake.py --month 2024-01 --execute   # really do it
    python load_to_snowflake.py --setup --execute           # one-time objects

Run extract_hdb_resale.py first, this picks up its parquet + manifest.

Steps for a month:
  1. upload part-0.parquet to s3://<bucket>/<prefix>/partition_month=<month>/
  2. RAW:  delete the month, COPY INTO from the stage
  3. CORE: delete the month + insert from RAW, in one transaction
  4. check CORE row count == rows in the manifest

DRY RUN IS THE DEFAULT. Without --execute nothing is uploaded and nothing
connects: it prints every step and the exact SQL. All account, bucket and role
names are placeholders (see .env.example). I have not run this against a live
Snowflake account, the tests use a fake connection.
"""

import argparse
import json
import logging
import os
import re
import sys
from pathlib import Path

from extract_hdb_resale import output_path, valid_month

log = logging.getLogger("hdb_load")
SQL_DIR = Path(__file__).parent / "sql"

# Placeholder defaults so the dry run works on a laptop with nothing configured.
# Override any of these with environment variables.
DEFAULTS = {
    "SNOWFLAKE_ACCOUNT": "xy12345.ap-southeast-1",          # fake
    "SNOWFLAKE_USER": "HDB_LOADER",                         # fake
    "SNOWFLAKE_ROLE": "HDB_LOADER_ROLE",                    # fake
    "SNOWFLAKE_WAREHOUSE": "HDB_LOAD_WH",                   # fake
    "SNOWFLAKE_DATABASE": "HDB_DEMO_DB",                    # fake
    "SNOWFLAKE_STORAGE_INTEGRATION": "HDB_S3_INT",          # fake
    "S3_BUCKET": "acme-demo-data-lake",                     # fake
    "S3_PREFIX": "raw/hdb_resale",                          # fake
    "AWS_ROLE_ARN": "arn:aws:iam::123456789012:role/snowflake-hdb-loader",  # fake
}
# SNOWFLAKE_PASSWORD is never defaulted. Production should use key-pair auth or
# SSO and a secrets manager, not a password in an env var.

IDENT = re.compile(r"^[A-Za-z0-9_]+$")           # warehouse, db, role, integration
PATHLIKE = re.compile(r"^[A-Za-z0-9_./:\-]+$")   # bucket, prefix, arn


def load_config(env=os.environ):
    cfg = {k: env.get(k, v) for k, v in DEFAULTS.items()}
    # These values get pasted into SQL text, so refuse anything odd.
    for key in ("SNOWFLAKE_ROLE", "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE",
                "SNOWFLAKE_STORAGE_INTEGRATION"):
        if not IDENT.match(cfg[key]):
            raise ValueError(f"{key} has characters that are not allowed: {cfg[key]!r}")
    for key in ("S3_BUCKET", "S3_PREFIX", "AWS_ROLE_ARN"):
        if not PATHLIKE.match(cfg[key]):
            raise ValueError(f"{key} has characters that are not allowed: {cfg[key]!r}")
    cfg["S3_PREFIX"] = cfg["S3_PREFIX"].strip("/")
    cfg["SNOWFLAKE_PASSWORD"] = env.get("SNOWFLAKE_PASSWORD")
    return cfg


def render(sql_text, cfg, month=None):
    """Fill {{NAME}} placeholders. %(month)s is left for the connector to bind.

    {{MONTH}} is filled here, not bound, because a stage path cannot take a bound
    value (it would come out as partition_month='2024-01'/). Safe because month
    already passed the YYYY-MM check in valid_month().
    """
    names = {
        "WAREHOUSE": cfg["SNOWFLAKE_WAREHOUSE"],
        "DATABASE": cfg["SNOWFLAKE_DATABASE"],
        "STORAGE_INTEGRATION": cfg["SNOWFLAKE_STORAGE_INTEGRATION"],
        "S3_BUCKET": cfg["S3_BUCKET"],
        "S3_PREFIX": cfg["S3_PREFIX"],
        "AWS_ROLE_ARN": cfg["AWS_ROLE_ARN"],
    }
    if month is not None:
        names["MONTH"] = valid_month(month)
    for name, value in names.items():
        sql_text = sql_text.replace("{{" + name + "}}", value)
    if "{{" in sql_text:
        raise ValueError("unfilled placeholder left in SQL")
    return sql_text


def split_statements(sql_text):
    """Split on semicolons, dropping comment lines and empty chunks."""
    out = []
    for chunk in sql_text.split(";"):
        lines = [ln for ln in chunk.splitlines() if not ln.strip().startswith("--")]
        stmt = "\n".join(lines).strip()
        if stmt:
            out.append(stmt)
    return out


def s3_key(cfg, month):
    return f"{cfg['S3_PREFIX']}/partition_month={month}/part-0.parquet"


def show(stmt, month):
    # for the dry run only: display the bound value the way Snowflake will see it
    return stmt.replace("%(month)s", f"'{month}'")


# ---------------------------------------------------------------- upload

def upload_to_s3(local_file, cfg, month, s3_client=None):
    """Put the parquet at its fixed key. Same key every run, so it overwrites."""
    if s3_client is None:
        import boto3  # lazy: a dry run does not need boto3 installed
        s3_client = boto3.client("s3")
    key = s3_key(cfg, month)
    s3_client.upload_file(str(local_file), cfg["S3_BUCKET"], key)
    return f"s3://{cfg['S3_BUCKET']}/{key}"


# ---------------------------------------------------------------- snowflake

def connect(cfg):
    import snowflake.connector  # lazy, same reason
    if cfg["SNOWFLAKE_PASSWORD"] is None:
        raise SystemExit("set SNOWFLAKE_PASSWORD (or switch connect() to key-pair/SSO)")
    return snowflake.connector.connect(
        account=cfg["SNOWFLAKE_ACCOUNT"], user=cfg["SNOWFLAKE_USER"],
        password=cfg["SNOWFLAKE_PASSWORD"], role=cfg["SNOWFLAKE_ROLE"],
        warehouse=cfg["SNOWFLAKE_WAREHOUSE"], database=cfg["SNOWFLAKE_DATABASE"],
        autocommit=True)


def run_statements(conn, statements, month=None):
    """Run in order. If the core transaction fails part-way, roll it back."""
    cur = conn.cursor()
    in_txn = False
    try:
        for stmt in statements:
            word = stmt.split(None, 1)[0].upper()
            cur.execute(stmt, {"month": month} if "%(month)s" in stmt else None)
            if word == "BEGIN":
                in_txn = True
            elif word in ("COMMIT", "ROLLBACK"):
                in_txn = False
            log.info("ok: %s", " ".join(stmt.split())[:70])
    except Exception:
        if in_txn:
            cur.execute("ROLLBACK")
            log.error("rolled back the CORE transaction")
        raise


def reconcile(conn, cfg, month, expected_rows):
    """CORE must hold exactly as many rows for the month as the file had."""
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {cfg['SNOWFLAKE_DATABASE']}.CORE.HDB_RESALE "
                "WHERE MONTH = %(month)s", {"month": month})
    got = cur.fetchone()[0]
    if got != expected_rows:
        raise RuntimeError(f"row count mismatch for {month}: file {expected_rows}, "
                           f"Snowflake CORE {got}")
    return got


# ---------------------------------------------------------------- main

def load_month(month, out_dir, cfg, execute=False, conn_factory=connect, s3_client=None):
    parquet = output_path(out_dir, month)
    manifest = parquet.with_name("_manifest.json")
    if not parquet.exists() or not manifest.exists():
        raise SystemExit(f"{parquet} not found, run extract_hdb_resale.py --month {month} first")
    expected = json.loads(manifest.read_text())["rows"]

    statements = [render(s, cfg, month) for s in
                  split_statements((SQL_DIR / "02_load_month.sql").read_text())]

    if not execute:
        print(f"DRY RUN, nothing is uploaded or executed (add --execute to run)\n")
        print(f"[1] upload {parquet}\n    -> s3://{cfg['S3_BUCKET']}/{s3_key(cfg, month)}\n")
        for i, stmt in enumerate(statements, start=2):
            print(f"[{i}] {show(stmt, month)}\n")
        print(f"[{len(statements) + 2}] check CORE row count for {month} == {expected}")
        return None

    uri = upload_to_s3(parquet, cfg, month, s3_client)
    log.info("uploaded %s", uri)
    conn = conn_factory(cfg)
    try:
        run_statements(conn, statements, month)
        got = reconcile(conn, cfg, month, expected)
    finally:
        conn.close()
    log.info("loaded %s: %d rows, matches manifest", month, got)
    return got


def setup(cfg, execute=False, conn_factory=connect):
    statements = [render(s, cfg) for s in
                  split_statements((SQL_DIR / "01_setup.sql").read_text())]
    if not execute:
        print("DRY RUN, one-time setup SQL (add --execute to run):\n")
        for stmt in statements:
            print(stmt + ";\n")
        return
    conn = conn_factory(cfg)
    try:
        run_statements(conn, statements)
    finally:
        conn.close()


def main(argv=None):
    p = argparse.ArgumentParser(description="Load HDB resale parquet into Snowflake via S3.")
    p.add_argument("--month", type=valid_month, help="YYYY-MM, e.g. 2024-01")
    p.add_argument("--out-dir", default="./data")
    p.add_argument("--setup", action="store_true", help="create warehouse/db/stage/tables")
    p.add_argument("--execute", action="store_true", help="actually upload and run SQL")
    args = p.parse_args(argv)
    if not args.setup and not args.month:
        p.error("--month is required unless --setup is used")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config()
    if args.execute and cfg["SNOWFLAKE_ACCOUNT"] == DEFAULTS["SNOWFLAKE_ACCOUNT"]:
        raise SystemExit("SNOWFLAKE_ACCOUNT is still the placeholder, set real values first")

    if args.setup:
        setup(cfg, args.execute)
    if args.month:
        load_month(args.month, args.out_dir, cfg, args.execute)


if __name__ == "__main__":
    sys.exit(main())
