#!/usr/bin/env python3
"""
Pull HDB resale flat prices for one month from data.gov.sg and land them as a
single parquet file.

    python extract_hdb_resale.py --month 2024-01 --out-dir ./data

What it does, in order:
  1. Pages through the datastore_search API (offset/limit) for one month.
  2. Retries 429 / 5xx / network errors with exponential backoff + jitter.
  3. Flattens each record (and anything nested inside it) into a flat row.
  4. Checks the shape against the last run and the API's own field list
     (schema drift), then casts the columns I know about to real types.
  5. Writes data/hdb_resale/partition_month=YYYY-MM/part-0.parquet atomically, so
     running the same month twice gives the same file, not a second copy.

Only needs `requests` and `pyarrow`.
"""

import argparse
import hashlib
import json
import logging
import os
import random
import re
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

log = logging.getLogger("hdb_resale")

# "Resale flat prices based on registration date from Jan-2017 onwards"
DATASET_ID = "d_8b84c4ee58e3cfc0ece0d773c8ca6abc"
API_URL = "https://data.gov.sg/api/action/datastore_search"

# Columns I expect today and the type I want them in. Anything the API sends
# that is not in here still gets loaded (as a string) and is reported as drift.
# The API sends almost everything as text, so the casting happens here.
EXPECTED_SCHEMA = {
    "_id": pa.int64(),                    # source row id, our natural key
    "month": pa.string(),                 # YYYY-MM, also the partition key
    "town": pa.string(),
    "flat_type": pa.string(),
    "block": pa.string(),                 # keep as text, e.g. "116A"
    "street_name": pa.string(),
    "storey_range": pa.string(),
    "floor_area_sqm": pa.float64(),
    "flat_model": pa.string(),
    "lease_commence_date": pa.int32(),
    "remaining_lease": pa.string(),       # "53 years 06 months", only in newer data
    "resale_price": pa.float64(),
}
# Columns that must always be present and populated, or the file is junk.
REQUIRED = {"_id", "month", "resale_price"}

RETRY_STATUS = {429, 500, 502, 503, 504}


# --------------------------------------------------------------------------
# HTTP: pagination + exponential backoff
# --------------------------------------------------------------------------

def get_with_backoff(session, params, max_retries=6, base_delay=1.0,
                     max_delay=60.0, timeout=30, sleep=time.sleep):
    """GET the API, retrying on rate limits, 5xx and network blips.

    Wait time is base * 2^attempt, capped at max_delay, with "full jitter"
    (a random number between 0 and that) so parallel runs don't all hammer the
    API at the same moment. If the server sends Retry-After we respect it.
    4xx errors other than 429 are my bug, not a blip, so they fail straight away.
    """
    for attempt in range(max_retries + 1):
        try:
            resp = session.get(API_URL, params=params, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason = f"{type(exc).__name__}"
            retry_after = None
        else:
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code not in RETRY_STATUS:
                resp.raise_for_status()  # a real client error, don't retry
            reason = f"HTTP {resp.status_code}"
            retry_after = _parse_retry_after(resp.headers.get("Retry-After"))

        if attempt == max_retries:
            raise RuntimeError(f"giving up after {max_retries} retries ({reason})")

        delay = min(max_delay, base_delay * (2 ** attempt))
        delay = random.uniform(0, delay)
        if retry_after is not None:
            delay = max(delay, min(retry_after, max_delay))
        log.warning("%s, retry %d/%d in %.1fs", reason, attempt + 1, max_retries, delay)
        sleep(delay)


def _parse_retry_after(value):
    # Retry-After can be seconds or an HTTP date; I only handle seconds.
    try:
        return float(value) if value is not None else None
    except ValueError:
        return None


def fetch_month(session, month, page_size=1000, **retry_kwargs):
    """Return (records, api_fields, reported_total) for one month, all pages."""
    records, offset, total, fields = [], 0, None, []
    while True:
        params = {
            "resource_id": DATASET_ID,
            # json.dumps then let requests URL-encode it. Sending the raw JSON
            # in the URL gets a 400 from the gateway.
            "filters": json.dumps({"month": month}),
            "limit": page_size,
            "offset": offset,
            # stable order, so a page boundary can't skip or repeat a row
            "sort": "_id asc",
        }
        body = get_with_backoff(session, params, **retry_kwargs)
        if not body.get("success"):
            raise RuntimeError(f"API said success=false: {body.get('error')}")

        result = body["result"]
        page = result.get("records", [])
        total = result.get("total", total)
        fields = result.get("fields", fields)
        records.extend(page)
        log.info("fetched %d/%s rows (offset %d)", len(records), total, offset)

        offset += len(page)
        # stop on an empty page (safe even if total is missing) or when done
        if not page or (total is not None and offset >= total):
            break
    return records, fields, total


# --------------------------------------------------------------------------
# Flatten + schema handling
# --------------------------------------------------------------------------

def flatten(obj, parent="", sep="_"):
    """Flatten nested dicts into one level: {"a": {"b": 1}} -> {"a_b": 1}.

    Lists are kept as a JSON string. Exploding them would change the row count,
    and today's data has none, so I'd rather keep the info than guess a shape.
    """
    out = {}
    for key, value in obj.items():
        name = f"{parent}{sep}{key}" if parent else str(key)
        if isinstance(value, dict):
            out.update(flatten(value, name, sep))
        elif isinstance(value, list):
            out[name] = json.dumps(value, sort_keys=True)
        else:
            out[name] = value
    return out


def check_drift(columns, api_fields, previous_columns):
    """Compare what arrived with what we expect and what we saw last time.

    Never fails on its own: new columns are kept, missing ones become null.
    The result goes in the manifest so someone can alert on it.
    """
    seen = set(columns)
    expected = set(EXPECTED_SCHEMA)
    drift = {
        "new_columns": sorted(seen - expected),
        "missing_columns": sorted(expected - seen),
        "changed_since_last_run": [],
    }
    if previous_columns is not None:
        drift["changed_since_last_run"] = sorted(seen ^ set(previous_columns))
    # the API also lists its own fields; a field it advertises but sends no data
    # for is worth knowing about
    advertised = {f["id"] for f in api_fields}
    drift["advertised_but_absent"] = sorted(advertised - seen)
    return drift


def observed_columns(rows):
    """Columns the API really sent (after flattening), before any padding."""
    return sorted({k for r in rows for k in flatten(r)})


def to_table(rows, month):
    """Build an Arrow table with a fixed column order and proper types.

    Expected columns the API did not send come out as all-null, so downstream
    always sees the same shape. Use observed_columns() to find out what was
    actually missing.
    """
    flat = [flatten(r) for r in rows]

    columns = []  # known columns first, in schema order, then any new ones
    for name in EXPECTED_SCHEMA:
        columns.append(name)
    extra = sorted({k for r in flat for k in r} - set(EXPECTED_SCHEMA))
    columns.extend(extra)

    arrays = {}
    for name in columns:
        values = [r.get(name) for r in flat]
        if name in EXPECTED_SCHEMA:
            arrays[name] = _cast(name, values, EXPECTED_SCHEMA[name])
        else:
            # unknown column: keep as text, nobody has told me the type yet
            arrays[name] = pa.array(
                [None if v is None else str(v) for v in values], type=pa.string())
    table = pa.table(arrays)

    # every row must belong to the month we asked for, or the filter misbehaved
    bad = [m for m in table["month"].to_pylist() if m != month]
    if bad:
        raise ValueError(f"{len(bad)} rows are not in month {month}, e.g. {bad[0]}")
    for col in REQUIRED:
        if table[col].null_count:
            raise ValueError(f"required column {col} has {table[col].null_count} nulls")

    # sort so the file content never depends on API ordering
    return table.sort_by([("_id", "ascending")])


def _cast(name, values, dtype):
    """Cast text from the API to the column's real type. Blank means null."""
    cleaned = [None if (v is None or v == "") else v for v in values]
    try:
        return pa.array(cleaned, type=dtype)  # fine for already-typed values
    except (pa.ArrowInvalid, pa.ArrowTypeError):
        pass
    try:
        if pa.types.is_integer(dtype):
            return pa.array([None if v is None else int(float(v)) for v in cleaned], type=dtype)
        if pa.types.is_floating(dtype):
            return pa.array([None if v is None else float(v) for v in cleaned], type=dtype)
        return pa.array([None if v is None else str(v) for v in cleaned], type=dtype)
    except ValueError as exc:
        # a known column changed meaning (say price became "N/A"). Stop loudly
        # rather than load wrong data.
        raise ValueError(f"column {name} cannot be cast to {dtype}: {exc}") from exc


# --------------------------------------------------------------------------
# Idempotent write
# --------------------------------------------------------------------------

def output_path(out_dir, month):
    # hive-style partition folder; one month = one folder = one file.
    # The key is partition_month, not month: the file already has a "month"
    # column and readers that infer partitions (pyarrow, Spark, DuckDB) choke
    # when the folder key and a column share a name.
    return Path(out_dir) / "hdb_resale" / f"partition_month={month}" / "part-0.parquet"


def write_idempotent(table, path, meta):
    """Write the parquet file atomically and skip if nothing changed.

    - Same month, same path, so a rerun replaces the file, never adds one.
    - Content is sorted and carries no run timestamp, so identical data gives
      an identical file hash. The run time lives in the manifest instead.
    - Write to a temp file then os.replace(): readers see the old file or the
      new one, never half a file.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path = path.with_name("_manifest.json")

    fd, tmp_name = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    os.close(fd)
    try:
        pq.write_table(table, tmp_name, compression="snappy")
        new_hash = _sha256(tmp_name)
        unchanged = path.exists() and _sha256(path) == new_hash
        if unchanged:
            os.unlink(tmp_name)
        else:
            os.replace(tmp_name, path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise

    meta.update({
        "file": path.name,
        "sha256": new_hash,
        "rows": table.num_rows,
        "columns": table.column_names,
        "file_changed": not unchanged,
        "run_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    _atomic_json(manifest_path, meta)
    return not unchanged


def _sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _atomic_json(path, obj):
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(obj, indent=2, sort_keys=True))
    os.replace(tmp, path)


def read_previous_columns(path):
    manifest = path.with_name("_manifest.json")
    if manifest.exists():
        try:
            return json.loads(manifest.read_text()).get("observed_columns")
        except (ValueError, OSError):
            return None
    return None


# --------------------------------------------------------------------------
# Snowflake loading strategy (the code is in load_to_snowflake.py + sql/)
# --------------------------------------------------------------------------
#
# This script only lands files. The load is a second step so a Snowflake or AWS
# problem never stops extraction, and either step can be rerun on its own.
#
# 1. LAND   upload to s3://<bucket>/raw/hdb_resale/partition_month=2024-01/part-0.parquet
#           Same key every run, so S3 holds one object per month.
# 2. STAGE  external stage + storage integration (IAM role, no stored keys).
# 3. RAW    DELETE the month, then COPY INTO raw.hdb_resale with
#           MATCH_BY_COLUMN_NAME and ENABLE_SCHEMA_EVOLUTION, so a new API column
#           is added to RAW by itself. FORCE = TRUE and ON_ERROR = ABORT_STATEMENT.
#           Why not trust COPY load history: it is keyed on file name + checksum
#           for 64 days. A corrected month has a new checksum and would load a
#           second time, so RAW is cleared for the month first.
# 4. CORE   in one transaction: DELETE the month, INSERT from RAW (latest row per
#           _id). Fixed columns and types, so a new column only reaches CORE after
#           someone has looked at it. For a source that sends row-level changes
#           instead of whole months, use MERGE ... ON _id instead.
# 5. CHECK  CORE row count for the month must equal the manifest's row count.
# 6. SCHEDULE  Airflow/Dagster runs extract then load once a month per partition
#           and can backfill any month. Snowpipe auto-ingest is the option if
#           files should load the moment they land in S3.
#
# Run it:  python load_to_snowflake.py --month 2024-01            (dry run)
#          python load_to_snowflake.py --month 2024-01 --execute  (real)


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------

def valid_month(value):
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError("month must look like 2024-01")
    return value


def run(month, out_dir, page_size=1000, session=None, **retry_kwargs):
    session = session or requests.Session()
    api_key = os.environ.get("DATA_GOV_SG_API_KEY")
    if api_key and hasattr(session, "headers"):
        session.headers["x-api-key"] = api_key  # higher rate limit when set

    started = time.time()
    records, api_fields, total = fetch_month(session, month, page_size, **retry_kwargs)

    if total is not None and len(records) != total:
        raise RuntimeError(f"expected {total} rows from API, got {len(records)}")
    if not records:
        # an empty month is more likely a typo or a month not published yet
        # than a real result, so don't write an empty file over good data
        raise SystemExit(f"no rows for {month}, nothing written")

    path = output_path(out_dir, month)
    table = to_table(records, month)
    # drift is judged on what the API sent, not on the padded table
    seen = observed_columns(records)
    drift = check_drift(seen, api_fields, read_previous_columns(path))
    for kind in ("new_columns", "missing_columns"):
        if drift[kind]:
            log.warning("schema drift, %s: %s", kind, drift[kind])

    meta = {"month": month, "dataset_id": DATASET_ID, "api_total": total,
            "observed_columns": seen, "drift": drift, "duration_s": round(time.time() - started, 2)}
    changed = write_idempotent(table, path, meta)
    log.info("%s %s (%d rows)", "wrote" if changed else "unchanged", path, table.num_rows)
    return path


def main(argv=None):
    p = argparse.ArgumentParser(description="Extract HDB resale prices for one month.")
    p.add_argument("--month", type=valid_month, required=True, help="YYYY-MM, e.g. 2024-01")
    p.add_argument("--out-dir", default="./data", help="root folder for output")
    p.add_argument("--page-size", type=int, default=1000)
    p.add_argument("--max-retries", type=int, default=6)
    p.add_argument("--verbose", action="store_true")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    run(args.month, args.out_dir, args.page_size, max_retries=args.max_retries)


if __name__ == "__main__":
    sys.exit(main())
