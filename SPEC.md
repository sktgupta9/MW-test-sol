# Technical Spec: HDB Resale Ingestion

Status: extract and load implemented. The load uses placeholder account, bucket and
role names and defaults to dry run. It has been tested with fakes, not a live account.
Code: `extract_hdb_resale.py`, `load_to_snowflake.py`, `sql/`

## 1. Goal and scope

Ingest HDB resale flat transactions from data.gov.sg for a given month into a
columnar file that a warehouse (Snowflake) can load, safely and repeatably.

In scope: API extraction, pagination, retry, flattening, typing, drift detection,
idempotent file output, Snowflake load design.
Out of scope: scheduling and downstream modelling. Real credentials and a real
account are supplied by whoever deploys it.

Source: dataset `d_8b84c4ee58e3cfc0ece0d773c8ca6abc` ("Resale flat prices based on
registration date from Jan-2017 onwards"), endpoint
`GET https://data.gov.sg/api/action/datastore_search`.

## 2. Architecture

```
 scheduler (monthly, or --month backfill)
        |
        v
 extract_hdb_resale.py
   fetch_month ──> get_with_backoff ──> data.gov.sg API
        |                (offset/limit pages, retry 429/5xx)
        v
   flatten -> observed_columns -> check_drift -> to_table (cast, validate, sort)
        |
        v
   write_idempotent  (temp file -> sha256 compare -> os.replace)
        |
        v
 data/hdb_resale/partition_month=YYYY-MM/{part-0.parquet, _manifest.json}
        |
        |  load_to_snowflake.py (section 7)
        v
 S3 raw/ ──> Snowflake stage ──> COPY INTO RAW.HDB_RESALE ──> swap month in CORE.HDB_RESALE
```

Single process, no state outside the output folder. The manifest from the previous
run is the only thing read back.

## 3. Extraction

### 3.1 Pagination
- Request: `resource_id`, `filters={"month":"YYYY-MM"}` (JSON, URL-encoded by the
  HTTP client), `limit=page_size`, `offset`, `sort="_id asc"`.
- Response fields used: `result.records`, `result.total`, `result.fields`.
- Loop ends when `offset >= total` or a page comes back empty.
- Guards: `success` must be true; row count fetched must equal `total`; zero rows
  is treated as an error and writes nothing.
- Deterministic sort on `_id` means offset paging cannot skip or duplicate rows
  between pages, as long as the month is not being edited mid-run.

### 3.2 Retry and backoff
| Condition | Behaviour |
|---|---|
| `429`, `500`, `502`, `503`, `504` | retry |
| `ConnectionError`, `Timeout` | retry |
| other `4xx` | fail immediately |
| `200` | return |

Delay = `uniform(0, min(60, 1 * 2^attempt))` (full jitter). If `Retry-After`
(seconds) is present the delay is at least that, capped at 60s. Max 6 retries by
default, then a `RuntimeError`. `sleep` is injectable so tests run instantly.

An optional `DATA_GOV_SG_API_KEY` env var is sent as the `x-api-key` header.

## 4. Flattening and typing

- `flatten()` turns nested dicts into `parent_child` keys and serialises lists to
  sorted-key JSON strings. Lists are not exploded because that would change the
  grain (rows) silently.
- Grain of the output: one row per resale transaction, natural key `_id`.
- Types are applied from `EXPECTED_SCHEMA`, because the API sends text:
  `_id` int64; `floor_area_sqm`, `resale_price` float64; `lease_commence_date`
  int32; the rest string. `block` stays string (`116A`).
- Money is float64, which is exact for whole-dollar prices at this scale. If cents
  ever appear, switch `resale_price` to `decimal128(12, 2)`.
- Validation before writing: every row's `month` equals the requested month;
  `_id`, `month`, `resale_price` have no nulls.

## 5. Schema drift handling

Drift is judged on the columns the API actually sent (`observed_columns`, after
flattening), not on the padded output table.

| Change | What happens | Why |
|---|---|---|
| New column | kept as `string`, listed in `drift.new_columns` | no data loss, type decided by a human later |
| Expected column missing | written as all-null, listed in `drift.missing_columns` | stable file shape for the loader |
| Column set differs from last run | listed in `drift.changed_since_last_run` | catches a flip-flopping API |
| API lists a field but sends no data for it | `drift.advertised_but_absent` | early warning |
| Known column no longer casts (e.g. price `"N/A"`) | run fails, nothing written | wrong data is worse than late data |
| Required column null, or wrong month in rows | run fails | file would be unusable or mislabelled |

The script logs a warning for new/missing columns and always records the full drift
report in `_manifest.json`. Alerting is meant to read the manifest (section 8). The
script itself does not page anyone.

Downstream, the parquet files are self-describing, so Snowflake can follow the
change with schema evolution (section 7). The policy is: additive changes flow
through automatically, anything breaking stops at the extract.

New columns also get a privacy check before promotion past raw (the dataset
currently has no personal data: no names, contacts or IDs, only block/street-level
address and price).

## 6. Idempotency

Goal: running the same month N times, in any order and with any page size, leaves
exactly one correct copy of that month.

1. **Deterministic location.** Output path is a pure function of the month:
   `partition_month=YYYY-MM/part-0.parquet`. A rerun overwrites, never appends.
2. **Deterministic content.** Rows are sorted by `_id`, columns are in a fixed
   order, and the parquet contains no run-time values. Same input gives the same
   bytes, so the sha256 is a real content fingerprint. Verified live: two runs with
   page sizes 1000 and 700 produced the same hash.
3. **Atomic replace.** Write to a temp file in the same folder, compare its sha256
   with the existing file, then either delete the temp (unchanged) or
   `os.replace` it in (changed). Readers never see a partial file; a crash leaves
   the previous good file and, at worst, a stray `.tmp` that is cleaned up on error.
4. **Run metadata kept out of the data.** `run_at_utc`, `duration_s` and
   `file_changed` live in `_manifest.json`, which is written atomically too.
5. **No destructive empties.** Zero rows or a count mismatch aborts before any
   write, so a bad run cannot blank a month.
6. **Source corrections are picked up.** If data.gov.sg corrects a published month,
   the next run produces a different hash, replaces the file and records
   `file_changed: true`.

Naming note: the folder key is `partition_month`, not `month`, because the file
has its own `month` column and readers that infer hive partitions fail when both
share a name.

Concurrency: two simultaneous runs of the same month both write identical content
and the final `os.replace` is atomic, so the result is still correct. Different
months touch different folders.

## 7. Snowflake loading

Implemented in `load_to_snowflake.py`, SQL in `sql/01_setup.sql` (one time) and
`sql/02_load_month.sql` (per month). All names are placeholders from env vars
(`.env.example`). Default mode is dry run: it prints the upload and SQL and touches
nothing. `--execute` is needed to run, and it refuses to run while the account is
still the placeholder.

1. **Land.** Upload to `s3://<bucket>/<prefix>/partition_month=YYYY-MM/part-0.parquet`.
   Same key per rerun, so one live object per month.
2. **Stage.** External stage using a storage integration (IAM role, no stored AWS
   keys), Parquet file format.
3. **RAW.** `DELETE ... WHERE MONTH = ?`, then `COPY INTO RAW.HDB_RESALE` with
   `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE`, `FORCE = TRUE`,
   `ON_ERROR = ABORT_STATEMENT`. The table has `ENABLE_SCHEMA_EVOLUTION = TRUE`, so
   new columns are added automatically. `_SOURCE_FILE` and `_LOADED_AT` are kept.
4. **CORE.** One transaction: `DELETE ... WHERE MONTH = ?`, then `INSERT ... SELECT`
   from RAW with `QUALIFY ROW_NUMBER() OVER (PARTITION BY _ID ORDER BY _LOADED_AT
   DESC) = 1`. Explicit column list and types, so schema changes need a deliberate
   edit (and a personal-data check) before they reach consumers.
5. **Reconcile.** `SELECT COUNT(*)` for the month in CORE must equal `rows` in the
   manifest, otherwise the run fails.
6. **Rollback.** If a statement fails inside the CORE transaction the loader issues
   `ROLLBACK`, so CORE keeps the previous version of the month.
7. **Automate.** Scheduler runs extract then load per month and can backfill. Snowpipe
   auto-ingest (S3 events) is the alternative for step 3 if files should load on
   arrival.

**Why delete-and-reload rather than COPY history or MERGE.** COPY's load history
(64 days) is keyed on file name and checksum. A corrected month has a new checksum,
so COPY would load it again and duplicate rows. Clearing the month in RAW first, and
swapping it in CORE, makes the end state "this month's rows exactly once" for any
number of runs. It also handles rows the source deleted, which `MERGE ON _id` would
leave behind. `MERGE ON _id` is the better fit if a source ever sends row-level
changes instead of whole months.

**Permissions** (for a real deployment): loader role needs USAGE on warehouse,
database, schemas and stage, INSERT/DELETE/SELECT on both tables, and EVOLVE SCHEMA
on RAW. Setup runs once as an admin because it creates the storage integration.

## 8. Observability and failure modes

| Failure | Detection | Result |
|---|---|---|
| API rate limits | warning log per retry | backoff, then success or `RuntimeError` |
| API down | retries exhausted | non-zero exit, previous file untouched |
| Month not published / typo | zero rows | exit with message, nothing written |
| Partial pagination | `len(records) != total` | fail, nothing written |
| Schema drift | manifest `drift.*` non-empty, warning log | file written, flagged for review |
| Type break in known column | cast `ValueError` | fail, nothing written |
| Crash mid-write | temp file only | previous file intact |

Suggested alerts: non-zero exit; any non-empty `drift.new_columns` /
`missing_columns`; `file_changed: true` on a month older than the current one;
manifest rows != Snowflake rows.

## 9. Testing

`test_extract.py` and `test_load.py` run offline. `test_extract.py` uses a fake HTTP
session:
- retry on 429/503/network error, `Retry-After` honoured, give-up after max retries,
  no retry on 400
- multi-page offsets, empty-page stop
- flatten of nested dicts and lists
- type casting, new/missing column drift, bad-value failure, wrong-month rejection
- same bytes regardless of API row order, changed data replaces the file, no stray
  temp files, end-to-end double run

`test_load.py` uses a fake Snowflake connection and fake S3 client: placeholder-only
config, rejection of unsafe identifiers, SQL renders with no leftover placeholders,
statement order, month bound (not pasted) into SQL, plain month in the stage path,
upload to the same key each run, dry run touches nothing, row-count mismatch fails,
rollback on failure.

A live run against the real API (January 2024, 2,621 rows) was also done manually,
twice, to confirm the identical hash.

## 10. Known limitations and next steps

- One month per invocation; ranges are the scheduler's job.
- Whole month is held in memory; chunked parquet writing would be needed for much
  larger pulls.
- `Retry-After` HTTP-date form is not parsed.
- The load has not been run against a live Snowflake account or S3 bucket. SQL and
  steps are exercised only through fakes in `test_load.py`, so the first real run may
  need small fixes (privileges, IAM trust policy, file format options).
- Type changes in existing columns are fatal by design; a quarantine path (write the
  bad rows aside, load the rest) could be added if partial loads are acceptable.
