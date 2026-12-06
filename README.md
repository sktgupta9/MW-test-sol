# HDB Resale Flat Prices: monthly extract

A small Python script that pulls HDB resale flat transactions for one month from
the [data.gov.sg](https://data.gov.sg) API and saves them as a parquet file. It is
built so I can run it again and again for the same month and always end up with the
same single file.

- Extract script: `extract_hdb_resale.py` (API -> parquet)
- Load script: `load_to_snowflake.py` + `sql/` (parquet -> S3 -> Snowflake)
- Design doc: [`SPEC.md`](SPEC.md) (architecture, schema drift, idempotency)
- Tests: `test_extract.py`, `test_load.py` (no network, AWS or Snowflake needed)

## Run it

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python extract_hdb_resale.py --month 2024-01 --out-dir ./data
```

That gives you:

```
data/hdb_resale/partition_month=2024-01/
    part-0.parquet      # the rows
    _manifest.json      # row count, sha256, schema drift report, run time
```

Options: `--page-size` (default 1000), `--max-retries` (default 6), `--verbose`.
If you have a data.gov.sg API key, set `DATA_GOV_SG_API_KEY` and it is sent as
`x-api-key` for a higher rate limit. It works without one.

Tests (26, offline):

```bash
python -m unittest -v
```

## How it works

### 1. Pagination
The API (`datastore_search`) returns a page at a time and tells you the `total`
for the filter. I ask for `{"month": "2024-01"}`, then keep moving the `offset`
forward by however many rows came back until I have `total` rows or get an empty
page. I sort by `_id` on every request so a page boundary can't skip or repeat a
row. At the end I check I got exactly `total` rows, and fail if not.

January 2024 is 2,621 rows, so with the default page size that is 3 requests.

One gotcha I hit: the `filters` value is JSON and has to be URL-encoded. Pasting
raw JSON into the URL gets a plain `400` with no body. The script lets `requests`
do the encoding.

### 2. Rate limiting and exponential backoff
`get_with_backoff` retries on `429`, `500`, `502`, `503`, `504` and on connection
errors or timeouts. The wait is `1s * 2^attempt`, capped at 60s, with full jitter
(a random value between 0 and that number) so several jobs running together don't
all retry at the same instant. If the server sends a `Retry-After` header I wait
at least that long. After 6 retries it gives up with a clear error.

Other `4xx` errors (bad request, not found) are not retried. They mean my request
is wrong, and retrying only wastes time.

### 3. Flattening
The response is nested: `result.records[]` holds the rows, and next to it are
`fields`, `_links`, `total` and so on. I take the records and run each one
through `flatten()`, which turns nested dicts into `parent_child` columns and
stores any list as a JSON string. Today every record is already flat, so this
does nothing yet, but the day the API nests something the script keeps working
instead of crashing.

The API sends nearly everything as text (even `resale_price`), so I cast the
columns I know:

| column | type |
|---|---|
| `_id` | int64 |
| `floor_area_sqm`, `resale_price` | float64 |
| `lease_commence_date` | int32 |
| everything else (`month`, `town`, `flat_type`, `block`, `street_name`, ...) | string |

`block` stays a string because values like `116A` exist.

### 4. Schema drift
If the API adds a column, I keep it as a string and list it in the manifest. If a
column I expect disappears, it is written as all-null so the file keeps its shape
and the manifest says which one is gone. If a column I know changes meaning (say
`resale_price` turns into `"N/A"`) the run fails rather than loading bad numbers.
Details are in `SPEC.md`.

### 5. Idempotency
- One month always writes to the same path, so a rerun replaces the file instead
  of adding a second one.
- Rows are sorted by `_id` and the file holds no run timestamp, so the same data
  gives byte-identical parquet. I checked this against the live API with two
  different page sizes and got the same sha256 both times.
- The file is written to a temp file and moved into place with `os.replace`, so
  nobody ever reads half a file. If the data didn't change, the old file is left
  alone.
- An empty result (typo, month not published yet) never overwrites good data.

The run time lives in `_manifest.json`, not in the parquet, which is why the
parquet can stay identical.

### 6. Loading into S3 and Snowflake
`load_to_snowflake.py` does the load as a second step, so a Snowflake problem
never blocks extraction and either step can be rerun alone.

**Everything in it uses fake placeholder names**: account `xy12345.ap-southeast-1`,
database `HDB_DEMO_DB`, bucket `acme-demo-data-lake`, IAM role
`arn:aws:iam::123456789012:role/snowflake-hdb-loader`. They are in `.env.example`.
Put real values in the environment and the code doesn't change.

It runs in **dry-run mode by default**, so you can see exactly what would happen
with no account at all:

```bash
python extract_hdb_resale.py --month 2024-01        # make the parquet first
python load_to_snowflake.py --setup                 # prints one-time setup SQL
python load_to_snowflake.py --month 2024-01         # prints upload + load SQL
```

With real credentials (`pip install -r requirements-load.txt`, set the env vars from
`.env.example`, AWS creds via the normal boto3 chain):

```bash
python load_to_snowflake.py --setup --execute           # once, as an admin
python load_to_snowflake.py --month 2024-01 --execute   # each month
```

What a month load does:

1. Uploads `part-0.parquet` to
   `s3://<bucket>/raw/hdb_resale/partition_month=2024-01/part-0.parquet`. Same key
   each run, so a rerun overwrites.
2. **RAW table:** deletes that month, then `COPY INTO` from the external stage with
   `MATCH_BY_COLUMN_NAME`. The raw table has schema evolution on, so a new API
   column is added by itself.
3. **CORE table:** in one transaction, deletes that month and inserts it again from
   RAW (latest row per `_id`). CORE has fixed columns and types, so a new column
   only reaches it once someone has reviewed it.
4. Checks the CORE row count for the month equals the row count in the manifest.
   If not, it fails loudly.

Why delete-then-load instead of trusting `COPY` alone: Snowflake remembers loaded
files by name and checksum. A corrected month has a new checksum, so it would load
a second time and double the rows. Clearing the month first means running it once
or five times leaves the same table.

Honest status: I haven't run this against a real Snowflake account or S3 bucket,
because I don't have one. The tests use a fake connection and fake S3 client and
check the order of steps, the bound values, the transaction rollback on failure and
the row-count check. The SQL itself is standard Snowflake, but the first real run
may need small tweaks (privileges, the IAM trust policy, `USE_LOGICAL_TYPE`).

## Personal data check
The dataset has block, street name, town, flat type, floor area, lease dates and
price. There are no names, emails, phone numbers, NRICs or free text, and rows
aren't tied to a buyer or seller. I treat it as non-personal. Block plus street
is a building address, not a person, so nothing is tagged as PII. If the API ever
adds a column that could identify someone, the drift report would list it as a
new column and it should be reviewed before it goes any further.

## What I'd do next
- Backfill: loop `--month` over a range from the scheduler.
- Run the load against a real Snowflake account and S3 bucket.
- Alert on non-empty drift lists and on row-count mismatches.
- Pin the dataset id per environment and add an integration test against the API
  on a schedule.

## Known limits
- One month per run. Fetching a range means calling it once per month.
- `Retry-After` is only read as seconds, not as an HTTP date.
- Rows are held in memory. A month is a few thousand rows, which is fine; a
  multi-million row dataset would need to write in chunks.
- Months that were already published can still be corrected by the source. A
  rerun picks that up (the hash changes and the file is replaced), but nothing
  tells you it happened except `file_changed` in the manifest.
