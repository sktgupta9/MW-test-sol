-- Load one month. Safe to run any number of times: the end state is always
-- "exactly this month's rows, once". %(month)s is bound by the connector.
-- (No semicolons inside comments, the loader splits statements on them.)
-- {{MONTH}} is only used in the stage path, where a bound value is not allowed.
-- It is safe: the month is checked against YYYY-MM before it gets here.

-- 1. RAW: clear the month, then load the file again. FORCE = TRUE is needed
--    because COPY load history would otherwise skip a file it has seen.
DELETE FROM {{DATABASE}}.RAW.HDB_RESALE WHERE MONTH = %(month)s;

COPY INTO {{DATABASE}}.RAW.HDB_RESALE
  FROM @{{DATABASE}}.RAW.HDB_RESALE_STAGE/partition_month={{MONTH}}/
  FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  INCLUDE_METADATA = (_SOURCE_FILE = METADATA$FILENAME)
  FORCE = TRUE
  ON_ERROR = ABORT_STATEMENT;

-- 2. CORE: swap the month in one transaction so nobody sees it half done.
BEGIN;

DELETE FROM {{DATABASE}}.CORE.HDB_RESALE WHERE MONTH = %(month)s;

INSERT INTO {{DATABASE}}.CORE.HDB_RESALE
  (_ID, MONTH, TOWN, FLAT_TYPE, BLOCK, STREET_NAME, STOREY_RANGE, FLOOR_AREA_SQM,
   FLAT_MODEL, LEASE_COMMENCE_DATE, REMAINING_LEASE, RESALE_PRICE, _LOADED_AT)
SELECT
  _ID, MONTH, TOWN, FLAT_TYPE, BLOCK, STREET_NAME, STOREY_RANGE, FLOOR_AREA_SQM,
  FLAT_MODEL, LEASE_COMMENCE_DATE, REMAINING_LEASE, RESALE_PRICE, _LOADED_AT
FROM {{DATABASE}}.RAW.HDB_RESALE
WHERE MONTH = %(month)s
QUALIFY ROW_NUMBER() OVER (PARTITION BY _ID ORDER BY _LOADED_AT DESC) = 1;

COMMIT;
