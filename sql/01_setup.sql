-- One-time Snowflake setup for the HDB resale load.
-- Run by an admin once, e.g.:  python load_to_snowflake.py --setup --execute
--
-- Every name below (account objects, bucket, IAM role) is a placeholder taken
-- from the environment variables in .env.example. Swap in real ones and nothing
-- else in the code has to change.

USE ROLE ACCOUNTADMIN;

CREATE WAREHOUSE IF NOT EXISTS {{WAREHOUSE}}
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;

CREATE DATABASE IF NOT EXISTS {{DATABASE}};
CREATE SCHEMA IF NOT EXISTS {{DATABASE}}.RAW;
CREATE SCHEMA IF NOT EXISTS {{DATABASE}}.CORE;

-- Lets Snowflake read the bucket through an IAM role, so no AWS keys are stored.
-- After creating it, run DESC INTEGRATION {{STORAGE_INTEGRATION}} and copy
-- STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID into the trust policy of
-- the IAM role {{AWS_ROLE_ARN}}.
CREATE STORAGE INTEGRATION IF NOT EXISTS {{STORAGE_INTEGRATION}}
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = '{{AWS_ROLE_ARN}}'
  STORAGE_ALLOWED_LOCATIONS = ('s3://{{S3_BUCKET}}/{{S3_PREFIX}}/');

CREATE STAGE IF NOT EXISTS {{DATABASE}}.RAW.HDB_RESALE_STAGE
  URL = 's3://{{S3_BUCKET}}/{{S3_PREFIX}}/'
  STORAGE_INTEGRATION = {{STORAGE_INTEGRATION}}
  FILE_FORMAT = (TYPE = PARQUET USE_LOGICAL_TYPE = TRUE);

-- RAW: a copy of what the file said. ENABLE_SCHEMA_EVOLUTION lets COPY add a
-- column by itself when the API adds one (the role needs the EVOLVE SCHEMA
-- privilege on the table). Holds the current snapshot of each loaded month.
CREATE TABLE IF NOT EXISTS {{DATABASE}}.RAW.HDB_RESALE (
  _ID                   NUMBER(38,0),
  MONTH                 VARCHAR,
  TOWN                  VARCHAR,
  FLAT_TYPE             VARCHAR,
  BLOCK                 VARCHAR,
  STREET_NAME           VARCHAR,
  STOREY_RANGE          VARCHAR,
  FLOOR_AREA_SQM        FLOAT,
  FLAT_MODEL            VARCHAR,
  LEASE_COMMENCE_DATE   NUMBER(38,0),
  REMAINING_LEASE       VARCHAR,
  RESALE_PRICE          FLOAT,
  _SOURCE_FILE          VARCHAR,
  _LOADED_AT            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
)
ENABLE_SCHEMA_EVOLUTION = TRUE;

-- CORE: the clean table people query. Fixed columns and real types. A new column
-- shows up in RAW first and only reaches CORE after someone has looked at it
-- (including a personal data check).
CREATE TABLE IF NOT EXISTS {{DATABASE}}.CORE.HDB_RESALE (
  _ID                   NUMBER(38,0) NOT NULL,
  MONTH                 VARCHAR      NOT NULL,
  TOWN                  VARCHAR,
  FLAT_TYPE             VARCHAR,
  BLOCK                 VARCHAR,
  STREET_NAME           VARCHAR,
  STOREY_RANGE          VARCHAR,
  FLOOR_AREA_SQM        NUMBER(6,2),
  FLAT_MODEL            VARCHAR,
  LEASE_COMMENCE_DATE   NUMBER(4,0),
  REMAINING_LEASE       VARCHAR,
  RESALE_PRICE          NUMBER(12,2) NOT NULL,
  _LOADED_AT            TIMESTAMP_NTZ,
  PRIMARY KEY (_ID)
);
