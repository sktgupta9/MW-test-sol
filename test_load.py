"""Tests for load_to_snowflake.py. No Snowflake or AWS needed: fake connection
and fake S3 client record what would have happened.

    python -m unittest -v
"""

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

import load_to_snowflake as ld
from extract_hdb_resale import output_path


class FakeCursor:
    def __init__(self, log, count=3, fail_on=None):
        self.log, self.count, self.fail_on = log, count, fail_on

    def execute(self, sql, params=None):
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("boom")
        self.log.append((sql, params))

    def fetchone(self):
        return (self.count,)


class FakeConn:
    def __init__(self, count=3, fail_on=None):
        self.log, self.closed = [], False
        self._count, self._fail_on = count, fail_on

    def cursor(self):
        return FakeCursor(self.log, self._count, self._fail_on)

    def close(self):
        self.closed = True


class FakeS3:
    def __init__(self):
        self.uploads = []

    def upload_file(self, filename, bucket, key):
        self.uploads.append((filename, bucket, key))


def make_month_dir(rows=3, month="2024-01"):
    d = tempfile.mkdtemp()
    p = output_path(d, month)
    p.parent.mkdir(parents=True)
    p.write_bytes(b"PAR1")  # content is irrelevant, S3 is faked
    p.with_name("_manifest.json").write_text(json.dumps({"rows": rows}))
    return d


CFG = ld.load_config({})  # all placeholders


class ConfigTests(unittest.TestCase):
    def test_defaults_are_the_fake_placeholders(self):
        self.assertEqual(CFG["S3_BUCKET"], "acme-demo-data-lake")
        self.assertIsNone(CFG["SNOWFLAKE_PASSWORD"])

    def test_bad_identifier_is_rejected(self):
        with self.assertRaises(ValueError):
            ld.load_config({"SNOWFLAKE_DATABASE": "x; DROP TABLE y"})
        with self.assertRaises(ValueError):
            ld.load_config({"S3_BUCKET": "bucket' OR '1'='1"})


class SqlTests(unittest.TestCase):
    def test_every_sql_file_renders_with_no_leftover_placeholder(self):
        for name in ("01_setup.sql", "02_load_month.sql"):
            stmts = [ld.render(s, CFG, "2024-01") for s in
                     ld.split_statements((ld.SQL_DIR / name).read_text())]
            self.assertTrue(stmts)
            self.assertTrue(all("{{" not in s for s in stmts))

    def test_stage_path_has_plain_month_not_a_quoted_bind(self):
        copy = [ld.render(s, CFG, "2024-01") for s in
                ld.split_statements((ld.SQL_DIR / "02_load_month.sql").read_text())
                if s.startswith("COPY")][0]
        self.assertIn("RESALE_STAGE/partition_month=2024-01/", copy)
        self.assertNotIn("'2024-01'/", copy)

    def test_load_statement_order(self):
        stmts = [ld.render(s, CFG, "2024-01") for s in
                 ld.split_statements((ld.SQL_DIR / "02_load_month.sql").read_text())]
        starts = [s.split(None, 2)[0:2] for s in stmts]
        self.assertEqual([" ".join(x) for x in starts],
                         ["DELETE FROM", "COPY INTO", "BEGIN", "DELETE FROM",
                          "INSERT INTO", "COMMIT"])


class LoadTests(unittest.TestCase):
    def test_dry_run_touches_nothing(self):
        d = make_month_dir()
        s3 = FakeS3()
        called = []
        with contextlib.redirect_stdout(io.StringIO()) as out:
            ld.load_month("2024-01", d, CFG, execute=False,
                          conn_factory=lambda c: called.append(1), s3_client=s3)
        self.assertIn("DRY RUN", out.getvalue())
        self.assertEqual(s3.uploads, [])
        self.assertEqual(called, [])

    def test_execute_uploads_runs_sql_and_reconciles(self):
        d = make_month_dir(rows=3)
        s3, conn = FakeS3(), FakeConn(count=3)
        got = ld.load_month("2024-01", d, CFG, execute=True,
                            conn_factory=lambda c: conn, s3_client=s3)
        self.assertEqual(got, 3)
        self.assertEqual(s3.uploads[0][1:], (
            "acme-demo-data-lake",
            "raw/hdb_resale/partition_month=2024-01/part-0.parquet"))
        sqls = [s for s, _ in conn.log]
        self.assertTrue(sqls[0].startswith("DELETE FROM HDB_DEMO_DB.RAW"))
        self.assertTrue(any("COPY INTO" in s for s in sqls))
        self.assertEqual(conn.log[0][1], {"month": "2024-01"})  # bound, not pasted in
        self.assertTrue(conn.closed)

    def test_same_key_on_every_run(self):
        d = make_month_dir()
        s3 = FakeS3()
        for _ in range(2):
            ld.load_month("2024-01", d, CFG, execute=True,
                          conn_factory=lambda c: FakeConn(count=3), s3_client=s3)
        self.assertEqual(s3.uploads[0][2], s3.uploads[1][2])

    def test_row_count_mismatch_fails(self):
        d = make_month_dir(rows=3)
        with self.assertRaises(RuntimeError):
            ld.load_month("2024-01", d, CFG, execute=True,
                          conn_factory=lambda c: FakeConn(count=2), s3_client=FakeS3())

    def test_failure_inside_transaction_rolls_back(self):
        d = make_month_dir()
        conn = FakeConn(fail_on="INSERT INTO")
        with self.assertRaises(RuntimeError):
            ld.load_month("2024-01", d, CFG, execute=True,
                          conn_factory=lambda c: conn, s3_client=FakeS3())
        self.assertEqual(conn.log[-1][0], "ROLLBACK")
        self.assertTrue(conn.closed)

    def test_missing_extract_output_is_a_clear_error(self):
        with self.assertRaises(SystemExit):
            ld.load_month("2024-01", tempfile.mkdtemp(), CFG)


if __name__ == "__main__":
    unittest.main()
