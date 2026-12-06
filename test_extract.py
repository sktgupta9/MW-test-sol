"""Offline tests: no network, a fake session stands in for the API.

    python -m unittest -v
"""

import json
import tempfile
import unittest
from pathlib import Path

import pyarrow.parquet as pq
import requests

import extract_hdb_resale as ex


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status_code = status
        self._body = body
        self.headers = headers or {}

    def json(self):
        return self._body

    def raise_for_status(self):
        raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeSession:
    """Plays back a list of responses (or exceptions), one per GET."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []
        self.headers = {}

    def get(self, url, params=None, timeout=None):
        self.calls.append(dict(params))
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def row(i, month="2024-01", **extra):
    base = {"_id": i, "month": month, "town": "BEDOK", "flat_type": "4 ROOM",
            "block": "10A", "street_name": "BEDOK AVE 1", "storey_range": "01 TO 03",
            "floor_area_sqm": "90.00", "flat_model": "Improved",
            "lease_commence_date": "1990", "remaining_lease": "64 years",
            "resale_price": "500000"}
    base.update(extra)
    return base


def page(rows, total):
    return FakeResponse(200, {"success": True, "result": {
        "records": rows, "total": total,
        "fields": [{"id": k, "type": "text"} for k in (rows[0] if rows else {})]}})


class BackoffTests(unittest.TestCase):
    def test_retries_429_then_succeeds(self):
        s = FakeSession([FakeResponse(429), FakeResponse(503), page([row(1)], 1)])
        sleeps = []
        body = ex.get_with_backoff(s, {}, sleep=sleeps.append)
        self.assertTrue(body["success"])
        self.assertEqual(len(sleeps), 2)
        self.assertEqual(len(s.calls), 3)

    def test_waits_grow_and_respect_retry_after(self):
        s = FakeSession([FakeResponse(429, headers={"Retry-After": "7"}), page([row(1)], 1)])
        sleeps = []
        ex.get_with_backoff(s, {}, sleep=sleeps.append)
        self.assertGreaterEqual(sleeps[0], 7)

    def test_gives_up_after_max_retries(self):
        s = FakeSession([FakeResponse(429)] * 3)
        with self.assertRaises(RuntimeError):
            ex.get_with_backoff(s, {}, max_retries=2, sleep=lambda _: None)
        self.assertEqual(len(s.calls), 3)  # first try + 2 retries

    def test_client_error_is_not_retried(self):
        s = FakeSession([FakeResponse(400)])
        with self.assertRaises(requests.HTTPError):
            ex.get_with_backoff(s, {}, sleep=lambda _: None)
        self.assertEqual(len(s.calls), 1)

    def test_network_error_is_retried(self):
        s = FakeSession([requests.ConnectionError(), page([row(1)], 1)])
        ex.get_with_backoff(s, {}, sleep=lambda _: None)
        self.assertEqual(len(s.calls), 2)


class PaginationTests(unittest.TestCase):
    def test_walks_all_pages_with_offsets(self):
        s = FakeSession([page([row(1), row(2)], 5), page([row(3), row(4)], 5), page([row(5)], 5)])
        records, _, total = ex.fetch_month(s, "2024-01", page_size=2)
        self.assertEqual([r["_id"] for r in records], [1, 2, 3, 4, 5])
        self.assertEqual(total, 5)
        self.assertEqual([c["offset"] for c in s.calls], [0, 2, 4])
        self.assertEqual(json.loads(s.calls[0]["filters"]), {"month": "2024-01"})

    def test_stops_on_empty_page(self):
        s = FakeSession([page([row(1)], 99), page([], 99)])
        records, _, _ = ex.fetch_month(s, "2024-01", page_size=1)
        self.assertEqual(len(records), 1)


class FlattenTests(unittest.TestCase):
    def test_nested_dicts_and_lists(self):
        out = ex.flatten({"a": 1, "b": {"c": 2, "d": {"e": 3}}, "f": [1, 2]})
        self.assertEqual(out, {"a": 1, "b_c": 2, "b_d_e": 3, "f": "[1, 2]"})


class SchemaTests(unittest.TestCase):
    def test_types_are_cast(self):
        t = ex.to_table([row(1)], "2024-01")
        self.assertEqual(str(t.schema.field("resale_price").type), "double")
        self.assertEqual(str(t.schema.field("lease_commence_date").type), "int32")
        self.assertEqual(t["resale_price"][0].as_py(), 500000.0)

    def test_new_column_kept_missing_column_null(self):
        r = row(1, flat_type_v2="X")
        del r["remaining_lease"]
        t = ex.to_table([r], "2024-01")
        self.assertIn("flat_type_v2", t.column_names)
        self.assertIsNone(t["remaining_lease"][0].as_py())
        drift = ex.check_drift(ex.observed_columns([r]), [], None)
        self.assertEqual(drift["new_columns"], ["flat_type_v2"])
        self.assertEqual(drift["missing_columns"], ["remaining_lease"])

    def test_bad_value_in_known_column_fails_loudly(self):
        with self.assertRaises(ValueError):
            ex.to_table([row(1, resale_price="N/A")], "2024-01")

    def test_wrong_month_rejected(self):
        with self.assertRaises(ValueError):
            ex.to_table([row(1, month="2023-12")], "2024-01")


class IdempotencyTests(unittest.TestCase):
    def test_same_input_same_file_even_if_api_order_differs(self):
        with tempfile.TemporaryDirectory() as d:
            p = ex.output_path(d, "2024-01")
            ex.write_idempotent(ex.to_table([row(2), row(1)], "2024-01"), p, {})
            first = ex._sha256(p)
            changed = ex.write_idempotent(ex.to_table([row(1), row(2)], "2024-01"), p, {})
            self.assertFalse(changed)
            self.assertEqual(first, ex._sha256(p))
            self.assertEqual(len(list(p.parent.glob("*.parquet"))), 1)  # no second copy
            self.assertEqual(pq.ParquetFile(p).read().num_rows, 2)

    def test_changed_data_replaces_file(self):
        with tempfile.TemporaryDirectory() as d:
            p = ex.output_path(d, "2024-01")
            ex.write_idempotent(ex.to_table([row(1)], "2024-01"), p, {})
            changed = ex.write_idempotent(ex.to_table([row(1), row(2)], "2024-01"), p, {})
            self.assertTrue(changed)
            self.assertEqual(pq.ParquetFile(p).read().num_rows, 2)
            self.assertEqual(list(p.parent.glob("*.tmp")), [])  # temp files cleaned up

    def test_end_to_end_run_twice(self):
        with tempfile.TemporaryDirectory() as d:
            for _ in range(2):
                s = FakeSession([page([row(1), row(2)], 2)])
                path = ex.run("2024-01", d, page_size=10, session=s)
            self.assertEqual(pq.ParquetFile(path).read().num_rows, 2)
            manifest = json.loads(Path(path).with_name("_manifest.json").read_text())
            self.assertFalse(manifest["file_changed"])


if __name__ == "__main__":
    unittest.main()
