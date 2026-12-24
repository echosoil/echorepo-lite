import hashlib
import json
import unittest

from tools.fair_audit import inspect_csvw, markdown, remote


class FairTests(unittest.TestCase):
    def setUp(self):
        self.body = json.dumps({"tables": [{"url": "test.csv", "tableSchema": {"columns": [
            {"name": "a", "description": "A", "propertyUrl": "https://example.org/a"},
            {"name": "b", "propertyUrl": "local:term"}, {"name": "c"},
        ]}}]}).encode()
        self.record = dict(id=123, doi="10.5281/zenodo.123", metadata={"license": {"id": "cc-by-4.0"}},
                           files=[dict(key="file.json", checksum="sha256:"+hashlib.sha256(self.body).hexdigest())])

    def get(self, url):
        return self.body if url.endswith("/content") else json.dumps(self.record).encode()

    def test_inventory(self):
        report = remote("123", self.get)
        row = report["csvw"]["tables"][0]
        self.assertEqual(row["review_columns"], ["b", "c"])
        self.assertEqual(row["described"], 1)
        self.assertIn("1/3 (33.3%)", markdown([report]))

    def test_changed_metadata(self):
        self.body += b" "
        with self.assertRaises(ValueError):
            remote("123", self.get)

    def test_wrong_version(self):
        with self.assertRaises(ValueError):
            remote("124", self.get)

    def test_missing_attachment(self):
        self.record["files"] = []
        self.assertEqual(remote("123", self.get)["status"], "NOT_ASSESSED")

    def test_empty_metadata(self):
        with self.assertRaises(ValueError):
            inspect_csvw(b'{"tables":[]}')
