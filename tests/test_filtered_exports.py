"""Regression tests for the human-facing filtered ZIP export."""

import csv
import io
import json
import unittest
import zipfile
from unittest.mock import patch

import pandas as pd

from echorepo.services import canonical_exports as exports


class FilteredExportTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            {
                "sample_id": "AAAA-1234",
                "lat": "52.525534891136715",
                "observations_orig": 'Bauschutt, alte "Ziegel", regelmäßig',
                "licence": "CC-BY-4.0",
            },
            {
                "sample_id": "BBBB-1234",
                "lat": "52.37695549558379",
                "observations_orig": "Mehrzeilig\n# zweite Zeile\rmit CR",
                "licence": "CC-BY-4.0",
            },
        ]
        self.frames = {
            name: pd.DataFrame(columns=["sample_id", "licence"])
            for name in exports.EXPORT_SPECS
        }
        self.frames["samples.csv"] = pd.DataFrame(self.rows)
        self.frames["parameter_definitions.csv"] = pd.DataFrame(
            [{"parameter_code": "MN", "parameter_name": "Manganese"}]
        )
        self.frames["analysis_methods.csv"] = pd.DataFrame(
            [{"method_code": "MXRF", "method_name": "X-ray fluorescence"}]
        )
        self.ids = ["AAAA-1234", "BBBB-1234"]

    def build(self, snapshot_url="https://example.org/download/canonical/2026-11-30/all.zip"):
        with patch.object(
            exports, "get_export_df", side_effect=lambda name, **kwargs: self.frames[name]
        ) as fetch:
            bundle = exports.build_filtered_bundle(
                sample_ids=self.ids,
                snapshot_url=snapshot_url,
                query_string="country_code=DE&ph_min=5&format=zip",
            )
        self.assertEqual(fetch.call_count, len(exports.EXPORT_SPECS))
        for call in fetch.call_args_list:
            self.assertEqual(call.kwargs["sample_ids"], self.ids)
        return bundle

    def test_header_first_and_csv_round_trip(self):
        bundle = self.build()
        expected = set(exports.FILTERED_EXPORT_FILENAMES.values())
        self.assertEqual(set(bundle.csv_contents), expected)
        with zipfile.ZipFile(io.BytesIO(bundle.zip_bytes)) as archive:
            self.assertEqual(set(archive.namelist()), expected | {"README.md", "metadata.json"})
            for original, filename in exports.FILTERED_EXPORT_FILENAMES.items():
                raw = archive.read(filename).decode("utf-8")
                self.assertFalse(raw.startswith("#"))
                self.assertEqual(raw, bundle.csv_contents[filename])
                records = list(csv.reader(io.StringIO(raw, newline=""), strict=True))
                self.assertEqual(records[0], list(self.frames[original].columns))
                self.assertEqual(len(records) - 1, len(self.frames[original]))
                self.assertTrue(all(len(row) == len(records[0]) for row in records))
            raw = archive.read("samples_filtered.csv").decode("utf-8")
            records = list(csv.DictReader(io.StringIO(raw, newline=""), strict=True))
            self.assertEqual(records, self.rows)
            frame = pd.read_csv(io.StringIO(raw), dtype=str, keep_default_na=False)
            self.assertEqual(frame.to_dict("records"), self.rows)

    def test_metadata_and_readme(self):
        bundle = self.build()
        with zipfile.ZipFile(io.BytesIO(bundle.zip_bytes)) as archive:
            metadata = json.loads(archive.read("metadata.json"))
            self.assertEqual(metadata["schema_version"], 1)
            self.assertEqual(metadata["export_type"], "live_filtered")
            self.assertFalse(metadata["is_citable_snapshot"])
            self.assertEqual(metadata["matched_sample_count"], 2)
            self.assertEqual(metadata["query_string"], "country_code=DE&ph_min=5&format=zip")
            self.assertTrue(metadata["generated_at"].endswith("Z"))
            self.assertEqual(metadata["canonical_reference"]["zenodo_doi"], exports.ZENODO_DOI)
            self.assertTrue(metadata["canonical_reference"]["snapshot_url"].endswith("all.zip"))
            self.assertEqual(metadata["csv_format"]["line_terminator"], "\r\n")
            self.assertEqual(set(metadata["resources"]), set(bundle.csv_contents))
            for original, filename in exports.FILTERED_EXPORT_FILENAMES.items():
                resource = metadata["resources"][filename]
                self.assertEqual(resource["row_count"], len(self.frames[original]))
                self.assertEqual(resource["columns"], list(self.frames[original].columns))
                self.assertEqual(resource["notes"], list(exports.EXPORT_SPECS[original].notes))
            self.assertFalse(metadata["resources"]["analysis_methods.csv"]["filtered"])
            self.assertFalse(metadata["resources"]["parameter_definitions.csv"]["filtered"])
            self.assertEqual(
                metadata["resources"]["samples_filtered.csv"]["licence_values"], ["CC-BY-4.0"]
            )
            readme = archive.read("README.md").decode("utf-8")
            self.assertIn("metadata.json", readme)
            self.assertIn("UTF-8", readme)
            self.assertIn(exports.ZENODO_DOI, readme)
            self.assertIn("not this live filtered export", readme)

    def test_empty_selection_and_no_snapshot(self):
        self.ids = []
        for filename in exports.EXPORT_SPECS:
            if filename in {"parameter_definitions.csv", "analysis_methods.csv"}:
                continue
            self.frames[filename] = self.frames[filename].iloc[:0]
        bundle = self.build(snapshot_url=None)
        with zipfile.ZipFile(io.BytesIO(bundle.zip_bytes)) as archive:
            metadata = json.loads(archive.read("metadata.json"))
            self.assertEqual(metadata["matched_sample_count"], 0)
            self.assertIsNone(metadata["canonical_reference"]["snapshot_url"])
            self.assertEqual(metadata["resources"]["samples_filtered.csv"]["row_count"], 0)
            self.assertEqual(metadata["resources"]["parameter_definitions.csv"]["row_count"], 1)
            raw = archive.read("samples_filtered.csv").decode("utf-8")
            self.assertEqual(list(csv.reader(io.StringIO(raw))), [list(self.rows[0])])
            self.assertIn("Full canonical snapshot: Not available", archive.read("README.md").decode())

    def test_canonical_bundles_unchanged(self):
        with patch.object(
            exports, "get_export_df", side_effect=lambda name, **kwargs: self.frames[name]
        ):
            machine = exports.build_machine_bundle()
            snapshot = exports.build_snapshot_bundle(
                base_url="https://example.org", version_date="2026-11-30"
            )
        for bundle in (machine, snapshot):
            with zipfile.ZipFile(io.BytesIO(bundle.zip_bytes)) as archive:
                self.assertEqual(set(archive.namelist()), set(exports.EXPORT_SPECS))
        self.assertFalse(machine.csv_contents["samples.csv"].startswith("#"))
        self.assertTrue(snapshot.csv_contents["samples.csv"].startswith("#"))
