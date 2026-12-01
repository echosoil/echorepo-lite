import csv
import io
import zipfile

import pandas as pd
import pytest
from openpyxl import load_workbook

from echorepo.services import canonical_exports as exports
from echorepo.services import canonical_xlsx as excel

FRAME = pd.DataFrame({
    "sample_id": ["AAHW-1456", "NDWR-8453", "000012"],
    "image_id": [3, 1, 2],
    "image_description_orig": [
        'Landscape\nJardin privatif, près de "l’école"',
        "Kuva\rtekstillä",
        "=1+1",
    ],
    "image_description_en": [
        'Landscape\r\nPrivate garden, near "school"',
        "Photo with caption",
        "00123",
    ],
    "value": [3.5, None, 0.0],
})


def assert_csv_roundtrip(body, *, preamble=False):
    # newline="" is necessary to preserve CR, LF and CRLF inside quoted cells.
    stream = io.StringIO(body, newline="")
    if preamble:
        while True:
            position = stream.tell()
            line = stream.readline()
            if not line.startswith("#"):
                stream.seek(position)
                break
    rows = list(csv.reader(stream, strict=True))
    assert len(rows) == len(FRAME) + 1
    assert all(len(row) == len(FRAME.columns) for row in rows)
    assert rows[0] == list(FRAME.columns)
    for i, row in enumerate(rows[1:]):
        assert row[2:4] == FRAME.iloc[i, 2:4].tolist()
    assert rows[2][-1] == ""
    assert body.startswith("#" if preamble else "sample_id,")
    assert "\r\n" in body


def test_csv_roundtrip():
    body = exports.dataframe_to_csv_body(FRAME)
    assert body.splitlines(keepends=True)[0].endswith("\r\n")
    assert_csv_roundtrip(body)
    assert_csv_roundtrip(exports.build_snapshot_csv(
        filename="sample_images.csv", df=FRAME,
        base_url="https://example.org", version_date="2026-12-01",
    ), preamble=True)
    assert_csv_roundtrip(exports.build_filtered_csv(
        filename="sample_images.csv", df=FRAME,
        snapshot_url="https://example.org/all.zip", query_string="country_code=FR",
    ), preamble=True)


def test_live_and_bundle_roundtrip(monkeypatch):
    monkeypatch.setattr(exports, "get_export_df", lambda *args, **kwargs: FRAME.copy())
    _, body = exports.build_live_csv(
        filename="sample_images.csv", base_url="https://example.org", snapshot_date=None
    )
    assert_csv_roundtrip(body, preamble=True)
    bundle = exports.build_machine_bundle()
    with zipfile.ZipFile(io.BytesIO(bundle.zip_bytes)) as archive:
        assert_csv_roundtrip(archive.read("sample_images.csv").decode("utf-8"))


def test_excel_roundtrip_and_literal_text(monkeypatch):
    calls = []

    def fake_export(filename, sample_ids=None):
        calls.append((filename, sample_ids))
        return FRAME.copy()

    monkeypatch.setattr(excel, "get_export_df", fake_export)
    payload = excel.build_canonical_xlsx(
        filenames=["sample_images.csv"],
        sample_ids=["AAHW-1456"],
        source_url="https://example.org",
    )
    workbook = load_workbook(io.BytesIO(payload))
    assert workbook.sheetnames == ["About", "sample_images"]
    sheet = workbook["sample_images"]
    assert sheet.freeze_panes == "A2"
    assert sheet["C2"].value == FRAME.iloc[0, 2]
    assert sheet["D2"].value.replace("\r\n", "\n").replace("_x000D_", "") == (
        FRAME.iloc[0, 3].replace("\r\n", "\n")
    )
    assert sheet["C4"].value == "=1+1"
    assert sheet["C4"].data_type == "s"
    assert sheet["A4"].value == "000012"
    assert sheet["D4"].value == "00123"
    assert sheet["E2"].value == 3.5
    assert sheet["E3"].value is None
    assert calls == [("sample_images.csv", ["AAHW-1456"])]


def test_excel_rejects_oversized_export(monkeypatch):
    monkeypatch.setattr(excel, "get_export_df", lambda *args, **kwargs: FRAME.copy())
    monkeypatch.setattr(excel, "MAX_CELLS", 5)
    with pytest.raises(excel.ExcelExportTooLarge, match="CSV"):
        excel.build_canonical_xlsx(filenames=["sample_images.csv"])


def test_excel_rejects_oversized_text(monkeypatch):
    frame = pd.DataFrame({"text": ["a" * 32768]})
    monkeypatch.setattr(excel, "get_export_df", lambda *args, **kwargs: frame)
    with pytest.raises(excel.ExcelExportTooLarge, match="CSV"):
        excel.build_canonical_xlsx(filenames=["sample_images.csv"])
