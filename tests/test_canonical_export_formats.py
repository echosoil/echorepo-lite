import csv
import io
import zipfile

import pandas as pd
import pytest
from flask import Blueprint, Flask
from openpyxl import load_workbook

from echorepo.routes import data_api, web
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
    ))


def test_live_and_bundle_roundtrip(monkeypatch):
    monkeypatch.setattr(exports, "get_export_df", lambda *args, **kwargs: FRAME.copy())
    _, body = exports.build_live_csv(
        filename="sample_images.csv", base_url="https://example.org", snapshot_date=None
    )
    assert_csv_roundtrip(body, preamble=True)
    bundle = exports.build_machine_bundle()
    with zipfile.ZipFile(io.BytesIO(bundle.zip_bytes)) as archive:
        assert_csv_roundtrip(archive.read("sample_images.csv").decode("utf-8"))
    filtered = exports.build_filtered_bundle(
        sample_ids=["AAHW-1456"], snapshot_url=None, query_string="country_code=FR"
    )
    with zipfile.ZipFile(io.BytesIO(filtered.zip_bytes)) as archive:
        assert_csv_roundtrip(archive.read("sample_images_filtered.csv").decode("utf-8"))
        assert {"README.md", "metadata.json"} <= set(archive.namelist())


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


def test_streaming_api_csv_roundtrip():
    # Use the actual streaming writer, including all quoted multiline fields.
    response = data_api.stream_csv(
        FRAME.fillna("").to_dict("records"), list(FRAME.columns), filename="sample_images.csv"
    )
    body = response.get_data(as_text=True)
    assert_csv_roundtrip(body)


@pytest.fixture
def web_client():
    app = Flask(__name__)
    app.config.update(TESTING=True, SECRET_KEY="local-export-test")
    auth = Blueprint("auth", __name__)

    @auth.get("/login")
    def login():
        return "Sign in"

    app.register_blueprint(auth)
    app.register_blueprint(web.web_bp)
    return app.test_client()


def test_xlsx_download_requires_login(web_client, monkeypatch):
    def no_export(**kwargs):
        raise AssertionError("Unauthenticated request must not build a workbook")

    monkeypatch.setattr(web, "build_canonical_xlsx", no_export)
    assert web_client.get("/download/canonical/sample_images.xlsx").status_code == 302


def test_xlsx_download_routes(web_client, monkeypatch):
    with web_client.session_transaction() as state:
        state["kc"] = {"profile": {"sub": "test"}}

    calls = []

    def fake_export(**kwargs):
        calls.append(kwargs)
        return b"workbook"

    monkeypatch.setattr(web, "build_canonical_xlsx", fake_export)
    response = web_client.get("/download/canonical/sample_images.xlsx")
    assert response.status_code == 200
    assert response.mimetype == excel.XLSX_MIMETYPE
    assert "sample_images.xlsx" in response.headers["Content-Disposition"]
    assert calls[-1]["filenames"] == ["sample_images.csv"]

    assert web_client.get("/download/canonical/sample_parameters.xlsx").status_code == 200
    assert calls[-1]["filenames"] == [
        "sample_parameters.csv", "parameter_definitions.csv", "analysis_methods.csv",
    ]
    assert web_client.get("/download/canonical/unknown.xlsx").status_code == 404

    def too_large(**kwargs):
        raise excel.ExcelExportTooLarge("Use CSV instead.")

    monkeypatch.setattr(web, "build_canonical_xlsx", too_large)
    response = web_client.get("/download/canonical/sample_biodiversity.xlsx")
    assert response.status_code == 413
    assert "Use CSV instead." in response.get_data(as_text=True)
