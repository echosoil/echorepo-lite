"""Regression coverage for stable coordinate-issue filters across UI locales."""

import csv
import io
from html.parser import HTMLParser
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from flask import Flask, request
from flask_babel import Babel, get_locale
from jinja2 import ChoiceLoader, DictLoader

from echorepo.routes import web
from echorepo.services import coordinate_qa_exact_overrides, planned_pg

ROOT = Path(__file__).resolve().parents[1]
LABELS = {
    "en": {"Mismatch": "Mismatch", "Default GPS": "Default GPS", "Too far from country boundary": "Too far from country boundary"},
    "de": {"Mismatch": "Fehlanpassung", "Default GPS": "Standard-GPS", "Too far from country boundary": "Zu weit von der Landesgrenze entfernt"},
    "es": {"Mismatch": "Discordancia", "Default GPS": "GPS predeterminado", "Too far from country boundary": "Demasiado lejos del límite del país"},
}


class ReasonOptions(HTMLParser):
    def __init__(self):
        super().__init__()
        self.select = None
        self.options = {}
        self.current = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "select" and attrs.get("id") == "reason":
            self.select = attrs
        if tag == "option" and self.select is not None:
            self.current = attrs.get("value")
            self.options[self.current] = [attrs, ""]

    def handle_data(self, data):
        if self.current is not None:
            self.options[self.current][1] += data

    def handle_endtag(self, tag):
        if tag == "option":
            self.current = None


@pytest.fixture
def client(tmp_path, monkeypatch):
    qa = tmp_path / "coordinate_check_wrong.csv"
    # The canonical reason wins over an older localized display column.
    qa.write_text(
        "QR_qrCode,sampleId,userId,GPS_lat,GPS_long,actual_cc,planned_iso2,"
        "coordinate_check_reason,reason_display,actual_cc_source,actual_cc_boundary_status,actual_cc_distance_m,actual_cc_nearest_polygon_country\n"
        "AAAA-1111,a,user,51,10,DE,FR,country_mismatch,Discordancia,geoboundaries_exact,inside_polygon,0,DE\n"
        "BBBB-2222,b,user,46.5,11.35,IT,DE,default_coordinates,Default GPS,,,,\n"
        "CCCC-3333,c,user,51,10,DE,FR,,country_mismatch,,,,\n"
        "DDDD-4444,d,user,33.6,18.65,LY,LY,outside_country_boundary,,reverse_geocoder,outside_tolerance,150000,LY\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(web, "_coordinate_wrong_csv_path", lambda: qa)
    monkeypatch.setattr(web, "_coordinate_qa_can_edit", lambda: False)
    monkeypatch.setattr(web, "_coordinate_qa_can_manage_planned_xlsx", lambda: False)
    monkeypatch.setattr(coordinate_qa_exact_overrides, "read_exact_overrides", lambda ids: {})
    monkeypatch.setattr(planned_pg, "count_rows", lambda conn: 0)
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value.fetchall.return_value = []
    monkeypatch.setattr(web, "get_pg_conn", lambda: conn)

    app = Flask(__name__, template_folder=str(ROOT / "echorepo/templates"))
    app.config.update(TESTING=True, SECRET_KEY="test-only")
    app.jinja_loader = ChoiceLoader([
        DictLoader({"base.html": "{% block content %}{% endblock %}"}),
        app.jinja_loader,
    ])
    Babel(app, locale_selector=lambda: request.headers.get("Accept-Language", "en"))
    # Deterministic translations, independent of whether .mo catalogues were built.
    app.jinja_env.globals["_"] = lambda msg: LABELS[str(get_locale())].get(msg, msg)
    app.register_blueprint(web.web_bp)
    browser = app.test_client()
    with browser.session_transaction() as session:
        session["kc"] = {"profile": {"email": "qa@example.org"}}
    return browser


def csv_rows(client, locale, **query):
    response = client.get(
        "/coordinate-issues",
        query_string={"format": "csv", **query},
        headers={"Accept-Language": locale},
    )
    assert response.status_code == 200
    return list(csv.DictReader(io.StringIO(response.get_data(as_text=True))))


@pytest.mark.parametrize("locale", ["en", "de", "es"])
def test_canonical_reason_filters_and_exports_are_locale_independent(client, locale):
    rows = csv_rows(client, locale, reason="country_mismatch")
    assert [row["sample_display"] for row in rows] == ["AAAA-1111", "CCCC-3333", "DDDD-4444"]
    assert {row["reason_display"] for row in rows} == {"country_mismatch"}
    rows = csv_rows(client, locale, reason="default_coordinates")
    assert [row["sample_display"] for row in rows] == ["BBBB-2222"]


@pytest.mark.parametrize("locale", ["en", "de", "es"])
def test_dropdown_submits_code_not_translated_label(client, locale):
    response = client.get(
        "/coordinate-issues",
        query_string={"reason": "country_mismatch"},
        headers={"Accept-Language": locale},
    )
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    parsed = ReasonOptions()
    parsed.feed(html)
    assert parsed.select["translate"] == "no"
    assert "notranslate" in parsed.select["class"].split()
    attrs, label = parsed.options["country_mismatch"]
    assert "selected" in attrs
    assert label.strip() == LABELS[locale]["Mismatch"]
    assert "default_coordinates" in parsed.options
    assert "reason=country_mismatch" in html  # filtered CSV link


@pytest.mark.parametrize("locale", ["de", "es"])
def test_localized_label_is_normalized_to_code(client, locale):
    rows = csv_rows(client, locale, reason=LABELS[locale]["Mismatch"], actual_country="DE")
    assert [row["sample_display"] for row in rows] == ["AAAA-1111", "CCCC-3333"]


def test_unknown_reason_does_not_return_unfiltered_rows(client):
    assert csv_rows(client, "de", reason="unknown") == []


@pytest.mark.parametrize("locale", ["en", "de", "es"])
def test_boundary_issue_is_grouped_with_mismatch(client, locale):
    rows = csv_rows(client, locale, reason="country_mismatch")
    assert len(rows) == 3
    row = next(r for r in rows if r["sample_display"] == "DDDD-4444")
    assert row["reason_display"] == "country_mismatch"
    assert row["reason_detail"] == "outside_country_boundary"
    assert row["coordinate_check_reason"] == "outside_country_boundary"
    assert row["actual_cc_distance_m"] == "150000"
    assert row["actual_cc_boundary_status"] == "outside_tolerance"
    assert row["actual_cc"] == row["planned_iso2"] == "LY"

    response = client.get("/coordinate-issues",
                          query_string={"reason": "country_mismatch"},
                          headers={"Accept-Language": locale})
    assert response.status_code == 200
    html = response.get_data(as_text=True)
    assert "150.00 km" in html
    assert LABELS[locale]["Too far from country boundary"] in html
    parsed = ReasonOptions()
    parsed.feed(html)
    assert "outside_country_boundary" not in parsed.options
    attrs, label = parsed.options["country_mismatch"]
    assert "selected" in attrs
    assert label.strip() == LABELS[locale]["Mismatch"]

    # Old bookmarks and translated labels continue working as grouped aliases.
    for reason in ("outside_country_boundary", LABELS[locale]["Too far from country boundary"],
                   LABELS[locale]["Mismatch"]):
        assert csv_rows(client, locale, reason=reason) == rows
    only_ly = csv_rows(client, locale, reason="country_mismatch", actual_country="LY")
    assert [r["sample_display"] for r in only_ly] == ["DDDD-4444"]


def test_distance_issue_does_not_enable_planned_country_correction():
    # The grouped display code must not drive the planned-country edit control.
    template = (ROOT / "echorepo/templates/coordinate_issues.html").read_text()
    assert "r.reason_detail == 'country_mismatch' and can_edit_coordinate_issues" in template
