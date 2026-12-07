import pytest
from echorepo.services.coordinate_boundary_qa import boundary_metadata, country_qa_reason


@pytest.mark.parametrize("status,source,country,planned,expected", [
    ("inside_polygon", "geoboundaries_exact", "LY", {"LY"}, (False, "ok")),
    ("within_tolerance", "geoboundaries_nearest", "LY", {"LY"}, (False, "ok")),
    ("inside_polygon", "geoboundaries_exact", "LY", {"IT"}, (True, "country_mismatch")),
    ("outside_tolerance", "reverse_geocoder", "LY", {"LY"}, (True, "outside_country_boundary")),
    ("outside_tolerance", "reverse_geocoder", "LY", {"IT"}, (True, "outside_country_boundary")),
    ("outside_tolerance", "", "", set(), (True, "outside_country_boundary")),
    ("unverified", "reverse_geocoder", "LY", {"LY"}, (True, "country_boundary_unverified")),
    ("lookup_failed", "", "", {"LY"}, (True, "country_lookup_failed")),
    ("", "", "", {"LY"}, (True, "country_not_found")),
    ("inside_polygon", "geoboundaries_exact", "LY", set(), (False, "no_planned_country_for_qr")),
])
def test_reason(status, source, country, planned, expected):
    assert country_qa_reason({
        "actual_cc": country, "actual_cc_source": source,
        "actual_cc_boundary_status": status,
    }, planned) == expected


def test_new_and_legacy_metadata():
    assert boundary_metadata({"country_source": "reverse_geocoder"})["boundary_status"] == "unverified"
    exact = boundary_metadata({"country_source": "naturalearth_exact", "country_code": "ES"})
    assert exact == {"boundary_status": "inside_polygon", "distance_to_country_m": 0.0,
                     "nearest_polygon_country_code": "ES"}
    new = boundary_metadata({"country_source": "reverse_geocoder",
                             "boundary_status": "outside_tolerance",
                             "distance_to_country_m": 150000,
                             "nearest_polygon_country_code": "LY"})
    assert new["distance_to_country_m"] == 150000
    assert new["boundary_status"] == "outside_tolerance"
    assert boundary_metadata({"country_lookup_note": "country_resolver_service_failed: timeout"})["boundary_status"] == "lookup_failed"
    assert boundary_metadata({"distance_to_country_m": "NaN"})["distance_to_country_m"] is None
