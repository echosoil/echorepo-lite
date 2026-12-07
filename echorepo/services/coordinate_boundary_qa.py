"""Shared country-boundary QA policy for both enrichment entry points."""
import math


def boundary_metadata(info):
    """Normalize new fields and infer only what the legacy API establishes."""
    source = str(info.get("country_source") or "").strip().lower()
    note = str(info.get("country_lookup_note") or "").strip()
    status = str(info.get("boundary_status") or "").strip()
    if not status:
        if source.endswith("_exact"):
            status = "inside_polygon"
        elif source.endswith("_nearest"):
            status = "within_tolerance"
        elif source == "reverse_geocoder":
            status = "unverified"
        elif note.startswith(("country_resolver_service_failed",
                              "country_resolver_service_disabled")):
            status = "lookup_failed"
    distance = info.get("distance_to_country_m")
    try:
        distance = float(distance)
        if not math.isfinite(distance) or distance < 0:
            distance = None
    except (TypeError, ValueError):
        distance = None
    if status == "inside_polygon" and distance is None:
        distance = 0.0
    nearest = str(info.get("nearest_polygon_country_code") or "").strip().upper()
    if not nearest and status in {"inside_polygon", "within_tolerance"}:
        nearest = str(info.get("country_code") or "").strip().upper()
    return {"boundary_status": status, "distance_to_country_m": distance,
            "nearest_polygon_country_code": nearest}


def country_qa_reason(row, planned):
    """Return one primary reason; retain country mismatch separately.

    Invalid/default coordinates are handled before this function. A suggested
    country must not override a failed geographical validation.
    """
    cc = str(row.get("actual_cc") or "").strip().upper()
    status = str(row.get("actual_cc_boundary_status") or "").strip()
    if status == "outside_tolerance":
        return True, "outside_country_boundary"
    if status == "lookup_failed":
        return True, "country_lookup_failed"
    if status == "unverified" or (
        not status and row.get("actual_cc_source") == "reverse_geocoder"
    ):
        return True, "country_boundary_unverified"
    if not cc:
        return True, "country_not_found"
    if planned and cc not in planned:
        return True, "country_mismatch"
    if not planned:
        return False, "no_planned_country_for_qr"
    return False, "ok"
