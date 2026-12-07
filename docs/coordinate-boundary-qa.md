# Metric coordinate boundary QA

Deploy the companion coord-country-resolver PR first. Its default maximum
distance is 10000 m; set COUNTRY_LOOKUP_TOLERANCE_M in the resolver's .env.
The new fields are carried through both enrichment entry points. Old resolver
reverse-geocoding results become country_boundary_unverified rather than passing
QA without distance evidence. Exact and nearest legacy matches remain accepted.
A technical lookup failure is distinct from being beyond the distance limit.
Existing manual approvals and filtering settings remain in force.

The primary QA reason prioritizes geographical validity; a separate
coordinate_country_mismatch column records country disagreement (including
disagreement with a reverse-geocoder suggestion). The new UI columns show the
method, status and distance to the nearest eligible polygon, not the settlement.

In /coordinate-issues, outside_country_boundary is grouped under country_mismatch
for the Issue type dropdown, row count and CSV export (reason_display). The
original reason remains in reason_detail and coordinate_check_reason, so no
geographical diagnostics are lost. Older outside_country_boundary links open
the grouped mismatch filter. Planned-country correction is offered only for
actual country mismatches, not merely distance failures. Existing generated
QA files work without another enrichment run. The raw enrichment reason and
canonical QA status are intentionally unchanged.

Before running production enrichment, use the read-only audit below on the
existing annotated CSV from a restricted shell. Compare distances and evaluate
the effect of lower thresholds. Do not publish exact coordinates.

```bash
docker exec -i echorepo-lite python - <<'PY'
import os
import pandas as pd
import requests
df = pd.read_csv("/data/coordinate_check_annotated.csv", low_memory=False)
df = df[df.actual_cc_source.fillna("").str.endswith("_nearest") |
        df.actual_cc_source.eq("reverse_geocoder")]
url = os.environ.get("COUNTRY_RESOLVER_URL", "http://127.0.0.1:8010/resolve")
batch = os.environ.get("COUNTRY_RESOLVER_BATCH_URL", url.rsplit("/", 1)[0] + "/resolve-batch")
points = [{"id": str(r.QR_qrCode), "lat": r.GPS_lat, "lon": r.GPS_long}
          for r in df.itertuples()]
response = requests.post(batch, json={"points": points}, timeout=180)
response.raise_for_status()
results = pd.DataFrame(response.json()["results"])
print(results[["id", "country_code", "boundary_status", "distance_to_country_m",
               "nearest_polygon_country_code"]].to_string(index=False))
for metres in (100, 500, 1000, 2000, 5000, 10000):
    print(metres, int((results.distance_to_country_m > metres).sum()))
PY
```

Check /coordinate-issues after the scheduled enrichment regenerates the QA CSV.
No new database migration is required. No coordinates are automatically moved.
