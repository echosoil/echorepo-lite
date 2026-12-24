# WI5-2 phase 1 | FAIR metadata inventory

From the repository root with Python 3.10+ and a fresh output directory:

```bash
python -m unittest discover -s tests -p test_fair_audit.py
python -m tools.fair_audit --zenodo --output "outputs/fair/$(date -u +%Y%m%dT%H%M%SZ)"
```

Reads public Zenodo records 23784504 (canonical), 22014977 (microbial) and
24572403 (FAPROTAX). Only JSON metadata is requested. The partner validation
subset is outside this KPI baseline. Reuse trusted local CSVW files offline:

```bash
python -m tools.fair_audit --csvw file.json --output outputs/fair/local
```

Keep baseline.json for comparisons and baseline.md for review. Exit 1 indicates
incomplete evidence. Missing or unsupported attachments do not count as zero
coverage. OBSERVED means the inline schema was readable. Check identifier_matches
separately. Local input identity requires independent verification.

Findability uses identifiers. Accessibility uses declared access and successful
metadata retrieval. Interoperability counts absolute HTTP(S) propertyUrl strings
per declared column occurrence, including keys. Local terms and templates need
review. Reusability records descriptions, licence, source and provenance filenames.
These signals cannot verify terminology, data access, lineage or FAIR compliance.
Use [R7-3](R7_3_PHASE4_RESULTS.md) for prior integrity tests and
[RO4-1](RO4_1_PHASE3_RESULTS.md) for historical provenance limitations.

## Canonical v12 observation, 24 December 2026

Offline file.json matched [Zenodo v12](https://zenodo.org/records/23784504)
published MD5 0a9007757529e27e6bb479276f52083a. The live API was unavailable
during this assessment. Other releases await a successful online run.

CSVW identifier: https://doi.org/10.5281/zenodo.23784504

CSVW licence: https://creativecommons.org/licenses/by/4.0/

CSVW source declared: True

| Table | Columns | Descriptions | Absolute property URIs |
| --- | ---: | ---: | ---: |
| analysis_methods.csv | 4 | 4 | 3 |
| parameter_definitions.csv | 6 | 6 | 4 |
| sample_biodiversity.csv | 10 | 10 | 8 |
| sample_images.csv | 9 | 9 | 9 |
| sample_parameters.csv | 9 | 9 | 7 |
| samples.csv | 26 | 26 | 20 |

Absolute property annotations: 51/64 (79.7%).

### Columns for semantic review

- analysis_methods.csv: method_code
- parameter_definitions.csv: parameter_code, method_code
- sample_biodiversity.csv: read_count, relative_abundance_pct
- sample_parameters.csv: parameter_code, method_code
- samples.csv: coordinate_obfuscation_radius_m, observations_orig, observations_en, metals_info_orig, metals_info_en, qa_status
