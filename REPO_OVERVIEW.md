# ECHOREPO Lite — repository review and technical overview

Reviewed 11 December 2026 against [develop baseline d512b64](https://github.com/echosoil/echorepo-lite/tree/d512b64cf2525da3b63bdf7400d76819c1165019); release candidate v0.4.0. This is a source review, not a live deployment audit. The preceding published software release is [v0.3.0](https://github.com/echosoil/echorepo-lite/releases/tag/v0.3.0). See [release notes](RELEASE_NOTES_v0.4.0.md) and [release procedure](docs/RELEASING.md).

## Architecture at a glance

ECHOREPO Lite is the Flask/Gunicorn web and API layer for ECHO soil citizen science, with PostgreSQL 16, external Firebase/Firestore and Keycloak, S3-compatible MinIO storage, and optional research services. Scheduled ingestion/enrichment and publication are operator-managed. See the [architecture description](docs/ECHOREPO_Architecture.md) for boundaries and data flow.

## Repository map

| Area | Source of truth / entry point |
| --- | --- |
| App factory, settings, WSGI | [echorepo/](echorepo/), [run.py](run.py) |
| Authentication, sessions, response protections | [auth](echorepo/auth/), [server_sessions.py](echorepo/server_sessions.py), [http_security.py](echorepo/http_security.py) |
| Browser UI, REST API, storage | [routes](echorepo/routes/), [templates](echorepo/templates/), [static](static/) |
| Canonical data contracts and Excel | [canonical_exports.py](echorepo/services/canonical_exports.py), [canonical_xlsx.py](echorepo/services/canonical_xlsx.py), [metadata/canonical](metadata/canonical/) |
| PostgreSQL and migrations | [db.py](echorepo/services/db.py), [migrations](migrations/postgres/), [migration runner](scripts/run_pg_migrations.py) |
| Ingestion, geographic QA and translation | [tools](tools/), [services](echorepo/services/), [scripts](scripts/) |
| Microbial imports and queued jobs | [biodiversity_import.py](echorepo/services/biodiversity_import.py), [biodiversity_api_jobs.py](echorepo/services/biodiversity_api_jobs.py), [worker](tools/consume_biodiversity_jobs.py) |
| Deployment | [base Compose](docker-compose.yml), [dev](docker-compose.dev.yml), [prod](docker-compose.prod.yml), [Dockerfile](Dockerfile) |
| Research | [notebooks](notebooks/), [JupyterHub pilot](jupyterhub/), [Streamlit](streamlit/) |
| Validation and release | [tests](tests/), [workflows](.github/workflows/), [docs](docs/), [CITATION.cff](CITATION.cff) |

## Functional inventory

The following lists representative implemented routes, not an exhaustive permissions contract. Machine routes are mounted under /api/v1; browser downloads have different access and formatting semantics.

| Interface | Purpose |
| --- | --- |
| GET /api/v1/ping | Health check |
| GET /api/v1/canonical/samples, /api/v1/canonical/samples/count | Filtered observations and counts |
| GET /api/v1/canonical/sample_images, /api/v1/canonical/sample_parameters, /api/v1/canonical/sample_biodiversity | Linked resources |
| GET /api/v1/canonical/map.geojson, /api/v1/canonical/map.count | Map data and counts |
| GET /api/v1/canonical/all.zip | Authenticated six-table machine bundle |
| GET /api/v1/canonical/snapshot/all.zip | Operator snapshot workflow; may write storage |
| GET /api/v1/biodiversity/raw/all.zip | Raw biodiversity export |
| POST /api/v1/biodiversity/uploads; GET /api/v1/biodiversity/uploads/&lt;uuid:job_id&gt; | API-key upload of preprocessed parts and job status |
| POST /api/v1/lab-enrichment | Authorised lab data write |
| /explore, /my, /search | Map, personal records and search |
| /search?format=zip or xlsx | Filtered downloads |
| /download/canonical/&lt;dataset&gt;.xlsx, /download/canonical/all.zip | Authenticated human-facing downloads |
| /coordinate-issues | Geographic QA and controlled correction |
| /i18n/admin | Authorised translation maintenance |
| /publications/zenodo | Publication discovery |

Use [API guide v4](docs/ECHOREPO_API_Data_Guide_v4.md) for machine contracts, [export formats](docs/canonical_export_formats.md) and [filtered exports](docs/filtered_exports.md) for browser clients.

## Major changes since v0.3.0

- Geographic QA: live coordinate correction, PostgreSQL planned-country data, metric boundary checks with companion resolver, grouped mismatch presentation; optional LOESS observations on both maps.
- Data access: robust CSV quoting, header-first filtered ZIPs with separate provenance, Excel workbooks, grouped download menu.
- Biodiversity: streaming TSV/CSV processing, compressed sample-column uploads and disk-backed worker, memory-bounded FAPROTAX, FUNGuild numerical export, reviewed and hash-bound guild publication.
- Translation: original-first display, preserved option-only photo captions, country-guided language selection, controlled retranslation and protected administrator saves.
- Security and research: PostgreSQL session storage option, runtime hardening, notebook templates, optional isolated JupyterHub pilot alongside existing Jupyter/Streamlit.
- Validation and interoperability: R7-1 and R7-3 evidence tooling; RO4-1 publication inventory and RO4-4 service readiness assessment.

## Evidence and open operational risks

| Area | Current repository evidence / required action |
| --- | --- |
| R7-1 | [Phase 4](docs/R7_1_PHASE4.md) records operator-reported browser results (14 required + 4 optional). Retain JUnit evidence; external component acceptance remains open. |
| R7-3 | [Quality assessment](docs/R7_3_QUALITY_ASSESSMENT.md), [security](docs/R7_3_PHASE3_RESULTS.md), [interoperability](docs/R7_3_PHASE4_RESULTS.md), [usability](docs/R7_3_PHASE5_RESULTS.md) are dated, bounded observations, not certification or proof of this release. |
| RO4-1 | [Phase 3 results](docs/RO4_1_PHASE3_RESULTS.md) records pinned data versions and reported FAPROTAX publication. Distinguish SoilWise discovery, direct EUSO indexing and CSVW harvesting. FUNGuild rights review remains a gate. |
| RO4-4 | [Phase 2](docs/RO4_4_PHASE2.md) describes readiness and gaps; no formal EOSC service integration established in that evidence. |
| Deployment | Review migrations, PostgreSQL session settings, resolver compatibility, queue storage, auth and privacy configuration; verify staging before publishing/deploying. |

## Documentation maintenance

Start with the [documentation index](docs/README.md). Historical evidence and release notes are kept unchanged; do not silently replace measured baselines with live counts. This overview is maintained by review rather than generated from regex results. For a supplementary tracked-file and decorator inventory, run `python tools/make_repo_overview.py` (writes REPO_INVENTORY.md; not a runtime route or permission map). Review generated output before sharing or committing it.
