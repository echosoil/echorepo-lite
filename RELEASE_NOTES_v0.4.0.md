# ECHOREPO Lite v0.4.0 — research workflows, data quality and interoperability

Feature release following [v0.3.0 (30 October 2026)](https://github.com/echosoil/echorepo-lite/releases/tag/v0.3.0). ECHOREPO Lite supports the ECHO soil citizen-science project. This release extends the research-data infrastructure, with improvements to data exports, geographic QA, biodiversity processing, translation, security and validation.

## Highlights

- **Research-ready downloads:** consistent UTF-8 CSV quoting including multiline observations; Excel exports with separate metadata and literal text cells; filtered ZIP with six CSV resources, README and metadata.json; grouped download actions. (#59–61)
- **Geographic data quality:** improved coordinate correction and planned-country workflows, locale-independent filtering, metric boundary QA with companion resolver, and grouping of out-of-boundary records under country mismatch without losing diagnostic reasons. (#3, #62–64)
- **Cross-project map discovery:** configurable LOESS survey overlay, photo links, refresh tooling, attribution and localisation on public and personal maps.
- **Scalable biodiversity processing:** archive-free streaming imports, gzip API uploads split by sample columns, asynchronous disk-backed queue, memory-bounded Python/R FAPROTAX processing, FUNGuild numerical profiles and corrected chart annotation coverage. (#6–16, #43–45)
- **FAIR derived-data publication:** validated candidate bundles with CSVW/provenance, reviewed plan fingerprints, separate stage/publish actions, production/sandbox separation, version state, curator metadata and funding support. (#46, #50, #53, #55)
- **Multilingual data stewardship:** country-guided free-text translation, original-first display, preservation of photo options, controlled retranslation with backup/resume and permanently protected human corrections. (#47–49, #51–52, #54, #56)
- **Security and research:** optional PostgreSQL-backed browser sessions, runtime dependency and HTTP protection updates, notebook documentation, optional JupyterHub pilot alongside Jupyter and Streamlit. (#5, #31–32)
- **Validation and interoperability:** requirements-linked R7-1 regression and browser tooling; R7-3 quality, performance, security, interoperability and usability evidence; RO4-1 inventory and RO4-4 service-readiness dossiers. (#18–42, #57–58)

## Upgrade and compatibility

- Back up PostgreSQL, MinIO, private configuration, queue files and publication state before deployment. Review migrations for biodiversity import jobs, web sessions and protected English translations (20261117, 20261120, 20261126). Rebuild app and worker together; verify migration ledger and health before opening traffic.
- Review ECHOREPO_SESSION_STORAGE, PLANNED_COUNTRY_SOURCE and LOESS_OVERLAY_ENABLED. The example environment is not production configuration. Use the [session rollout](docs/SERVER_SESSION_ROLLOUT.md) and [hardening guide](docs/R7_3_HARDENING.md).
- Deploy a compatible country resolver before enabling refreshed boundary QA; see [coordinate boundary QA](docs/coordinate-boundary-qa.md). UI grouping is not a rewrite of raw QA reasons or canonical status.
- API machine ZIP remains six header-first CSVs. Filtered browser ZIP consumers must select CSV entries, not assume all entries are CSV, and remove old preamble skips. Existing stored snapshots/depositions are not rewritten. Excel has explicit size limits; use CSV for precision and large files.
- Biodiversity uploads must contain complete retained OTUs for disjoint sample columns; splitting by OTU rows can replace existing current-source aggregates. Review [upload guide](docs/biodiversity_api_upload.md) before importing.
- New dataset publication, retranslation, coordinate corrections and production deployment are separate authorised operations; none is performed simply by releasing this source code.

## Evidence and limitations

Historical R7-1 browser observations report 14/14 required and 4/4 optional checks passed; this is not fresh acceptance of the tagged commit or certification. R7-3 and RO4 evidence is bounded to the recorded baselines. SoilWise discovery is not proof of direct EUSO indexing, downstream CSVW processing or formal EOSC service integration. FAPROTAX/FUNGuild predictions are not direct activity measurements; retain reference/licence review gates.

See the [repository review](REPO_OVERVIEW.md), [documentation index](docs/README.md) and [release procedure](docs/RELEASING.md) for verification. The maintainer must complete release checks before publishing.

## Citation and licence

MIT-licensed software; see [CITATION.cff](CITATION.cff). ECHO — Horizon Europe grant 101112869. Cite the version-specific software archive DOI once assigned by Zenodo; cite analysed research datasets separately.

**Full changelog:** https://github.com/echosoil/echorepo-lite/compare/v0.3.0...v0.4.0
