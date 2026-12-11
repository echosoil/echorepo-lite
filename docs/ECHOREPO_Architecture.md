# ECHOREPO Lite architecture

Source baseline: [d512b64](https://github.com/echosoil/echorepo-lite/tree/d512b64cf2525da3b63bdf7400d76819c1165019), reviewed 11 December 2026. This describes this repository, not all ECHO infrastructure or a verified production topology.

## Data flow and trust boundaries

~~~mermaid
flowchart TD
    Mobile[External ECHO mobile app] --> Firebase[External Firebase / Firestore]
    Firebase --> Ingest[Ingestion and enrichment tools]
    Resolver[External country resolver] --> Ingest
    Ingest --> PG[(PostgreSQL 16)]
    Ingest --> Files[Controlled local files]
    Browser[Browser] --> Edge[Deployment reverse proxy]
    Client[API client] --> Edge
    Edge --> Flask[Flask / Gunicorn]
    Keycloak[External Keycloak] <--> Flask
    Flask <--> PG
    Flask <--> MinIO[(MinIO / S3-compatible storage)]
    Flask --> Queue[Disk-backed biodiversity queue]
    Queue --> Worker[Biodiversity worker]
    Worker --> PG
    Translation[LibreTranslate and translation tools] <--> PG
    Flask --> Canonical[Canonical CSV / ZIP and Excel]
    Canonical --> Publisher[Reviewed publication tools]
    Publisher --> Zenodo[Zenodo datasets]
    Zenodo -. catalogue harvesting .-> SoilWise[SoilWise]
    Research[Jupyter / Streamlit / optional JupyterHub] --> Flask
    LOESS[External LOESS survey source] --> Overlay[Optional GeoJSON overlay]
    Overlay --> Flask
~~~

Arrows show logical dependencies, not transport protocols, network accessibility or mandatory services. Reverse proxy, schedules, external infrastructure and production secrets are configured separately.

## Components and operational ownership

| Component | Responsibility |
| --- | --- |
| Flask application | App factory, routes, authentication, template rendering, canonical contracts, admin and privacy workflows. |
| PostgreSQL 16 | Structured observations and lab/biodiversity enrichment, planned-country data, optional server-side sessions; migrations run before application startup in deployment. |
| Local files and MinIO | Import staging, cached inputs, media and canonical snapshots depending on configuration. Preserve persistent mounts and access policies. |
| Firebase/Firestore and resolver | Upstream observations and geographic QA inputs; external dependencies, not provisioned by this repository. Exact coordinates require restricted access. |
| Biodiversity worker | Consumes queued uploads; per-sample/marker replacement semantics require disjoint sample-column parts with complete retained OTUs. |
| LibreTranslate | Optional English free-text backfill; UI translation catalogs and protected human edits have separate workflows. |
| Keycloak / web sessions | External OIDC identity; API-key access and other auth modes are route-specific. PostgreSQL sessions contain sensitive tokens; protect database and backups. |
| Research services | Existing Jupyter and Streamlit Compose overlays; separate JupyterHub pilot uses DockerSpawner, limited resources, isolated user network and read-only shared library. Not an automatic replacement for existing research services. |
| Publication tooling | Canonical, raw biodiversity and derived guild datasets have different release pipelines and state files. Source-code releases are independent. |

Base Compose declares the application, biodiversity worker, PostgreSQL, LibreTranslate and an i18n utility. Development/production overrides, optional storage and research overlays provide deployment-specific wiring. Review [Compose](../docker-compose.yml), [production override](../docker-compose.prod.yml), [.env.example](../.env.example) and [session rollout](SERVER_SESSION_ROLLOUT.md). Do not assume the reverse proxy or external services are included in those files.

## Public data and privacy

Canonical export contracts intentionally differ from internal storage names. The API bundle has six related CSV resources; Zenodo publication adds CSVW metadata. Image records reference URLs, not all image bytes; raw biodiversity and derived profiles are separate products. Public coordinates may be obfuscated; boundary QA and original coordinates are restricted workflows. Original free text and English translations have distinct fields. See [API guide](ECHOREPO_API_Data_Guide_v4.md) and [export formats](canonical_export_formats.md).

SoilWise discovery, downstream EUSO interoperability, and formal EOSC onboarding are separate external processes. No mTLS, message bus, Kubernetes/Helm, separate FastAPI services, availability SLA or formal EOSC integration is asserted by this source review. See [publication evidence](RO4_1_PHASE3_RESULTS.md) and [service readiness](RO4_4_PHASE2.md).
