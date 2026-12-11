# Repository overview: echorepo-lite

## Flask markers found

- run.py
- static/

## Route decorator fragments (best-effort; prefixes and permissions not resolved)

- `/debug/whoami`  _(in echorepo/__init__.py)_
- `/i18n/check-overrides`  _(in echorepo/__init__.py)_
- `/i18n/debug`  _(in echorepo/__init__.py)_
- `/i18n/labels.js`  _(in echorepo/__init__.py)_
- `/i18n/labels.json`  _(in echorepo/__init__.py)_
- `/i18n/probe-json`  _(in echorepo/__init__.py)_
- `/i18n/probe-tpl`  _(in echorepo/__init__.py)_
- `/diag/oidc`  _(in echorepo/auth/routes.py)_
- `/internal/jupyter-auth`  _(in echorepo/auth/routes.py)_
- `/internal/jupyterhub-auth`  _(in echorepo/auth/routes.py)_
- `/login`  _(in echorepo/auth/routes.py)_
- `/login`  _(in echorepo/auth/routes.py)_
- `/logout`  _(in echorepo/auth/routes.py)_
- `/password-reset`  _(in echorepo/auth/routes.py)_
- `/sso/callback`  _(in echorepo/auth/routes.py)_
- `/sso/login`  _(in echorepo/auth/routes.py)_
- `/<lang_code>`  _(in echorepo/i18n.py)_
- `/download/sample_csv`  _(in echorepo/routes/api.py)_
- `/others_geojson`  _(in echorepo/routes/api.py)_
- `/user_geojson`  _(in echorepo/routes/api.py)_
- `/user_geojson_debug`  _(in echorepo/routes/api.py)_
- `/biodiversity/raw/all.zip`  _(in echorepo/routes/data_api.py)_
- `/biodiversity/uploads`  _(in echorepo/routes/data_api.py)_
- `/biodiversity/uploads/<uuid:job_id>`  _(in echorepo/routes/data_api.py)_
- `/canonical/all.zip`  _(in echorepo/routes/data_api.py)_
- `/canonical/map.count`  _(in echorepo/routes/data_api.py)_
- `/canonical/map.geojson`  _(in echorepo/routes/data_api.py)_
- `/canonical/sample_biodiversity`  _(in echorepo/routes/data_api.py)_
- `/canonical/sample_images`  _(in echorepo/routes/data_api.py)_
- `/canonical/sample_parameters`  _(in echorepo/routes/data_api.py)_
- `/canonical/samples`  _(in echorepo/routes/data_api.py)_
- `/canonical/samples/count`  _(in echorepo/routes/data_api.py)_
- `/canonical/snapshot/all.zip`  _(in echorepo/routes/data_api.py)_
- `/canonical/zenodo_bundle.zip`  _(in echorepo/routes/data_api.py)_
- `/lab-enrichment`  _(in echorepo/routes/data_api.py)_
- `/ping`  _(in echorepo/routes/data_api.py)_
- `/samples`  _(in echorepo/routes/data_api.py)_
- `/samples/count`  _(in echorepo/routes/data_api.py)_
- `/issues`  _(in echorepo/routes/errors.py)_
- `/issues/fix-coords`  _(in echorepo/routes/errors.py)_
- `/issues/why`  _(in echorepo/routes/errors.py)_
- `/admin`  _(in echorepo/routes/i18n_admin.py)_
- `/admin/manual_set`  _(in echorepo/routes/i18n_admin.py)_
- `/admin/set`  _(in echorepo/routes/i18n_admin.py)_
- `/labels.js`  _(in echorepo/routes/i18n_admin.py)_
- `/set-lang/<lang_code>`  _(in echorepo/routes/lang.py)_
- `/exports/canonical/<date>/<filename>`  _(in echorepo/routes/storage.py)_
- `/exports/canonical/<filename>`  _(in echorepo/routes/storage.py)_
- `/storage/<path:relpath>`  _(in echorepo/routes/storage.py)_
- `/`  _(in echorepo/routes/web.py)_
- `/admin/usage`  _(in echorepo/routes/web.py)_
- `/coordinate-issues`  _(in echorepo/routes/web.py)_
- `/coordinate-issues/accept-country`  _(in echorepo/routes/web.py)_
- `/coordinate-issues/approve`  _(in echorepo/routes/web.py)_
- `/coordinate-issues/fix-coords`  _(in echorepo/routes/web.py)_
- `/coordinate-issues/planned/download`  _(in echorepo/routes/web.py)_
- `/coordinate-issues/planned/upload`  _(in echorepo/routes/web.py)_
- `/download/all_csv`  _(in echorepo/routes/web.py)_
- `/download/canonical/<dataset>.xlsx`  _(in echorepo/routes/web.py)_
- `/download/canonical/<date>/<filename>`  _(in echorepo/routes/web.py)_
- `/download/canonical/all.zip`  _(in echorepo/routes/web.py)_
- `/download/canonical/sample_biodiversity.csv`  _(in echorepo/routes/web.py)_
- `/download/canonical/sample_images.csv`  _(in echorepo/routes/web.py)_
- `/download/canonical/sample_parameters.csv`  _(in echorepo/routes/web.py)_
- `/download/canonical/samples.csv`  _(in echorepo/routes/web.py)_
- `/download/csv`  _(in echorepo/routes/web.py)_
- `/download/sample_csv`  _(in echorepo/routes/web.py)_
- `/download/xlsx`  _(in echorepo/routes/web.py)_
- `/explore`  _(in echorepo/routes/web.py)_
- `/i18n/labels`  _(in echorepo/routes/web.py)_
- `/lab-import-auto`  _(in echorepo/routes/web.py)_
- `/lab-upload`  _(in echorepo/routes/web.py)_
- `/labels`  _(in echorepo/routes/web.py)_
- `/my`  _(in echorepo/routes/web.py)_
- `/my/map/owned-ids`  _(in echorepo/routes/web.py)_
- `/privacy/accept`  _(in echorepo/routes/web.py)_
- `/public/others_geojson`  _(in echorepo/routes/web.py)_
- `/public/sample_image/<sample_id>`  _(in echorepo/routes/web.py)_
- `/public/sample_piechart/<sample_id>`  _(in echorepo/routes/web.py)_
- `/publications/zenodo`  _(in echorepo/routes/web.py)_
- `/search`  _(in echorepo/routes/web.py)_

## Directory tree (depth ≤ 4)

```
├── .github
│   └── .github/workflows
├── data
│   └── .gitkeep
├── docs
│   ├── ECHOREPO_API_Data_Guide_v4.html
│   ├── ECHOREPO_API_Data_Guide_v4.md
│   ├── ECHOREPO_Architecture.md
│   ├── ECHOREPO_Data_API_Guide_v3.html
│   ├── ECHOREPO_Data_API_Guide_v3.md
│   ├── ECHOREPO_Zenodo_Sync_API_Guide_v1.md
│   ├── R7_1_PHASE2.md
│   ├── R7_1_PHASE2_MATRIX.json
│   ├── R7_1_PHASE3.md
│   ├── R7_1_PHASE3_MATRIX.json
│   ├── R7_1_PHASE4.md
│   ├── R7_1_PHASE4_EXTERNAL.json
│   ├── R7_1_PHASE4_LINKS.json
│   ├── R7_1_VALIDATION.md
│   ├── R7_1_VALIDATION_MATRIX.json
│   ├── R7_3_CODESIGN_REGISTER.md
│   ├── R7_3_CODESIGN_TRACEABILITY.md
│   ├── R7_3_HARDENING.md
│   ├── R7_3_PHASE2.md
│   ├── R7_3_PHASE2_RESULTS.md
│   ├── R7_3_PHASE3.md
│   ├── R7_3_PHASE3_RESULTS.md
│   ├── R7_3_PHASE4.md
│   ├── R7_3_PHASE4_RESULTS.md
│   ├── R7_3_PHASE5.md
│   ├── R7_3_PHASE5_RESULTS.md
│   ├── R7_3_QUALITY_ASSESSMENT.md
│   ├── R7_3_QUALITY_MATRIX.json
│   ├── R7_3_SECURITY_REVIEW.md
│   ├── R7_3_USER_SURVEY.md
│   ├── README.md
│   ├── RELEASING.md
│   ├── RO4_1_PHASE1.md
│   ├── RO4_1_PHASE1_RESULTS.md
│   ├── RO4_1_PHASE2_RESULTS.md
│   ├── RO4_1_PHASE3_RESULTS.md
│   ├── RO4_4_PHASE1.md
│   ├── RO4_4_PHASE2.md
│   ├── RO4_4_SERVICE_DOSSIERS.md
│   ├── SERVER_SESSION_ROLLOUT.md
│   ├── biodiversity_api_upload.md
│   ├── biodiversity_image_generation.md
│   ├── biodiversity_zenodo_publication.md
│   ├── canonical_export_formats.md
│   ├── coordinate-boundary-qa.md
│   ├── faprotax_r_streaming.md
│   ├── faprotax_streaming.md
│   ├── filtered_exports.md
│   ├── free_text_translation.md
│   ├── funguild_numerical_export.md
│   ├── guild_publication_candidates.md
│   ├── guild_publication_phase_a.md
│   ├── guild_zenodo_release.md
│   ├── streaming_biodiversity_import.md
│   ├── translate_all.html
│   └── translate_all.md
├── echorepo
│   ├── echorepo/auth
│   ├── echorepo/routes
│   ├── echorepo/services
│   ├── echorepo/templates
│   ├── echorepo/translations
│   ├── echorepo/utils
│   ├── __init__.py
│   ├── analytics.py
│   ├── config.py
│   ├── extensions.py
│   ├── http_security.py
│   ├── i18n.py
│   ├── server_sessions.py
│   └── wsgi.py
├── jupyter
│   └── jupyter/custom
├── jupyterhub
│   ├── Dockerfile
│   ├── README.md
│   ├── jupyterhub_config.py
│   ├── nginx-research-hub.conf.example
│   ├── research-api.conf
│   └── singleuser.Dockerfile
├── keys
│   └── .gitkeep
├── metadata
│   ├── metadata/biodiversity
│   └── metadata/canonical
├── migrations
│   └── migrations/postgres
├── notebooks
│   ├── notebooks/analyses
│   ├── notebooks/docs
│   ├── notebooks/exports
│   ├── notebooks/lib
│   ├── notebooks/templates
│   └── README.md
├── patch_payload
│   └── planned_country_corrections.py
├── patches
│   └── .gitkeep
├── scripts
│   ├── .gitkeep
│   ├── cleanup_biodiversity_global_1pct.sql
│   ├── cleanup_biodiversity_unassigned.sql
│   ├── compile_translations.sh
│   ├── feature.sh
│   ├── make_release.sh
│   ├── prune_stale_biodiversity_raw.sh
│   ├── publish_biodiversity_staged.sh
│   ├── publish_biodiversity_zenodo.sh
│   ├── publish_zenodo_bundle.sh
│   ├── reset_biodiversity_postgres.sql
│   ├── run_pg_migrations.py
│   ├── run_soil_normalization.sh
│   ├── start_translate_containers.sh
│   ├── stop_translate_containers.sh
│   ├── translate_all.sh
│   ├── translate_data.sh
│   ├── update_biodiversity_zenodo.sh
│   ├── update_zenodo_bundle.sh
│   ├── verify_biodiversity_after_reimport.sql
│   └── wait_for_postgres.py
├── static
│   ├── static/css
│   ├── static/fonts
│   ├── static/geo
│   ├── static/img
│   ├── static/js
│   ├── static/privacy
│   └── soil_classifications_i18n.json
├── storage
│   └── .gitkeep
├── streamlit
│   ├── Dockerfile
│   ├── requirements.txt
│   └── streamlit_app.py
├── tests
│   ├── tests/e2e
│   ├── tests/integration
│   ├── test_biodiversity_api_upload.py
│   ├── test_biodiversity_guild_plot_labels.py
│   ├── test_biodiversity_large_import.py
│   ├── test_biodiversity_queue_integration.py
│   ├── test_biodiversity_split_optimizations.py
│   ├── test_biodiversity_split_parts.py
│   ├── test_biodiversity_split_progress.py
│   ├── test_canonical_download_menu.py
│   ├── test_canonical_export_formats.py
│   ├── test_coordinate_boundary_qa.py
│   ├── test_coordinate_issue_locale.py
│   ├── test_faprotax_r_streaming.R
│   ├── test_faprotax_streaming.py
│   ├── test_filtered_exports.py
│   ├── test_free_text_translation.py
│   ├── test_funguild_numerical_export.py
│   ├── test_guild_publication_audit.py
│   ├── test_jupyterhub_auth.py
│   ├── test_loess_converter.py
│   ├── test_loess_i18n.py
│   ├── test_loess_installer.py
│   ├── test_loess_my_attribution.py
│   ├── test_loess_photo_urls.py
│   ├── test_manual_en_admin.py
│   ├── test_manual_en_postgres.py
│   ├── test_photo_descriptions.py
│   ├── test_prepare_guild_publication.py
│   ├── test_publish_guilds_to_zenodo.py
│   ├── test_r71_api_web.py
│   ├── test_r71_data_contracts.py
│   ├── test_r71_phase2_guard.py
│   ├── test_r71_phase3_guard.py
│   ├── test_r71_phase4_report.py
│   ├── test_r71_research.py
│   ├── test_r71_storage_lab.py
│   ├── test_r73_hardening.py
│   ├── test_r73_maintenance.py
│   ├── test_r73_phase2.py
│   ├── test_r73_phase3.py
│   ├── test_r73_phase4.py
│   ├── test_r73_phase5.py
│   ├── test_refresh_loess_geojson.py
│   ├── test_ro41_coverage.py
│   ├── test_ro41_inventory.py
│   ├── test_server_sessions.py
│   └── test_translation_display.py
├── tools
│   ├── tools/sql
│   ├── apply_loess_overlay.py
│   ├── auto_translate.py
│   ├── backfill_biodiversity_raw.py
│   ├── backfill_soil_categories.py
│   ├── benchmark_biodiversity_split.py
│   ├── build_loess_geojson.py
│   ├── check_lab_enrichment_qrs.py
│   ├── cleanup_firestore_observations.py
│   ├── consume_biodiversity_jobs.py
│   ├── create_funguild_db_once.sh
│   ├── create_indexes.py
│   ├── delete_firestore_samples_by_qr.py
│   ├── diagnose_planned_import.py
│   ├── enrich_loess_photo_urls.py
│   ├── export_firebase_qr_duplicates.py
│   ├── export_funguild_profiles.py
│   ├── faprotax_16S_functional_profile.R
│   ├── faprotax_streaming.py
│   ├── find_default_coords.py
│   ├── firebase_kc_sync.py
│   ├── generate_biodiversity_piecharts.py
│   ├── generate_biodiversity_piecharts_detached.sh
│   ├── guild_publication_audit.py
│   ├── i18n_override.py
│   ├── import_biodiversity_large.py
│   ├── index_biogeographical_regions.py
│   ├── install_map_soil_localization.py
│   ├── loess_photo_probe.py
│   ├── make_repo_overview.py
│   ├── normalize_soil_classifications.py
│   ├── patch_map_soil_classifications.py
│   ├── prepare_biogeo_overlay.py
│   ├── prepare_guild_publication.py
│   ├── prepare_split_biodiversity_for_echorepo_premin10.py
│   ├── privacy_redact.py
│   ├── publish_api_file_to_zenodo.py
│   ├── publish_biodiversity_to_zenodo.py
│   ├── publish_guilds_to_zenodo.py
│   ├── pull_and_enrich_samples.py
│   ├── pull_and_enrich_samples_noblur.py
│   ├── r71_phase2_guard.py
│   ├── r71_phase2_report.py
│   ├── r71_phase3_guard.py
│   ├── r71_phase3_report.py
│   ├── r71_phase4_report.py
│   ├── r71_validation_report.py
│   ├── r73_data_quality.py
│   ├── r73_interoperability.py
│   ├── r73_performance.py
│   ├── r73_security.py
│   ├── r73_ux.py
│   ├── redact_minio_images.py
│   ├── refresh_loess_geojson.py
│   ├── refresh_sqlite.py
│   ├── retranslation_journal.py
│   ├── ro41_coverage.py
│   ├── ro41_inventory.py
│   ├── run_sql.py
│   ├── run_sql_pg.py
│   ├── translate_free_text_en.py
│   ├── translate_pg_en.py
│   └── validate_echorepo_bundle.py
├── .dockerignore
├── .env.example
├── .env_zenodo.example
├── .env_zenodo_biodiversity.example
├── .gitignore
├── .pre-commit-config.yaml
├── CITATION.cff
├── Dockerfile
├── Dockerfile.i18n
├── LICENSE
├── Makefile
├── README.md
├── RELEASE_NOTES_v0.3.0.md
├── RELEASE_NOTES_v0.4.0.md
├── REPO_OVERVIEW.md
├── apply_lazy_map.py
├── babel.cfg
├── docker-compose.dev.yml
├── docker-compose.jupyter.yml
├── docker-compose.jupyterhub.yml
├── docker-compose.prod.yml
├── docker-compose.storage.yml
├── docker-compose.streamlit.yml
├── docker-compose.yml
├── project_paths.py
├── pyproject.toml
├── requirements-dev.txt
├── requirements.txt
├── restart_only_backend_prod.sh
├── run.py
├── start_dev.sh
├── start_prod.sh
├── stop_dev.sh
└── stop_prod.sh
```
