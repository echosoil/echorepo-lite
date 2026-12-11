# Releasing ECHOREPO Lite

A GitHub software release is separate from production deployment and from publication of a new Zenodo research dataset. Use a normal clean development checkout, not the running production directory. Current candidate: **v0.4.0**, following published v0.3.0 (30 October 2026). See [release notes](../RELEASE_NOTES_v0.4.0.md).

## 1. Prepare and review

- [ ] Merge the release-preparation PR into develop after review. Verify README, repository review, docs index, release notes, MIT licence, and version alignment in pyproject.toml and CITATION.cff.
- [ ] Review the change set since v0.3.0, including source, dependency pins, migrations, Compose files, generated assets and data/privacy/licence risks. No tracked secrets, private data, exact participant coordinates, runtime databases or publication credentials.
- [ ] Run applicable workflows on the candidate commit. The R7-1 workflow has path filters, so a docs-only PR may not trigger it. Manually dispatch it on the candidate branch where supported. Inspect actual jobs and preserve results; no skipped run is a pass. Review biodiversity, guild and other relevant workflows independently.
- [ ] Test in an isolated Python 3.11 environment using the commands in [R7-1 validation](R7_1_VALIDATION.md) and the [workflow](../.github/workflows/r7-1-validation.yml). Never enable live-test gates against production to complete this checklist.
- [ ] Rebuild and smoke-test the candidate in staging with isolated credentials, database and storage. Confirm login/logout, session migration, permissions, public and personal maps, LOESS toggle, search/CSV/Excel, geographic QA, image access, worker queue, translation protections and optional research services.
- [ ] Verify fresh and upgrade migration paths, resolver compatibility, app/worker startup, persistent volumes, backups and restoration procedure. Check release-note limitations.
- [ ] Download a canonical machine bundle from approved staging and run the validator; review warnings. If testing Zenodo publication, use the dry-run/sandbox paths and independently check target/credentials. Do not publish production datasets as part of software release.
- [ ] Record tested SHA, environment, CI links, artifact hashes, staging checks, outstanding issues and reviewer approval in a private release evidence register. Do not claim historical results as fresh tests.

~~~bash
git fetch origin --tags
git log --oneline v0.3.0..origin/develop
git diff --stat v0.3.0..origin/develop
git status --short
python -m compileall -q echorepo tools scripts
python tools/validate_echorepo_bundle.py /path/to/approved/canonical_all.zip
~~~

## 2. Promote the reviewed candidate to main

Open a develop-to-main PR (or follow the approved normal merge process) after candidate checks. Do not use a squash merge for this promotion if preserving branch ancestry is required. Review conflicts explicitly and verify that the final main tree matches the tested develop candidate or re-test intentional differences.

~~~bash
git fetch origin --tags
git switch main
git pull --ff-only origin main
git status --short
git diff --stat origin/develop origin/main
git rev-parse HEAD
git rev-parse origin/main
~~~

Require a clean checkout, matching remote SHA, and evidence for the final commit/tree. If main and develop differ unexpectedly, stop and investigate. Do not tag an unrelated local commit.

## 3. Create an immutable software tag and draft release

Only after checks and approval, from the reviewed main checkout:

~~~bash
TAG=v0.4.0
git fetch origin --tags
git tag -l "$TAG"
git ls-remote --tags origin "refs/tags/$TAG"
~~~

Both tag lookups must be empty for a new release. Otherwise stop; never move a published tag. Confirm pyproject.toml and CITATION.cff both say 0.4.0.

~~~bash
git tag -a "$TAG" -m "ECHOREPO Lite v0.4.0"
git push origin "refs/tags/$TAG"
gh release create "$TAG" \
  --repo echosoil/echorepo-lite \
  --verify-tag --draft \
  --title "ECHOREPO Lite v0.4.0 — research workflows, data quality and interoperability" \
  --notes-file RELEASE_NOTES_v0.4.0.md
~~~

Alternatively use [GitHub Releases](https://github.com/echosoil/echorepo-lite/releases/new), select the existing annotated tag, paste the reviewed notes and save as draft. Confirm the full changelog link, tag commit, source ZIP/tar.gz and licence/citation files. No runtime database or data archive is required. Optional checksums or build artifacts must correspond to this tag and be explicitly described. Publish as latest stable release only after approval; use prerelease designation if appropriate.

## 4. Verify Zenodo software archive

Before publishing the GitHub release, confirm the repository's Zenodo GitHub integration is enabled if automatic archiving is intended. After publishing, verify a software record for v0.4.0, matching source version, author, licence and title. Record the version DOI in the GitHub release and external citations. Do not invent a DOI, use a dataset DOI for software or modify the published tag to insert an assigned DOI. If no record appears, inspect integration status and resolve the archive separately.

## 5. Production deployment is independent

`scripts/make_release.sh` operates on the production checkout, merges remote develop, and pushes a date-based tag. It preserves the production .env and does not manage containers. Do not run it solely to create this semantic-version GitHub release. Deploy the reviewed tag through your normal controlled process, ensuring environment-specific configuration, compatible external resolver and backups. Verify the actual deployed image SHA, app/worker health, auth, migrations, and representative requests. Record deployment separately from source publication.

Rollback requires the previous image/configuration and a migration-aware data recovery plan. A Git tag rollback does not undo schema changes, coordinate corrections, imports, publication or translation writes.
