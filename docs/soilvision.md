# Optional SoilVision preview

Requires [SoilVision #30](https://github.com/echosoil/soil-color-orgc/pull/30)
on an approved, authenticated HTTPS pilot. Leave disabled until the transfer of
sample pixels has been approved. No database migration or write-back.

Pass these settings into the Flask container, not just the Compose shell.

- SOILVISION_ENABLED=1
- SOILVISION_ORIGIN=https://your-pilot.example.org (origin only)
- SOILVISION_USERNAME for a dedicated edge Basic Auth account
- SOILVISION_PASSWORD_FILE pointing to its read-only mounted secret
- SOILVISION_CA_FILE for a private CA bundle if needed

Never use the backend proxy key here. Restrict outbound access to the pilot.
Keep TLS verification enabled. Rate-limit POST /soilvision/colour at the edge,
limit request bodies to 8 MiB and disable body logging. Allow the application
sufficient time for the upstream connect/read timeouts of 3 and 20 seconds.
Restart the web container. To disable, remove SOILVISION_ENABLED and restart.

Sign in and open a soil close-up in the sample table or map popup. Select
**Analyse soil colour** and check the preview. Closing sends nothing.
Only **Send preview to SoilVision** posts a PNG from the rendered pixels
(longest side up to 1280 pixels). No source URL, caption, account, sample ID,
original file metadata or filename goes to the pilot. Visible details can still
identify people. Use only same-origin photos or images already canvas-readable
under browser policy. The server never downloads user-specified URLs.

Check that a review or insufficient-pixel result is clearly labelled, a busy
service offers manual retry, and signed-out users have no action. The service
uses its default soil region. Resizing and display colour conversion can change
the estimate. This is exploratory colour analysis only, without carbon prediction.
