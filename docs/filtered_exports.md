# Filtered ZIP exports

The authenticated web explorer's filtered download (`/search?format=zip`) now
contains six header-first UTF-8 CSV files, `README.md`, and `metadata.json`.

- Four sample-related resources retain their existing `*_filtered.csv` names.
- `parameter_definitions.csv` and `analysis_methods.csv` are unchanged in
  scope (full reference tables).
- CSV files use comma delimiters, decimal points, CRLF record terminators,
  double quotes with doubled embedded quotes, and no comment preamble.
- `metadata.json` records the original query string, UTC generation time,
  matched sample count, canonical snapshot reference (null if unavailable),
  configured Zenodo DOI, CSV dialect, resource descriptions, processing notes,
  columns, record counts, and original licence values.
- The README explains imports, attribution, joins and the distinction between
  this live filtered subset and an immutable citable snapshot.

Existing scripts reading filtered CSVs should remove any hardcoded header-skip
count. Standard readers such as `pd.read_csv(path)` now work directly. Scripts
enumerating ZIP members should select CSV files rather than assuming every entry
is a CSV.

The canonical API ZIP, Zenodo publication, versioned canonical snapshots, and
individual canonical downloads are unaffected by this metadata change. All CSV
serialization uses the shared canonical writer introduced in PR #60. For
spreadsheet use, the authenticated Search Excel option remains available and
writes participant text literally. The web search permissions,
filters, existing CSV filenames, field names, and row selection are unchanged.

## Validation

Run:

```bash
python -m unittest discover -s tests -p 'test_filtered_exports.py' -v
```

Then sign in to a staging ECHOrepo instance, apply a filter, download the ZIP
and verify that every CSV starts with its header, that embedded commas,
quotes and line breaks survive a round trip, and that the metadata reflects
the requested selection. In Google Sheets, configure the spreadsheet locale
to interpret decimal points and explicitly select comma separation on import.

This change addresses metadata-preamble interoperability; it does not establish
where any historical double-serialization occurred or repair historical files.
