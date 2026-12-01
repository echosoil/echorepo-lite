# Canonical CSV and Excel downloads

The canonical exports preserve the existing schema and text values, including
multiline photo captions and participant observations. CSV records use comma
delimiters, UTF-8, CRLF record endings, minimal quoting and doubled embedded
double quotes. Commas, CR, LF and CRLF inside text fields are quoted. Do not
split CSV records by physical line or split fields by comma manually.

Human-facing live and snapshot CSVs retain their leading metadata comment
lines. Filtered search ZIPs now keep provenance in README.md and metadata.json;
all six CSVs start with their column headers. See [filtered exports](filtered_exports.md).
Machine-readable API CSV/ZIP resources have no preamble and remain UTF-8 without BOM. The new export formatting applies to future generated
files only; existing dated artifacts and Zenodo depositions are unchanged.

## Excel

Prefer the new .xlsx downloads from the canonical download menu, or the Excel
option on the Search page. Direct authenticated routes:

- /download/canonical/samples.xlsx
- /download/canonical/sample_images.xlsx
- /download/canonical/sample_parameters.xlsx (includes both reference tables)
- /download/canonical/sample_biodiversity.xlsx
- /search?format=xlsx (use the same filter arguments as the ZIP export)

Each workbook includes an About sheet, with metadata separate from the data,
and one sheet per requested resource. Text cells are literal, not formulas
or automatic hyperlinks. Headers are frozen, filters are enabled, numeric
values remain numeric, text identifiers stay text and multiline values wrap.
The search workbook includes the six canonical resources and uses all matching
sample IDs, not just the visible page. These are live presentation exports, not
new citable snapshots.

Excel limits apply (1,048,576 rows including header, 16,384 columns, 32,767
UTF-16 units per cell); a further 2 million cell cap bounds synchronous
generation on the server. Oversized exports return HTTP 413; use a narrower
search or CSV/ZIP. No silent truncation. Excel can round numbers to its native
precision; use CSV for exact interchange, especially long numeric values.
Integers of 16 or more digits are represented as text in Excel.

## Import a CSV directly

In Excel choose Data > From Text/CSV, UTF-8 (65001), comma delimiter. Use the
CSV-aware Power Query importer (quoted newlines are part of the cell); for live
or snapshot CSVs skip only the initial metadata rows and promote the real column
header. Filtered ZIP and machine-readable CSVs need no skipped rows. Avoid
double-click imports when the OS locale uses another delimiter.

For Python, use a CSV parser with newline='' or pandas read_csv. Where a
preamble exists, remove only the leading metadata lines, not every line beginning with
'#' (which could appear inside a quoted observation). Do not remove line breaks
from the database. XLSX is recommended when opening untrusted free-text in a
spreadsheet; canonical CSV preserves source strings verbatim and spreadsheet
applications may interpret formula-like text when importing CSV.
