"""Excel presentation exports of the existing canonical dataframes.

No DB mutations, snapshots or changes to scientific text. CSV remains the
authoritative unrestricted interchange format.
"""

import io
import math
from decimal import Decimal
from numbers import Integral, Real
from pathlib import Path

import pandas as pd
import xlsxwriter

from .canonical_exports import EXPORT_SPECS, ZENODO_DOI, _utc_now_iso, get_export_df

# Bound synchronous workbook generation on the web server.
MAX_CELLS = 2_000_000
MAX_EXCEL_ROWS = 1_048_576
MAX_EXCEL_COLUMNS = 16_384
MAX_EXCEL_TEXT = 32_767
XLSX_MIMETYPE = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


class ExcelExportTooLarge(ValueError):
    """Cannot faithfully fit the requested data in a bounded Excel workbook."""


def _write_value(sheet, row, column, value, text_format):
    if value is None or pd.isna(value):
        return
    if isinstance(value, bool):
        result = sheet.write_boolean(row, column, value)
    elif isinstance(value, Integral):
        # Excel supports only 15 significant decimal digits.
        if abs(value) >= 10**15:
            result = sheet.write_string(row, column, str(value), text_format)
        else:
            result = sheet.write_number(row, column, int(value))
    elif isinstance(value, (Real, Decimal)) and math.isfinite(float(value)):
        result = sheet.write_number(row, column, float(value))
    else:
        text = str(value)
        # Count UTF-16 code units conservatively for supplementary characters.
        if len(text.encode("utf-16-le")) // 2 > MAX_EXCEL_TEXT:
            raise ExcelExportTooLarge("A cell exceeds Excel's text limit; use CSV instead.")
        # Never interpret citizen text as formulas or automatic hyperlinks.
        result = sheet.write_string(row, column, text, text_format)
    if result != 0:
        raise ExcelExportTooLarge("A value exceeds Excel's limits; use CSV instead.")


def build_canonical_xlsx(*, filenames, sample_ids=None, source_url="", query_string=None):
    """Build one workbook from the same public dataframes as the CSV exports."""
    filenames = tuple(filenames)
    if not filenames or len(set(filenames)) != len(filenames):
        raise ValueError("Select distinct canonical resources")
    if any(filename not in EXPORT_SPECS for filename in filenames):
        raise ValueError("Unsupported canonical resource")

    output = io.BytesIO()
    cells = 0
    # Constant-memory mode requires row-major writes, not pandas to_excel.
    # Text is written explicitly as strings, preserving identifiers, formulas as
    # literal text, accents, quotes, commas and internal line breaks.
    with xlsxwriter.Workbook(
        output,
        {
            "constant_memory": True,
            "strings_to_formulas": False,
            "strings_to_urls": False,
            "strings_to_numbers": False,
        },
    ) as workbook:
        heading = workbook.add_format({"bold": True, "bg_color": "#E2E8D8", "text_wrap": True})
        wrapped = workbook.add_format({"text_wrap": True, "valign": "top"})
        metadata = workbook.add_worksheet("About")
        metadata.set_column(0, 0, 25)
        metadata.set_column(1, 1, 85)
        metadata.freeze_panes(1, 0)
        metadata.write_row(0, 0, ["Property", "Value"], heading)
        notes = [
            ("Dataset", "ECHOREPO canonical data"),
            ("Generated at (UTC)", _utc_now_iso()),
            ("Source", source_url),
            ("Latest citable DOI", ZENODO_DOI),
            ("Scope", "Filtered live data" if sample_ids is not None else "Live data"),
            ("Citation", "Use the fixed canonical CSV snapshot for reproducible citations."),
            ("Text", "Line breaks, commas and quotes are preserved inside cells."),
        ]
        if query_string is not None:
            notes.append(("Query", query_string))
        for filename in filenames:
            spec = EXPORT_SPECS[filename]
            notes.append((filename, " ".join((spec.description, *spec.notes))))
        for row, (key, value) in enumerate(notes, 1):
            _write_value(metadata, row, 0, key, wrapped)
            _write_value(metadata, row, 1, value, wrapped)

        for filename in filenames:
            df = get_export_df(filename, sample_ids=sample_ids)
            rows, columns = df.shape
            cells += (rows + 1) * columns
            if rows + 1 > MAX_EXCEL_ROWS or columns > MAX_EXCEL_COLUMNS or cells > MAX_CELLS:
                raise ExcelExportTooLarge(
                    "This export is too large for the Excel download. "
                    "Narrow your search or download CSV/ZIP instead."
                )
            sheet = workbook.add_worksheet(Path(filename).stem)
            sheet.freeze_panes(1, 0)
            for column, label in enumerate(df.columns):
                sheet.write_string(0, column, str(label), heading)
                width = 48 if str(label).endswith(("_orig", "_en")) else 25
                sheet.set_column(column, column, width)
            if columns:
                sheet.autofilter(0, 0, rows, columns - 1)
            for row_index, row in enumerate(df.itertuples(index=False, name=None), 1):
                for column, value in enumerate(row):
                    _write_value(sheet, row_index, column, value, wrapped)
            del df
    return output.getvalue()
