from __future__ import annotations

import csv
import io
import json
import os
import re
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit

import pandas as pd
from psycopg2.extras import RealDictCursor

from .db import get_pg_conn
from .soil_categories import standardize_soil_columns

ZENODO_DOI = "10.5281/zenodo.19722513"

PARAMETER_DEFINITIONS_JSON = "metadata/canonical/parameter_definitions.json"
ANALYSIS_METHODS_JSON = "metadata/canonical/analysis_methods.json"
PARAMETER_DEFINITIONS_ENV = "ECHOREPO_PARAMETER_DEFINITIONS"
ANALYSIS_METHODS_ENV = "ECHOREPO_ANALYSIS_METHODS"

SAMPLE_COLUMNS = [
    "sample_id",
    "timestamp_utc",
    "lat",
    "lon",
    "country_code",
    "location_accuracy_m",
    "ph",
    "organic_carbon_pct",
    "earthworms_count",
    "contamination_debris",
    "contamination_plastic",
    "contamination_other_orig",
    "contamination_other_en",
    "pollutants_count",
    "soil_structure_orig",
    "soil_structure_en",
    "soil_texture_orig",
    "soil_texture_en",
    "observations_orig",
    "observations_en",
    "metals_info_orig",
    "metals_info_en",
    "collected_by",
    "data_source",
    "qa_status",
    "licence",
]

# The PostgreSQL schema remains unchanged. These maps define only the
# names exposed by the canonical/public CSV resources.
SAMPLE_PUBLIC_COLUMN_MAP = {
    "timestamp_utc": "sampling_datetime_utc",
    "ph": "soil_ph_field",
    "organic_carbon_pct": "soil_organic_matter_estimate_pct",
    "location_accuracy_m": "coordinate_obfuscation_radius_m",
}

IMAGE_COLUMNS = [
    "sample_id",
    "country_code",
    "image_id",
    "image_url",
    "image_description_orig",
    "image_description_en",
    "collected_by",
    "timestamp_utc",
    "licence",
]

IMAGE_PUBLIC_COLUMN_MAP = {
    "timestamp_utc": "image_datetime_utc",
}

PARAMETER_COLUMNS = [
    # Internal PostgreSQL columns. The public CSV intentionally drops the
    # repeated human-readable parameter/method metadata and replaces it with
    # compact codes backed by the two reference CSVs below.
    "sample_id",
    "country_code",
    "parameter_code",
    "parameter_name",
    "value",
    "uom",
    "analysis_method",
    "analysis_date",
    "lab_id",
    "created_by",
    "licence",
    "parameter_uri",
]

PARAMETER_PUBLIC_COLUMNS = [
    "sample_id",
    "country_code",
    "parameter_code",
    "result_value",
    "unit",
    "method_code",
    "analysis_datetime_utc",
    "lab_id",
    "licence",
]

PARAMETER_PUBLIC_COLUMN_MAP = {
    "value": "result_value",
    "uom": "unit",
    "analysis_date": "analysis_datetime_utc",
}

PARAMETER_DEFINITION_COLUMNS = [
    "parameter_code",
    "parameter_name",
    "parameter_uri",
    "default_unit",
    "method_code",
    "parameter_description",
]

ANALYSIS_METHOD_COLUMNS = [
    "method_code",
    "method_name",
    "method_description",
    "procedure_uri",
]

BIODIVERSITY_COLUMNS = [
    "sample_id",
    "country_code",
    "marker",
    "taxonomic_level",
    "taxon",
    "read_count",
    "relative_abundance_pct",
    "uploaded_at",
    "source_file",
    "licence",
]

BIODIVERSITY_PUBLIC_COLUMN_MAP = {
    "taxonomic_level": "taxon_rank",
    "taxon": "scientific_name",
    # The source column is sample_taxon_abundance.uploaded_at. It is not
    # necessarily the laboratory analysis time, so do not call it analysis_date.
    "uploaded_at": "ingested_datetime_utc",
}


@dataclass(frozen=True)
class ExportSpec:
    filename: str
    description: str
    notes: tuple[str, ...] = ()


@dataclass(frozen=True)
class CanonicalBundle:
    csv_contents: dict[str, str]
    zip_bytes: bytes


EXPORT_SPECS = {
    "samples.csv": ExportSpec(
        filename="samples.csv",
        description=(
            "Canonical sample-level data including location, field-estimated "
            "soil pH, soil organic matter, earthworms, visible contamination, "
            "soil structure, soil texture and participant observations."
        ),
    ),
    "sample_images.csv": ExportSpec(
        filename="sample_images.csv",
        description=("Canonical image metadata linked to samples (IDs, URLs and descriptions)."),
    ),
    "sample_parameters.csv": ExportSpec(
        filename="sample_parameters.csv",
        description=(
            "Canonical laboratory elemental concentration measurements "
            "associated with ECHOREPO soil samples."
        ),
        notes=(
            "Rows with numeric values below the configured canonical export "
            "threshold (default 0.01) are omitted.",
            "Oxide-form parameter rows are excluded from the canonical export by default.",
        ),
    ),
    "sample_biodiversity.csv": ExportSpec(
        filename="sample_biodiversity.csv",
        description=(
            "Microbial taxonomic abundance statistics by reported taxonomic rank "
            "per sample and molecular marker (for example 16S or ITS)."
        ),
        notes=("Raw OTU-level source data are not included in this canonical export.",),
    ),
    "parameter_definitions.csv": ExportSpec(
        filename="parameter_definitions.csv",
        description=(
            "Reference table defining compact parameter codes used by "
            "sample_parameters.csv, including human-readable labels and "
            "reviewed semantic URIs."
        ),
    ),
    "analysis_methods.csv": ExportSpec(
        filename="analysis_methods.csv",
        description=(
            "Reference table defining compact laboratory method codes used by "
            "sample_parameters.csv."
        ),
    ),
}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _normalise_sample_ids(
    sample_ids: Sequence[str] | None,
) -> list[str] | None:
    if sample_ids is None:
        return None

    cleaned = {
        str(sample_id).strip().upper()
        for sample_id in sample_ids
        if sample_id is not None and str(sample_id).strip()
    }

    return sorted(cleaned)


def _fetch_dataframe(
    sql: str,
    params: tuple,
    columns: list[str],
) -> pd.DataFrame:
    with get_pg_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()

    if not rows:
        return pd.DataFrame(columns=columns)

    return pd.DataFrame(rows, columns=columns)


def looks_like_oxide(label: str) -> bool:
    """
    Return True for formulas such as SiO2, Al2O3, FeO, K2O or P2O5.
    """
    if not label:
        return False

    text = re.sub(
        r"\(.*?\)",
        "",
        str(label).strip(),
    )

    tokens = re.findall(
        r"[A-Z][a-z]?\d*",
        text,
    )

    return len(tokens) >= 2 and any(token.startswith("O") for token in tokens)


def drop_parameter_values_below(
    df: pd.DataFrame,
    threshold: float = 0.01,
    value_col: str = "value",
) -> pd.DataFrame:
    """
    Remove rows whose numeric value is strictly below the threshold.

    Non-numeric values and values equal to the threshold are retained.
    """
    if df is None or df.empty or value_col not in df.columns:
        return df

    numeric_values = pd.to_numeric(
        df[value_col],
        errors="coerce",
    )

    keep = numeric_values.isna() | (numeric_values >= threshold)

    return df.loc[keep].copy()


def drop_oxide_rows(
    df: pd.DataFrame,
    code_col: str = "parameter_code",
    name_col: str = "parameter_name",
) -> pd.DataFrame:
    if df is None or df.empty:
        return df

    oxide_mask = pd.Series(
        False,
        index=df.index,
    )

    if code_col in df.columns:
        oxide_mask |= df[code_col].fillna("").map(looks_like_oxide)

    if name_col in df.columns:
        oxide_mask |= df[name_col].fillna("").map(looks_like_oxide)

    return df.loc[~oxide_mask].copy()


def _standardize_timestamp_columns(
    df: pd.DataFrame,
    timestamp_cols: list[str] | None = None,
) -> pd.DataFrame:
    """
    Convert timestamp columns to ISO 8601 UTC strings.

    Invalid values become empty in the CSV rather than being emitted in a
    non-standard timestamp format.
    """
    if df is None or df.empty:
        return df

    for col in timestamp_cols or []:
        if col not in df.columns:
            continue

        df[col] = pd.to_datetime(
            df[col],
            utc=True,
            errors="coerce",
        ).dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    return df


def _standardize_nullable_integer_columns(
    df: pd.DataFrame,
    int_cols: list[str] | None = None,
) -> pd.DataFrame:
    """
    Convert integer-like columns to pandas nullable integers.

    A column is left unchanged if it contains a non-numeric value or a genuine
    fractional value. This avoids silently destroying source information in
    fields whose exact semantics are still being reviewed.
    """
    if df is None or df.empty:
        return df

    for col in int_cols or []:
        if col not in df.columns:
            continue

        original = df[col]
        non_empty = original.notna() & original.astype(str).str.strip().ne("")
        numeric = pd.to_numeric(original, errors="coerce")

        if numeric[non_empty].isna().any():
            continue

        non_null_numeric = numeric.dropna()
        if not non_null_numeric.empty and ((non_null_numeric % 1).abs() > 1e-12).any():
            continue

        df[col] = numeric.astype("Int64")

    return df


def _resolve_metadata_file(
    default_relative_path: str,
    env_name: str,
) -> Path:
    """
    Resolve a curated metadata JSON file without assuming a fixed package depth.

    Resolution order:
      1. explicit environment variable;
      2. current working directory;
      3. each parent directory of this module.

    This lets production use the normal repository layout while still allowing
    tests/deployments to override the files explicitly.
    """
    configured = os.getenv(env_name, "").strip()
    if configured:
        path = Path(configured).expanduser()
        if not path.is_absolute():
            path = Path.cwd() / path
        if not path.exists():
            raise FileNotFoundError(f"{env_name} points to a missing file: {path}")
        return path.resolve()

    relative = Path(default_relative_path)
    candidates = [Path.cwd() / relative]
    module_path = Path(__file__).resolve()
    candidates.extend(parent / relative for parent in module_path.parents)

    seen: set[Path] = set()
    for candidate in candidates:
        candidate = candidate.resolve()
        if candidate in seen:
            continue
        seen.add(candidate)
        if candidate.exists():
            return candidate

    raise FileNotFoundError(
        f"Cannot find {default_relative_path}. Put it in the repository at "
        f"{default_relative_path}, or set {env_name}."
    )


def _load_json_object(path: Path) -> dict[str, object]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Cannot read metadata JSON {path}: {exc}") from exc

    if not isinstance(value, dict):
        raise ValueError(f"Metadata JSON must contain an object: {path}")
    return value


def _first_text(mapping: dict[str, object], *keys: str) -> str:
    for key in keys:
        value = mapping.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def _validate_http_uri(value: str, *, field: str, code: str) -> None:
    if value and not value.startswith(("http://", "https://")):
        raise ValueError(f"{field} for {code!r} must be an HTTP(S) URI, got {value!r}")


@lru_cache(maxsize=1)
def _parameter_definition_records() -> tuple[dict[str, str], ...]:
    path = _resolve_metadata_file(
        PARAMETER_DEFINITIONS_JSON,
        PARAMETER_DEFINITIONS_ENV,
    )
    raw = _load_json_object(path)

    records: list[dict[str, str]] = []
    seen: set[str] = set()

    for raw_code, raw_definition in raw.items():
        code = str(raw_code).strip()
        if not code:
            raise ValueError(f"Empty parameter code in {path}")
        folded = code.casefold()
        if folded in seen:
            raise ValueError(f"Duplicate parameter code {code!r} in {path}")
        seen.add(folded)

        if not isinstance(raw_definition, dict):
            raise ValueError(f"Definition for parameter {code!r} must be an object in {path}")

        name = _first_text(
            raw_definition,
            "name",
            "parameter_name",
            "label",
        )
        if not name:
            raise ValueError(f"Parameter {code!r} has no name/parameter_name in {path}")

        uri = _first_text(
            raw_definition,
            "property_uri",
            "parameter_uri",
            "uri",
        )
        _validate_http_uri(uri, field="parameter URI", code=code)

        default_unit = _first_text(
            raw_definition,
            "default_unit",
            "unit",
        )
        method_code = _first_text(raw_definition, "method_code")
        description = _first_text(
            raw_definition,
            "description",
            "parameter_description",
        )

        records.append(
            {
                "parameter_code": code,
                "parameter_name": name,
                "parameter_uri": uri,
                "default_unit": default_unit,
                "method_code": method_code,
                "parameter_description": description,
            }
        )

    return tuple(records)


@lru_cache(maxsize=1)
def _analysis_method_records() -> tuple[dict[str, str], ...]:
    path = _resolve_metadata_file(
        ANALYSIS_METHODS_JSON,
        ANALYSIS_METHODS_ENV,
    )
    raw = _load_json_object(path)

    records: list[dict[str, str]] = []
    seen: set[str] = set()

    for raw_code, raw_definition in raw.items():
        code = str(raw_code).strip()
        if not code:
            raise ValueError(f"Empty method code in {path}")
        folded = code.casefold()
        if folded in seen:
            raise ValueError(f"Duplicate method code {code!r} in {path}")
        seen.add(folded)

        if not isinstance(raw_definition, dict):
            raise ValueError(f"Definition for method {code!r} must be an object in {path}")

        name = _first_text(
            raw_definition,
            "name",
            "method_name",
            "label",
        )
        if not name:
            raise ValueError(f"Method {code!r} has no name/method_name in {path}")

        description = _first_text(
            raw_definition,
            "description",
            "method_description",
        )
        procedure_uri = _first_text(
            raw_definition,
            "procedure_uri",
            "uri",
        )
        _validate_http_uri(
            procedure_uri,
            field="procedure URI",
            code=code,
        )

        records.append(
            {
                "method_code": code,
                "method_name": name,
                "method_description": description,
                "procedure_uri": procedure_uri,
            }
        )

    return tuple(records)


def get_parameter_definitions_df() -> pd.DataFrame:
    records = list(_parameter_definition_records())
    return pd.DataFrame(records, columns=PARAMETER_DEFINITION_COLUMNS)


def get_analysis_methods_df() -> pd.DataFrame:
    records = list(_analysis_method_records())
    return pd.DataFrame(records, columns=ANALYSIS_METHOD_COLUMNS)


def _parameter_definition_index() -> dict[str, dict[str, str]]:
    return {
        record["parameter_code"].casefold(): dict(record)
        for record in _parameter_definition_records()
    }


def _analysis_method_index() -> dict[str, dict[str, str]]:
    return {record["method_code"].casefold(): dict(record) for record in _analysis_method_records()}


def _method_code_from_source_text(
    source_value: object,
    methods: dict[str, dict[str, str]],
) -> str:
    """
    Convert an existing DB method value to a compact method code when possible.

    Accepted source forms are:
      - the code itself;
      - the configured method name;
      - the configured full description.

    An empty source method simply returns an empty code so the parameter's
    default method_code can be used.
    """
    if source_value is None or pd.isna(source_value):
        return ""

    text = str(source_value).strip()
    if not text:
        return ""

    folded = text.casefold()
    if folded in methods:
        return methods[folded]["method_code"]

    for record in methods.values():
        candidates = {
            record["method_name"].strip().casefold(),
            record["method_description"].strip().casefold(),
        }
        candidates.discard("")
        if folded in candidates:
            return record["method_code"]

    raise ValueError(f"Cannot map analysis_method {text!r} to a code in {ANALYSIS_METHODS_JSON}")


def _normalise_parameter_rows(df: pd.DataFrame) -> pd.DataFrame:
    """
    Convert verbose database parameter rows to the compact public schema.

    Human-readable parameter names, semantic parameter URIs and verbose method
    descriptions live in parameter_definitions.csv / analysis_methods.csv.
    sample_parameters.csv contains only their compact codes.
    """
    if df is None or df.empty:
        return pd.DataFrame(columns=PARAMETER_PUBLIC_COLUMNS)

    definitions = _parameter_definition_index()
    methods = _analysis_method_index()

    # Validate method references in the curated parameter dictionary before
    # processing data rows.
    for definition in definitions.values():
        method_code = definition["method_code"].strip()
        if method_code and method_code.casefold() not in methods:
            raise ValueError(
                f"Parameter {definition['parameter_code']!r} references unknown "
                f"method_code {method_code!r} in {ANALYSIS_METHODS_JSON}"
            )

    output = df.copy()
    method_codes: list[str] = []

    for idx, row in output.iterrows():
        parameter_code = str(row.get("parameter_code") or "").strip()
        definition = definitions.get(parameter_code.casefold())
        if definition is None:
            raise ValueError(
                f"Parameter code {parameter_code!r} is present in the database "
                f"but missing from {PARAMETER_DEFINITIONS_JSON}"
            )

        configured_method = definition["method_code"].strip()
        source_method = _method_code_from_source_text(
            row.get("analysis_method"),
            methods,
        )

        if (
            source_method
            and configured_method
            and (source_method.casefold() != configured_method.casefold())
        ):
            raise ValueError(
                f"Parameter {parameter_code!r} row has analysis method "
                f"{source_method!r}, but its definition specifies "
                f"{configured_method!r}"
            )

        method_code = source_method or configured_method
        if not method_code:
            raise ValueError(
                f"Parameter {parameter_code!r} has no method_code in "
                f"{PARAMETER_DEFINITIONS_JSON} and its database "
                "analysis_method is empty."
            )
        method_codes.append(method_code)

        source_uri = str(row.get("parameter_uri") or "").strip()
        configured_uri = definition["parameter_uri"].strip()
        if source_uri and configured_uri and source_uri != configured_uri:
            raise ValueError(
                f"Parameter {parameter_code!r} has DB parameter_uri "
                f"{source_uri!r}, but {PARAMETER_DEFINITIONS_JSON} defines "
                f"{configured_uri!r}"
            )

        source_unit = str(row.get("uom") or "").strip()
        if not source_unit and definition["default_unit"]:
            output.at[idx, "uom"] = definition["default_unit"]

    output["method_code"] = method_codes
    output = output.rename(columns=PARAMETER_PUBLIC_COLUMN_MAP)
    output = _standardize_timestamp_columns(
        output,
        timestamp_cols=["analysis_datetime_utc"],
    )

    return output[PARAMETER_PUBLIC_COLUMNS].copy()


def _rewrite_local_image_urls(df: pd.DataFrame) -> pd.DataFrame:
    """
    Rewrite localhost image URLs when ECHOREPO_PUBLIC_BASE_URL is configured.

    Example:
      ECHOREPO_PUBLIC_BASE_URL=https://echorepo.quanta-labs.com

    Non-local URLs are left unchanged.
    """
    if df is None or df.empty or "image_url" not in df.columns:
        return df

    public_base = os.getenv("ECHOREPO_PUBLIC_BASE_URL", "").strip().rstrip("/")
    if not public_base:
        return df

    def rewrite(value: object) -> object:
        if value is None or pd.isna(value):
            return value

        text = str(value).strip()
        if not text:
            return text

        try:
            parsed = urlsplit(text)
        except ValueError:
            return text

        if parsed.hostname not in {"localhost", "127.0.0.1", "::1"}:
            return text

        suffix = parsed.path or "/"
        if parsed.query:
            suffix += f"?{parsed.query}"
        if parsed.fragment:
            suffix += f"#{parsed.fragment}"
        return f"{public_base}{suffix}"

    df["image_url"] = df["image_url"].map(rewrite)
    return df


def get_samples_df(
    sample_ids: Sequence[str] | None = None,
) -> pd.DataFrame:
    ids = _normalise_sample_ids(sample_ids)

    if ids == []:
        return pd.DataFrame(columns=SAMPLE_COLUMNS).rename(columns=SAMPLE_PUBLIC_COLUMN_MAP)

    where_sql = ""
    params: tuple = ()

    if ids is not None:
        where_sql = "WHERE sample_id = ANY(%s)"
        params = (ids,)

    sql = f"""
        SELECT {", ".join(SAMPLE_COLUMNS)}
        FROM samples
        {where_sql}
        ORDER BY timestamp_utc DESC, sample_id
    """

    df = _fetch_dataframe(
        sql,
        params,
        SAMPLE_COLUMNS,
    ).rename(columns=SAMPLE_PUBLIC_COLUMN_MAP)

    df = _standardize_timestamp_columns(
        df,
        timestamp_cols=["sampling_datetime_utc"],
    )
    df = _standardize_nullable_integer_columns(
        df,
        int_cols=[
            "earthworms_count",
            "contamination_debris",
            "contamination_plastic",
            "pollutants_count",
        ],
    )

    df = standardize_soil_columns(df)
    return df


def get_images_df(
    sample_ids: Sequence[str] | None = None,
) -> pd.DataFrame:
    ids = _normalise_sample_ids(sample_ids)

    if ids == []:
        return pd.DataFrame(columns=IMAGE_COLUMNS).rename(columns=IMAGE_PUBLIC_COLUMN_MAP)

    where_sql = ""
    params: tuple = ()

    if ids is not None:
        where_sql = "WHERE sample_id = ANY(%s)"
        params = (ids,)

    sql = f"""
        SELECT {", ".join(IMAGE_COLUMNS)}
        FROM sample_images
        {where_sql}
        ORDER BY sample_id, image_id
    """

    df = _fetch_dataframe(
        sql,
        params,
        IMAGE_COLUMNS,
    ).rename(columns=IMAGE_PUBLIC_COLUMN_MAP)

    df = _standardize_timestamp_columns(
        df,
        timestamp_cols=["image_datetime_utc"],
    )
    return _rewrite_local_image_urls(df)


def get_parameters_df(
    sample_ids: Sequence[str] | None = None,
    *,
    minimum_value: float = 0.01,
    exclude_oxides: bool = True,
) -> pd.DataFrame:
    ids = _normalise_sample_ids(sample_ids)

    if ids == []:
        return pd.DataFrame(columns=PARAMETER_PUBLIC_COLUMNS)

    where_sql = ""
    params: tuple = ()

    if ids is not None:
        where_sql = "WHERE sample_id = ANY(%s)"
        params = (ids,)

    sql = f"""
        SELECT {", ".join(PARAMETER_COLUMNS)}
        FROM sample_parameters
        {where_sql}
        ORDER BY sample_id, parameter_code
    """

    df = _fetch_dataframe(
        sql,
        params,
        PARAMETER_COLUMNS,
    )

    if exclude_oxides:
        df = drop_oxide_rows(df)

    df = drop_parameter_values_below(
        df,
        threshold=minimum_value,
    )

    return _normalise_parameter_rows(df)


def get_biodiversity_df(
    sample_ids: Sequence[str] | None = None,
) -> pd.DataFrame:
    ids = _normalise_sample_ids(sample_ids)

    if ids == []:
        return pd.DataFrame(columns=BIODIVERSITY_COLUMNS).rename(
            columns=BIODIVERSITY_PUBLIC_COLUMN_MAP
        )

    where_sql = ""
    params: tuple = ()

    if ids is not None:
        where_sql = "WHERE sta.sample_id = ANY(%s)"
        params = (ids,)

    sql = f"""
        SELECT
            sta.sample_id,
            s.country_code,
            sta.marker,
            sta.level AS taxonomic_level,
            sta.taxon,
            sta.read_count,
            sta.relative_abundance_pct,
            sta.uploaded_at,
            sta.source_file,
            COALESCE(
                NULLIF(s.licence, ''),
                'CC-BY-4.0'
            ) AS licence
        FROM sample_taxon_abundance AS sta
        INNER JOIN samples AS s
          ON s.sample_id = sta.sample_id
        {where_sql}
        ORDER BY
            sta.sample_id,
            sta.marker,
            sta.level,
            sta.read_count DESC,
            sta.taxon
    """

    df = _fetch_dataframe(
        sql,
        params,
        BIODIVERSITY_COLUMNS,
    ).rename(columns=BIODIVERSITY_PUBLIC_COLUMN_MAP)

    df = _standardize_nullable_integer_columns(
        df,
        int_cols=["read_count"],
    )
    return _standardize_timestamp_columns(
        df,
        timestamp_cols=["ingested_datetime_utc"],
    )


def get_export_df(
    filename: str,
    sample_ids: Sequence[str] | None = None,
) -> pd.DataFrame:
    if filename == "samples.csv":
        return get_samples_df(sample_ids)

    if filename == "sample_images.csv":
        return get_images_df(sample_ids)

    if filename == "sample_parameters.csv":
        return get_parameters_df(sample_ids)

    if filename == "sample_biodiversity.csv":
        return get_biodiversity_df(sample_ids)

    if filename == "parameter_definitions.csv":
        return get_parameter_definitions_df()

    if filename == "analysis_methods.csv":
        return get_analysis_methods_df()

    raise ValueError(f"Unsupported canonical export: {filename}")


def dataframe_to_csv_body(
    df: pd.DataFrame,
) -> str:
    buffer = io.StringIO(newline="")
    df.to_csv(
        buffer,
        index=False,
        sep=",",
        quoting=csv.QUOTE_MINIMAL,
        quotechar='"',
        doublequote=True,
        lineterminator="\r\n",
    )
    return buffer.getvalue()


def build_live_csv(
    *,
    filename: str,
    base_url: str,
    snapshot_date: str | None,
) -> tuple[pd.DataFrame, str]:
    spec = EXPORT_SPECS[filename]
    df = get_export_df(filename)

    header = [
        "# ECHOrepo Canonical Dataset",
        f"# File: {filename}",
        f"# Generated at: {_utc_now_iso()}",
        (f"# Downloaded from: {base_url}/download/canonical/{filename}"),
        f"# Description: {spec.description}",
    ]

    header.extend(f"# Note: {note}" for note in spec.notes)

    header.append(
        "# Note: This is a live export. For a fixed, "
        "citable snapshot, use the full canonical ZIP export."
    )

    if snapshot_date:
        header.extend(
            [
                (f"# DOI for latest citable snapshot: {ZENODO_DOI}"),
                (
                    "# Latest citable snapshot (all.zip): "
                    f"{base_url}/download/canonical/"
                    f"{snapshot_date}/all.zip"
                ),
                (
                    f"# Latest citable snapshot ({filename}): "
                    f"{base_url}/download/canonical/"
                    f"{snapshot_date}/{filename}"
                ),
            ]
        )
    else:
        header.append("# Latest citable snapshot: (not available yet on this instance)")

    header.append("")

    return (
        df,
        "\r\n".join(header) + dataframe_to_csv_body(df),
    )


def build_snapshot_csv(
    *,
    filename: str,
    df: pd.DataFrame,
    base_url: str,
    version_date: str,
) -> str:
    spec = EXPORT_SPECS[filename]

    header = [
        "# ECHOrepo Canonical Dataset",
        f"# File: {filename}",
        f"# Version date: {version_date}",
        (f"# Version URL: {base_url}/download/canonical/{version_date}/{filename}"),
        (f"# Latest canonical: {base_url}/download/canonical/{filename}"),
        f"# Description: {spec.description}",
    ]

    header.extend(f"# Note: {note}" for note in spec.notes)

    header.append("")

    return "\r\n".join(header) + dataframe_to_csv_body(df)


def build_snapshot_bundle(
    *,
    base_url: str,
    version_date: str,
) -> CanonicalBundle:
    csv_contents: dict[str, str] = {}

    for filename in EXPORT_SPECS:
        df = get_export_df(filename)

        csv_contents[filename] = build_snapshot_csv(
            filename=filename,
            df=df,
            base_url=base_url,
            version_date=version_date,
        )

    zip_buffer = io.BytesIO()

    with zipfile.ZipFile(
        zip_buffer,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
    ) as archive:
        for filename, csv_text in csv_contents.items():
            archive.writestr(
                filename,
                csv_text,
            )

    return CanonicalBundle(
        csv_contents=csv_contents,
        zip_bytes=zip_buffer.getvalue(),
    )


FILTERED_EXPORT_FILENAMES = {
    "samples.csv": "samples_filtered.csv",
    "sample_images.csv": "sample_images_filtered.csv",
    "sample_parameters.csv": "sample_parameters_filtered.csv",
    "sample_biodiversity.csv": "sample_biodiversity_filtered.csv",
    # Reference tables are small and are included unchanged so filtered
    # parameter exports remain self-describing.
    "parameter_definitions.csv": "parameter_definitions.csv",
    "analysis_methods.csv": "analysis_methods.csv",
}

FILTERED_SOURCE_TABLES = {
    "samples.csv": "samples",
    "sample_images.csv": "sample_images",
    "sample_parameters.csv": "sample_parameters",
    "sample_biodiversity.csv": "sample_taxon_abundance",
    "parameter_definitions.csv": PARAMETER_DEFINITIONS_JSON,
    "analysis_methods.csv": ANALYSIS_METHODS_JSON,
}


def build_filtered_csv(
    *,
    filename: str,
    df: pd.DataFrame,
    snapshot_url: str | None,
    query_string: str,
    generated_at: str | None = None,
) -> str:
    """Build a header-first CSV; provenance now lives in the ZIP sidecars.

    Keep the existing keyword arguments for callers of this helper.
    Use the shared canonical serializer, including CRLF record terminators.
    """
    if filename not in FILTERED_EXPORT_FILENAMES:
        raise ValueError(f"Unsupported filtered export: {filename}")
    return dataframe_to_csv_body(df)


def _filtered_export_readme(metadata: dict) -> str:
    snapshot = metadata["canonical_reference"]
    lines = [
        "# ECHOrepo filtered dataset",
        "",
        "This is a live, filtered subset for inspection and analysis, not an "
        "immutable or independently citable dataset.",
        "",
        f"Generated (UTC): {metadata['generated_at']}",
        f"Matched sample IDs: {metadata['matched_sample_count']}",
        "",
        "## Reading the CSV files",
        "",
        "All six CSV files begin with their column header. There are no metadata "
        "comment lines to skip. Encoding: UTF-8; delimiter: comma; decimal "
        "separator: period; quote character: double quote. Embedded quotes are "
        "escaped by doubling them, and quoted fields may contain line breaks.",
        "",
        "In spreadsheet applications, select comma as the delimiter and use a "
        "locale with a decimal point (for example English (United States)). "
        "Import identifier and free-text columns as text to avoid automatic "
        "type or formula interpretation. For untrusted free text, prefer the "
        "Excel download, which writes text cells literally.",
        "",
        "In Python: pd.read_csv('samples_filtered.csv')",
        "",
        "## Resources",
        "",
        "| File | Rows | Description |",
        "| --- | ---: | --- |",
    ]
    for filename, resource in metadata["resources"].items():
        lines.append(
            f"| {filename} | {resource['row_count']} | {resource['description']} |"
        )
    lines.extend(
        [
            "",
            "The two reference tables are not filtered. Join laboratory results "
            "to parameter_definitions.csv by parameter_code and to "
            "analysis_methods.csv by method_code. Sample-related tables are "
            "linked by sample_id.",
            "",
            "## Provenance, licence and reuse",
            "",
            "metadata.json records the original search query, per-file columns, "
            "row counts, source, licence values and processing notes.",
            "",
            "Preserve the original licence column and attribution to ECHOrepo "
            "and the ECHO project when reusing the data. Refer to the canonical "
            "release for its licence and citation details.",
            "",
            f"Full canonical snapshot: {snapshot['snapshot_url'] or 'Not available'}",
            f"Configured Zenodo reference: https://doi.org/{snapshot['zenodo_doi']}",
            "",
            "The reference DOI identifies the configured canonical dataset, "
            "not this live filtered export. Do not assume that the snapshot "
            "contains exactly the rows or values in this export.",
            "",
        ]
    )
    return "\n".join(lines)


def build_filtered_bundle(
    *,
    sample_ids: Sequence[str],
    snapshot_url: str | None,
    query_string: str,
) -> CanonicalBundle:
    """Build six plain CSV resources and separate human/machine provenance."""
    csv_contents: dict[str, str] = {}
    resources: dict[str, dict] = {}
    generated_at = _utc_now_iso()

    for filename, spec in EXPORT_SPECS.items():
        df = get_export_df(
            filename,
            sample_ids=sample_ids,
        )
        filtered_filename = FILTERED_EXPORT_FILENAMES[filename]
        csv_contents[filtered_filename] = build_filtered_csv(
            filename=filename,
            df=df,
            snapshot_url=snapshot_url,
            query_string=query_string,
            generated_at=generated_at,
        )
        resources[filtered_filename] = {
            "source": FILTERED_SOURCE_TABLES[filename],
            "filtered": filename not in {"parameter_definitions.csv", "analysis_methods.csv"},
            "description": spec.description,
            "notes": list(spec.notes),
            "row_count": len(df),
            "columns": list(df.columns),
            "licence_values": (
                sorted({str(value) for value in df["licence"].dropna() if str(value).strip()})
                if "licence" in df.columns
                else []
            ),
        }

    metadata = {
        "schema_version": 1,
        "title": "ECHOrepo filtered dataset",
        "export_type": "live_filtered",
        "is_citable_snapshot": False,
        "generated_at": generated_at,
        "query_string": query_string,
        "matched_sample_count": len(_normalise_sample_ids(sample_ids) or []),
        "canonical_reference": {
            "snapshot_url": snapshot_url,
            "zenodo_doi": ZENODO_DOI,
        },
        "csv_format": {
            "encoding": "UTF-8",
            "delimiter": ",",
            "decimal_separator": ".",
            "quote_character": '"',
            "double_quote": True,
            "line_terminator": "\r\n",
            "header": True,
        },
        "resources": resources,
    }

    zip_buffer = io.BytesIO()

    with zipfile.ZipFile(
        zip_buffer,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
    ) as archive:
        for filename, csv_text in csv_contents.items():
            archive.writestr(filename, csv_text)
        archive.writestr("README.md", _filtered_export_readme(metadata))
        archive.writestr(
            "metadata.json",
            json.dumps(metadata, ensure_ascii=False, indent=2) + "\n",
        )

    return CanonicalBundle(
        csv_contents=csv_contents,
        zip_bytes=zip_buffer.getvalue(),
    )


def build_machine_bundle(
    *,
    sample_ids: Sequence[str] | None = None,
) -> CanonicalBundle:
    """
    Build a machine-readable canonical ZIP.

    Unlike the human-facing snapshot download, these CSV files contain
    no leading comment lines. Their first line is the CSV column header.

    Used by /api/v1/canonical/all.zip and the Zenodo publication script.
    """
    csv_contents: dict[str, str] = {}

    for filename in EXPORT_SPECS:
        df = get_export_df(
            filename,
            sample_ids=sample_ids,
        )

        csv_contents[filename] = dataframe_to_csv_body(df)

    zip_buffer = io.BytesIO()

    with zipfile.ZipFile(
        zip_buffer,
        mode="w",
        compression=zipfile.ZIP_DEFLATED,
    ) as archive:
        for filename, csv_text in csv_contents.items():
            archive.writestr(
                filename,
                csv_text,
            )

    return CanonicalBundle(
        csv_contents=csv_contents,
        zip_bytes=zip_buffer.getvalue(),
    )
