#!/usr/bin/env python3
"""One-off ECHOREPO biodiversity cleanup, for the running application container.

Run on the Docker host from the directory containing this file. Example with dummy IDs

  docker exec -i echorepo-lite python - --marker both --purge-raw --clean-derived TEST-0001 TEST-0002 < remove_biodiversity.py

Pause imports, exports and plot generation. Inspect the dry run and repeat with the
printed --apply TOKEN. Have a database backup. The script also backs up the
selected rows and PNGs to a private directory on the /data bind mount.

By default, remove live taxon summaries, matching legacy OTUs and generated PNGs.
--purge-raw also removes the selected structured raw columns and their counts
from ALL uploads. Shared features, upload receipts (including original import
totals), archived ZIPs, other samples, photographs and release files stay intact.
Re-importing the original data can bring the removed samples back.

To recover deleted rows, restore.sql.gz contains a transactional psql COPY script. Restore
only against the matching schema and unchanged shared uploads, before any
re-import. In the backup, minio/ mirrors object keys and local/ mirrors
/data. Review the manifest before restoring anything. A failed image deletion
after the DB commit can be retried with a fresh preview and its new token.
Use --clean-derived to filter local working files as well. Default locations
relative to --data-dir are biodiversity/faprotax_work (file 6), biodiversity
(files 8 and 9) and biodiversity/funguild-export-* (private ITS bundles).
Point path options at the actual directories visible to this process. All
must be under --data-dir on the same filesystem, writable and without symlinks.
The preview lists every inspected file. Missing files outside these locations
are not cleaned. The backup mirrors replaced paths under derived/. Allow disk
space for a backup and a staged copy of each file, especially the OTU matrix.

For files in another checkout, Python 3.11+ can run without DB or MinIO access.

  python3 remove_biodiversity.py --derived-only --data-dir ./data --marker both TEST-0001

Filtering preserves the original OTU selection and remaining predictions.
It does not refit prevalence thresholds or rerun R. Before a new publication,
review and regenerate audits and release bundles from the corrected sources.
Source archives, backups, previous object versions and cached exports can
still contain these IDs. This is not a secure erasure tool.
See docs/biodiversity_image_generation.md in echosoil/echorepo-lite.
"""

from __future__ import annotations

import argparse
import codecs
import csv
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import stat
import sys
import tempfile
from collections import Counter
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

SUMMARY = "sample_taxon_abundance"
LEGACY = "sample_otu_counts"
SAMPLES = "biodiversity_raw_samples"
COUNTS = "biodiversity_raw_abundance"
JOBS = "biodiversity_import_jobs"
LEVELS = ("Kingdom", "Phylum", "Class", "Order", "Family", "Genus", "Species")
GUILDS = {"16S": "bacteria", "ITS": "fungi"}


def parse_args():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter, allow_abbrev=False
    )
    parser.add_argument("ids", nargs="*", help="Bare QR codes, without marker suffixes")
    parser.add_argument("--ids-file", type=Path, help="One QR per line, path inside container")
    parser.add_argument("--marker", required=True, choices=["16S", "ITS", "both"])
    parser.add_argument(
        "--purge-raw",
        action="store_true",
        help="Also delete structured raw counts and columns across ALL uploads",
    )
    parser.add_argument("--apply", metavar="TOKEN", help="Token from the matching read-only preview")
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("/data"),
        help="Mounted data directory for PNGs, working files and backups (default /data)",
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--clean-derived", action="store_true", help="Also filter FAPROTAX and FUNGuild working files"
    )
    group.add_argument(
        "--derived-only", action="store_true", help="Filter working files only. No DB or storage access"
    )
    parser.add_argument("--faprotax-dir", type=Path, help="Directory holding files 8 and 9")
    parser.add_argument("--faprotax-work-dir", type=Path, help="Directory holding the file 6 OTU matrix")
    parser.add_argument(
        "--funguild-dir",
        type=Path,
        action="append",
        help="Explicit private ITS export directory, repeatable. Replaces automatic discovery",
    )
    args = parser.parse_args()
    ids = list(args.ids)
    if args.ids_file:
        ids += [
            x.strip()
            for x in args.ids_file.read_text(encoding="utf-8-sig").splitlines()
            if x.strip() and not x.lstrip().startswith("#")
        ]
    if not ids or any(not re.fullmatch(r"[a-zA-Z0-9]{4}-[a-zA-Z0-9]{4,}", x) for x in ids):
        parser.error("Provide exact QR codes, e.g. TEST-0001, with no suffix or wildcards.")
    args.ids = sorted({x.upper() for x in ids})
    args.markers = sorted(GUILDS) if args.marker == "both" else [args.marker]
    args.data_dir = args.data_dir.resolve(strict=True)
    if not args.data_dir.is_dir() or args.data_dir == Path("/"):
        parser.error("Expected a mounted data directory.")
    if args.derived_only and args.purge_raw:
        parser.error("--derived-only cannot purge database rows.")
    args.clean_derived = args.clean_derived or args.derived_only
    if (args.faprotax_dir or args.faprotax_work_dir) and (
        "16S" not in args.markers or not args.clean_derived
    ):
        parser.error("FAPROTAX paths require derived cleanup and marker 16S or both.")
    if args.funguild_dir and ("ITS" not in args.markers or not args.clean_derived):
        parser.error("FUNGuild paths require derived cleanup and marker ITS or both.")

    def explicit_dir(path):
        full = Path(os.path.abspath(path))
        if not full.is_relative_to(args.data_dir) or not full.is_dir() or full.resolve() != full:
            parser.error(
                f"Choose an existing directory under {args.data_dir} with no symlinks. Got {path}"
            )
        return full

    if args.faprotax_dir:
        args.faprotax_dir = explicit_dir(args.faprotax_dir)
    if args.faprotax_work_dir:
        args.faprotax_work_dir = explicit_dir(args.faprotax_work_dir)
    args.funguild_dir = [explicit_dir(p) for p in (args.funguild_dir or [])]
    return args


def connect():
    import psycopg2
    from minio import Minio

    # Match the app's environment, without creating a bucket or initializing Flask.
    env = os.environ
    endpoint = env.get("MINIO_ENDPOINT", "minio:9000").strip().rstrip("/")
    key = env.get("MINIO_ACCESS_KEY") or env.get("MINIO_ROOT_USER")
    secret = env.get("MINIO_SECRET_KEY") or env.get("MINIO_ROOT_PASSWORD")
    if not endpoint or not key or not secret or "@" in endpoint:
        raise RuntimeError("Check MINIO_ENDPOINT and MinIO credentials in the container.")
    client = Minio(
        endpoint.removeprefix("https://").removeprefix("http://"),
        access_key=key.strip(),
        secret_key=secret.strip(),
        secure=endpoint.startswith("https://"),
    )
    bucket = env.get("MINIO_BUCKET", "echorepo-uploads")
    if not client.bucket_exists(bucket):
        raise RuntimeError("MinIO bucket missing. Check the target configuration.")
    conn = psycopg2.connect(
        host=env.get("DB_HOST_INSIDE") or env.get("DB_HOST") or "postgres",
        port=env.get("DB_PORT_INSIDE") or env.get("DB_PORT") or "5432",
        dbname=env.get("DB_NAME", "echorepo"),
        user=env.get("DB_USER", "echorepo"),
        password=env["DB_PASSWORD"],
        connect_timeout=10,
        application_name="echorepo_biodiversity_cleanup",
    )
    return conn, client, bucket, endpoint


def prepare(cur, apply, purge):
    cur.execute("SET LOCAL search_path = pg_catalog, public")
    cur.execute("SET LOCAL lock_timeout = '5s'")
    cur.execute("SET LOCAL TIME ZONE 'UTC'")
    cur.execute(
        "SELECT relname, relkind FROM pg_class WHERE relnamespace = "
        "'public'::regnamespace AND relname = ANY(%s)",
        ([SUMMARY, LEGACY, SAMPLES, COUNTS, JOBS],),
    )
    kinds = dict(cur.fetchall())
    for name in (SUMMARY, SAMPLES, COUNTS):
        if name not in kinds:
            raise RuntimeError(f"Missing public.{name}. Check database and migrations.")
    if any(kind not in ("r", "p") for kind in kinds.values()):
        raise RuntimeError(f"Review the unexpected table types {kinds} before continuing.")
    tables = [SUMMARY] + ([LEGACY] if LEGACY in kinds else []) + [SAMPLES, COUNTS]
    if apply:
        # Keep normal SELECTs available. Do not race the upload worker or CLI imports.
        names = [name for name in [JOBS, SAMPLES, COUNTS, SUMMARY, LEGACY] if name in kinds]
        cur.execute(
            "LOCK TABLE "
            + ", ".join("public." + name for name in names)
            + " IN SHARE ROW EXCLUSIVE MODE"
        )
    if JOBS in kinds:
        cur.execute(
            "SELECT count(*) FROM public.biodiversity_import_jobs WHERE status IN ('queued','running')"
        )
        if cur.fetchone()[0]:
            raise RuntimeError("Queued/running biodiversity jobs. Let them finish first.")
    targets = [t for t in tables if purge or t not in (SAMPLES, COUNTS)]
    # Refuse unexpected cascading changes to other tables.
    cur.execute(
        """SELECT confrelid::regclass::text, conrelid::regclass::text, confdeltype
                   FROM pg_constraint WHERE contype='f' AND confdeltype IN ('c','n','d')
                   AND confrelid = ANY(%s::regclass[])""",
        (["public." + t for t in targets],),
    )
    for parent, child, action in cur.fetchall():
        if (parent, child, action) != (SAMPLES, COUNTS, "c"):
            raise RuntimeError(f"Unexpected dependent table {parent} -> {child}. Review first.")
    return tables, targets


def selection(table):
    # All identifiers here come from constants. Codes and markers are bound parameters.
    # Abundance has no QR field. Both columns of its sample FK are essential.
    if table == COUNTS:
        join = "public.biodiversity_raw_samples s"
        link = "t.upload_id = s.upload_id AND t.sample_index = s.sample_index AND "
        alias = "s"
    else:
        join, link, alias = "", "", "t"
    qr = f"upper(btrim({alias}.sample_id))"
    marker = f"upper(btrim({alias}.marker))"
    if table in (SAMPLES, COUNTS):
        # The migration permits NULL sample_id. Only accept an exact labeled column.
        label = f"upper(btrim({alias}.source_sample_label))"
        qr = (
            f"coalesce(nullif({qr}, ''), CASE WHEN right({label}, 4) = '-' || {marker} "
            f"THEN left({label}, -4) END)"
        )
    condition = link + f"{qr} = ANY(%(ids)s) AND {marker} = ANY(%(markers)s)"
    source = f"public.{table} t"
    read = source + (", " + join if join else "") + " WHERE " + condition
    delete = source + (" USING " + join if join else "") + " WHERE " + condition
    return qr, marker, read, delete


def inspect_rows(cur, tables, params):
    rows = {f"{i}/{m}": {} for i in params["ids"] for m in params["markers"]}
    for table in tables:
        qr, marker, source, _ = selection(table)
        # Bind the confirmation to matching row contents as well as the counts.
        cur.execute(
            f"SELECT {qr}, {marker}, count(*), "
            f"bit_xor(hashtextextended(to_jsonb(t)::text, 0)) "
            f"FROM {source} GROUP BY 1, 2",
            params,
        )
        for sample, mark, n, fingerprint in cur:
            rows[f"{sample}/{mark}"][table] = [n, fingerprint]
    return rows


def count(rows, table):
    return sum(entry.get(table, [0])[0] for entry in rows.values())


def backup_rows(cur, targets, params, folder):
    from psycopg2 import sql

    # Insert parents before children on a possible restore. Never back up an entire upload.
    with gzip.open(folder / "restore.sql.gz", "xb") as out:
        out.write(b"BEGIN;\nSET LOCAL client_encoding = 'UTF8';\n")
        for table in targets:
            _, _, source, _ = selection(table)
            cur.execute(f"SELECT * FROM public.{table} LIMIT 0")
            cols = sql.SQL(", ").join(sql.Identifier(c.name) for c in cur.description)
            header = sql.SQL("COPY public.{} ({}) FROM stdin;\n").format(sql.Identifier(table), cols)
            out.write(header.as_string(cur).encode("utf-8"))
            query = cur.mogrify(f"COPY (SELECT t.* FROM {source}) TO STDOUT", params)
            cur.copy_expert(query, out)
            out.write(b"\\.\n")
        out.write(b"COMMIT;\n")


def delete_rows(cur, targets, params, rows):
    # Explicit child-first deletion lets us check the number of counts actually removed.
    for table in reversed(targets):
        expected = count(rows, table)
        if expected:
            _, _, _, source = selection(table)
            cur.execute(f"DELETE FROM {source}", params)
            if cur.rowcount != expected:
                raise RuntimeError(f"Unexpected delete count in {table}. Rolling back.")
    if any(inspect_rows(cur, targets, params).values()):
        raise RuntimeError("Target rows remain. Rolling back.")


def paths(ids, markers):
    for qr in ids:
        for marker in markers:
            for rank in LEVELS:
                tail = f"{marker}/{rank}/{qr}.png"
                yield f"biodiversity/piecharts/{tail}", f"biodiversity_piecharts/{tail}"
            folder = "bacterial_guildplots" if marker == "16S" else "biodiversity_guildplots/fungi"
            yield f"biodiversity/guildplots/{GUILDS[marker]}/{qr}.png", f"{folder}/{qr}.png"


def remote_stat(client, bucket, key):
    from minio.error import S3Error

    try:
        obj = client.stat_object(bucket, key)
    except S3Error as exc:
        if exc.code in ("NoSuchKey", "NoSuchObject", "NotFound"):
            return None
        raise
    return {
        "etag": obj.etag,
        "size": obj.size,
        "version": obj.version_id,
        "modified": str(obj.last_modified),
    }


def file_stat(path):
    if path.resolve() != path or path.is_symlink():
        raise RuntimeError(f"Refusing the symlink at {path}")
    try:
        info = path.stat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"Expected a regular file at {path}")
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def inspect_images(client, bucket, args):
    objects, files = {}, {}
    for key, generated in paths(args.ids, args.markers):
        meta = remote_stat(client, bucket, key)
        if meta is not None:
            objects[key] = meta
        for rel in ("storage/" + key, generated):
            digest = file_stat(args.data_dir / rel)
            if digest is not None:
                files[rel] = digest
    return objects, files


def backup_images(client, plan, root, folder):
    for key, meta in plan["minio"].items():
        dest = folder / "minio" / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        response = client.get_object(
            plan["bucket"],
            key,
            version_id=meta["version"],
            request_headers={"If-Match": '"' + meta["etag"] + '"'},
        )
        try:
            with dest.open("xb") as out:
                shutil.copyfileobj(response, out)
        finally:
            response.close()
            response.release_conn()
        if dest.stat().st_size != meta["size"] or remote_stat(client, plan["bucket"], key) != meta:
            raise RuntimeError(f"{key} changed during backup.")
    for rel, digest in plan["local"].items():
        dest = folder / "local" / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / rel, dest)
        if file_stat(dest) != digest:
            raise RuntimeError(f"{rel} changed during backup.")


def delete_images(client, plan, root):
    bucket = plan["bucket"]
    for key, meta in plan["minio"].items():
        if remote_stat(client, bucket, key) != meta:
            raise RuntimeError(f"MinIO image changed. Stopping at {key}")
        # In a versioned bucket remove only the live key, retaining the previous versions.
        client.remove_object(bucket, key)
        if remote_stat(client, bucket, key) is not None:
            raise RuntimeError(f"MinIO still serves {key}")
        print("Removed MinIO", key)
    for rel, digest in plan["local"].items():
        if file_stat(root / rel) != digest:
            raise RuntimeError(f"Local image changed. Stopping at {rel}")
        (root / rel).unlink()
        print("Removed local", rel)


# The working files are distinct from the versioned release bundles.
OTU = "6_otu_clean_counts_no_blanks.csv"
FUNCTIONS = "8_faprotax_samples_x_functions.csv"
COVERAGE = "9_faprotax_annotated_fraction.csv"
PROFILES = "guild_profiles.csv"
ANNOTATIONS = "annotation_coverage.csv"
INVENTORY = "source_inventory.local.json"
PROVENANCE = "provenance.local.json"
DEFINITIONS = "guild_definitions.csv"


def normalized(value):
    return value.strip().upper()


def check_ids(values, path):
    ids = set(values)
    if "" in ids or len(ids) != len(values):
        raise ValueError(f"Blank or duplicate sample IDs in {path}")
    return ids


def matrix_header(path):
    with path.open("r", encoding="utf-8-sig", newline="") as src:
        header = next(csv.reader(src, strict=True), [])
    if not header or normalized(header[0]) not in {"OTU_ID", "OTU ID", ""}:
        raise ValueError(f"Unexpected OTU matrix header in {path}")
    return check_ids([normalized(x) for x in header[1:]], path)


def filter_matrix(src, dest, remove):
    # Retain row order, OTU IDs and exact count strings, including zero-only rows.
    # A single record fits in memory even when the dense matrix is multiple GB.
    with (
        src.open("r", encoding="utf-8-sig", newline="") as inp,
        dest.open("x", encoding="utf-8", newline="") as out,
    ):
        reader = csv.reader(inp, strict=True)
        header = next(reader)
        keep = [0] + [n for n, val in enumerate(header[1:], 1) if normalized(val) not in remove]
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow([header[i] for i in keep])
        for row in reader:
            if len(row) != len(header):
                raise ValueError(f"Bad matrix width in {src} at line {reader.line_num}")
            writer.writerow([row[i] for i in keep])
    if matrix_header(dest) != matrix_header(src) - remove:
        raise RuntimeError(f"Matrix column verification failed for {src}")


def filter_rows(source, path, remove, required):
    # Copy retained records verbatim, including R's original quoting and precision.
    lines = io.StringIO(source.decode("utf-8-sig"), newline="").readlines()
    reader = csv.reader(lines, strict=True)
    header = next(reader, [])
    if not header or not required.issubset(header):
        raise ValueError(f"Unexpected header in {path}")
    if path.name == FUNCTIONS:
        if normalized(header[0]) not in {"", "SAMPLE", "SAMPLE_ID", "X", "ROW.NAMES"}:
            raise ValueError(f"Expected sample row names in {path}")
        index = 0
    else:
        index = header.index("Sample" if path.name == COVERAGE else "sample_id")
    start = reader.line_num
    kept = lines[:start]
    remaining, removed, all_ids = [], [], []
    for row in reader:
        if len(row) != len(header) or not normalized(row[index]):
            raise ValueError(f"Malformed record in {path} at line {reader.line_num}")
        ident = normalized(row[index])
        all_ids.append(ident)
        if ident in remove:
            removed.append(ident)
        else:
            if path.name in (FUNCTIONS, COVERAGE):
                remaining.append(ident)
            else:
                remaining.append(dict(zip(header, row, strict=True)))
            kept.extend(lines[start : reader.line_num])
        start = reader.line_num
    if path.name != PROFILES:
        check_ids(all_ids, path)
    bom = codecs.BOM_UTF8 if source.startswith(codecs.BOM_UTF8) else b""
    return bom + "".join(kept).encode("utf-8"), remaining, removed


def metadata(data):
    return {"bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}


def load_json(data, path):
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError(f"Duplicate JSON key in {path}")
        return result

    obj = json.loads(data, object_pairs_hook=unique)
    if not isinstance(obj, dict):
        raise TypeError(f"Expected an object in {path}")
    return obj


def encoded(obj):
    return (json.dumps(obj, indent=2, sort_keys=True, allow_nan=False) + "\n").encode()


def filter_fungi(directory, remove, record):
    names = (PROFILES, ANNOTATIONS, INVENTORY, DEFINITIONS, PROVENANCE)
    old = {}
    for name in names:
        path = directory / name
        if file_stat(path) is None:
            raise ValueError(f"Incomplete FUNGuild export. Missing {path}")
        old[name] = path.read_bytes()
    meta = load_json(old[PROVENANCE], directory / PROVENANCE)
    hashes = {n: metadata(data) for n, data in old.items() if n != PROVENANCE}
    if meta.get("marker", "ITS") != "ITS" or meta.get("files") != hashes:
        raise ValueError(
            f"Unrecognized or changed FUNGuild export in {directory}. Check the original manifest."
        )
    profiles, remaining, removed = filter_rows(
        old[PROFILES], directory / PROFILES, remove, {"sample_id", "guild", "read_count", "fraction"}
    )
    coverage, samples, excluded = filter_rows(
        old[ANNOTATIONS], directory / ANNOTATIONS, remove, {"sample_id", "status"}
    )
    inventory = load_json(old[INVENTORY], directory / INVENTORY)
    source_ids = check_ids([normalized(k) for k in inventory], directory / INVENTORY)
    sample_ids = {normalized(row["sample_id"]) for row in samples}
    if (
        source_ids != sample_ids | set(excluded)
        or any(normalized(row["sample_id"]) not in sample_ids for row in remaining)
        or not set(removed).issubset(excluded)
    ):
        raise ValueError(f"FUNGuild profiles, coverage and inventory disagree in {directory}")
    updated = old.copy()
    if excluded:
        updated[PROFILES] = profiles
        updated[ANNOTATIONS] = coverage
        updated[INVENTORY] = encoded({k: v for k, v in inventory.items() if normalized(k) not in remove})
        counts = Counter(row["status"] for row in samples)
        meta.update(
            expected_samples=len(samples),
            observed_samples=counts["observed"],
            status_counts=dict(counts),
            profile_rows=len(remaining),
            distinct_observed_guilds=len({r["guild"] for r in remaining}),
            files={n: metadata(updated[n]) for n in hashes},
            publication_ready=False,
            sample_filter_applied=True,
            local_filter_note="Filtered after export. Retained predictions are unchanged. Review before publication.",
        )
        updated[PROVENANCE] = encoded(meta)
    for name, changes, unit in (
        (PROFILES, removed, "rows"),
        (ANNOTATIONS, excluded, "rows"),
        (INVENTORY, excluded, "keys"),
        (DEFINITIONS, [], "unchanged"),
        (PROVENANCE, excluded, "samples removed from summary"),
    ):
        record(directory / name, old[name], updated[name], changes, unit)


def inspect_derived(args, membership=None):
    # Keep only small replacement files in memory. Preview hashes the large matrix
    # but does not write or parse its data rows. Apply validates every row first.
    entries, replacements = {}, {}
    if not args.clean_derived:
        return entries, replacements
    root = args.data_dir
    bio = root / "biodiversity"
    remove = set(args.ids)

    def relative(path):
        if not path.is_relative_to(root) or path.resolve() != path:
            raise ValueError(f"Expected a direct path below {root}, got {path}")
        return str(path.relative_to(root))

    def record(path, before, after, ids, unit):
        key = relative(path)
        entries[key] = {**metadata(before), "matches": len(ids), "ids": sorted(set(ids)), "unit": unit}
        if after != before:
            entries[key]["result"] = metadata(after)
            replacements[key] = after

    if "16S" in args.markers:
        out = args.faprotax_dir or bio
        work = args.faprotax_work_dir or out / "faprotax_work"
        sets = {}
        for path in (work / OTU, out / FUNCTIONS, out / COVERAGE):
            key = relative(path)
            digest = file_stat(path)
            if digest is None:
                entries[key] = {"missing": True}
                continue
            if path.name == OTU:
                ids = matrix_header(path)
                hits = sorted(ids & remove)
                sets[OTU] = ids - remove
                entries[key] = {
                    "sha256": digest,
                    "bytes": path.stat().st_size,
                    "matches": len(hits),
                    "ids": hits,
                    "unit": "columns",
                }
                if hits:
                    replacements[key] = None  # stream at apply time
            else:
                before = path.read_bytes()
                required = {"Sample", "Annotated_pct"} if path.name == COVERAGE else set()
                after, retained, hits = filter_rows(before, path, remove, required)
                record(path, before, after, hits, "rows")
                sets[path.name] = set(retained)
        if membership is not None:
            membership.update(sets)
        if len(sets) > 1 and any(ids != next(iter(sets.values())) for ids in sets.values()):
            print(
                "WARNING  FAPROTAX files contain other differences in sample membership. Check before plotting."
            )
        if any(not ids for ids in sets.values()):
            print("WARNING  At least one FAPROTAX file will have no sample data.")
    if "ITS" in args.markers:
        directories = args.funguild_dir or sorted(p for p in bio.glob("funguild-export-*") if p.is_dir())
        if not directories:
            print(
                f"WARNING  No FUNGuild exports found in {bio}/funguild-export-*. Use --funguild-dir if needed."
            )
        for path in sorted(set(directories)):
            relative(path)
            filter_fungi(path, remove, record)
    return entries, replacements


def report_derived(entries):
    for rel, item in entries.items():
        if item.get("missing"):
            print("Missing, skipped ", rel)
        else:
            if not item["matches"]:
                print("Unchanged       ", rel)
                continue
            unit = (
                item["unit"]
                if item["matches"] > 1
                else item["unit"].replace("samples", "sample").removesuffix("s")
            )
            print(f"  {rel}    {item['matches']} {unit}", " ".join(item["ids"]))


def stage_derived(args, entries, replacements, folder):
    # Prepare and validate every replacement before the first live edit.
    for rel, data in replacements.items():
        original = args.data_dir / rel
        backup, staged = folder / "derived" / rel, folder / "stage" / rel
        before = original.stat()
        if before.st_dev != folder.stat().st_dev or not os.access(original.parent, os.W_OK | os.X_OK):
            raise RuntimeError(
                f"Need writable directories on the same filesystem as the backup for {original}"
            )
        backup.parent.mkdir(parents=True, exist_ok=True)
        staged.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(original, backup)
        if file_stat(backup) != entries[rel]["sha256"]:
            raise RuntimeError(f"{rel} changed while preparing the backup.")
        if data is None:
            print("Removing selected columns from", rel, flush=True)
            filter_matrix(backup, staged, set(args.ids))
        else:
            staged.write_bytes(data)
            if file_stat(staged) != entries[rel]["result"]["sha256"]:
                raise RuntimeError(f"File verification failed for {rel}")
        if (staged.stat().st_uid, staged.stat().st_gid) != (before.st_uid, before.st_gid):
            try:
                os.chown(staged, before.st_uid, before.st_gid)
            except PermissionError as exc:
                raise PermissionError(
                    f"Cannot preserve ownership of {original}. Run --derived-only "
                    "as the file owner on the host and omit --clean-derived in Docker."
                ) from exc
        os.chmod(staged, stat.S_IMODE(before.st_mode) & 0o777)
        with staged.open("rb") as f:
            os.fsync(f.fileno())


def publish_derived(args, entries, replacements, folder):
    replaced = []
    try:
        # Replacing each file is atomic. Keep private copies for group rollback.
        for rel in replacements:
            original = args.data_dir / rel
            if file_stat(original) != entries[rel]["sha256"]:
                raise RuntimeError(f"{rel} changed. Preview again.")
            os.replace(folder / "stage" / rel, original)
            replaced.append(rel)
        _, pending = inspect_derived(args)
        if pending:
            raise RuntimeError("Matching QR codes remain in the selected working files.")
    except BaseException:
        for rel in reversed(replaced):
            rollback = folder / "stage" / rel
            shutil.copy2(folder / "derived" / rel, rollback)
            os.replace(rollback, args.data_dir / rel)
        raise
    print(
        f"Verified {len(replaced)} filtered files. No matching IDs remain in the inspected working files."
    )


def preview(plan):
    db, user, host, port, _ = plan["db"]
    print(f"PostgreSQL  {user}@{host}:{port}/{db}")
    print("MinIO      ", plan["endpoint"], "  Bucket", plan["bucket"])
    width = max(len(pair) for pair in plan["rows"])
    print(f"{'QR/marker':{width}} |     summary | legacy OTUs | raw columns |  raw counts")
    for pair, found in plan["rows"].items():
        counts = [found.get(t, [0])[0] for t in (SUMMARY, LEGACY, SAMPLES, COUNTS)]
        print(f"{pair:{width}}", *(f"{n:11}" for n in counts), sep=" | ")
    requested = {pair.split("/")[0] for pair in plan["rows"]}
    found_ids = {pair.split("/")[0] for pair, found in plan["rows"].items() if found}
    for qr in sorted(requested - found_ids):
        print(f"Check {qr}. No matching database rows for the selected markers.")
    if LEGACY not in plan["targets"]:
        print("No legacy sample_otu_counts table.")
    if SAMPLES in plan["targets"]:
        print("PURGE RAW includes matching raw columns and counts in ALL uploads.")
    else:
        print("Raw columns and counts shown for context. They will be kept.")
    for t in plan["targets"]:
        print(f"Planned removal    {count(plan['rows'], t):8} rows from {t}")
    print(f"Planned removal    {len(plan['minio'])} MinIO and {len(plan['local'])} local chart PNGs")
    for key in plan["minio"]:
        print("  MinIO", key)
    for rel in plan["local"]:
        print("  Local", Path(plan["data_dir"]) / rel)


def compare_membership(cur, membership, ids):
    # Mirror the chart generator's current sample set. Report unrelated differences only.
    if not membership:
        return
    cur.execute("""
        SELECT DISTINCT UPPER(sta.sample_id)
        FROM public.sample_taxon_abundance sta
        JOIN public.biodiversity_uploads bu ON bu.upload_id = sta.source_upload_id
        WHERE UPPER(sta.marker) = '16S'
    """)
    expected = {row[0].strip() for row in cur} - set(ids)
    for name, retained in membership.items():
        if retained != expected:
            print(
                f"WARNING  {name} will still differ from the live 16S set "
                f"({len(expected - retained)} missing, {len(retained - expected)} extra). "
                "Other samples will be left alone."
            )
        else:
            print(f"Matched {name} to the {len(expected)} remaining live 16S samples.")


def database_plan(conn, args, params, client, bucket, endpoint, membership):
    conn.set_client_encoding("UTF8")
    conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
    with conn, conn.cursor() as cur:
        tables, targets = prepare(cur, False, args.purge_raw)
        cur.execute(
            "SELECT current_database(), current_user, host(inet_server_addr()), "
            "inet_server_port(), pg_postmaster_start_time()::text"
        )
        database = cur.fetchone()
        compare_membership(cur, membership, args.ids)
        rows = inspect_rows(cur, tables, params)
    objects, files = inspect_images(client, bucket, args)
    return {
        "db": database,
        "endpoint": endpoint,
        "bucket": bucket,
        "rows": rows,
        "targets": targets,
        "minio": objects,
        "local": files,
    }


def apply_database(args, conn, client, plan, params, folder):
    # The large CSV has already been staged, outside any database write lock.
    if inspect_images(client, plan["bucket"], args) != (plan["minio"], plan["local"]):
        raise RuntimeError("Plot inventory changed. Run a fresh preview.")
    for rel in plan["local"]:
        if not os.access((args.data_dir / rel).parent, os.W_OK | os.X_OK):
            raise PermissionError(f"Cannot remove the local plot at {rel}. Check directory permissions.")
    backup_images(client, plan, args.data_dir, folder)
    conn.set_session(readonly=False, isolation_level="READ COMMITTED")
    with conn, conn.cursor() as cur:
        tables, targets = prepare(cur, True, args.purge_raw)
        if targets != plan["targets"] or inspect_rows(cur, tables, params) != plan["rows"]:
            raise RuntimeError("Database selection changed. Run a fresh preview.")
        backup_rows(cur, targets, params, folder)
        with gzip.open(folder / "restore.sql.gz", "rb") as check:
            while check.read(1024 * 1024):
                pass
        (folder / "backup-complete").touch()
        delete_rows(cur, targets, params, plan["rows"])


def run(args, conn=None, client=None, bucket=None, endpoint=None):
    params = {"ids": args.ids, "markers": args.markers}
    print("APPLY requested" if args.apply is not None else "READ-ONLY PREVIEW", flush=True)
    membership = {}
    derived, replacements = inspect_derived(args, membership)
    plan = {
        "data_dir": str(args.data_dir),
        "selection": params,
        "derived": derived,
        "clean_derived": args.clean_derived,
        "derived_only": args.derived_only,
    }
    pending = bool(replacements)
    if conn is not None:
        plan.update(database_plan(conn, args, params, client, bucket, endpoint, membership))
        preview(plan)
        pending = (
            pending
            or plan["minio"]
            or plan["local"]
            or any(count(plan["rows"], t) for t in plan["targets"])
        )
    else:
        print("Working files only. PostgreSQL and plot storage are excluded.")
    if args.clean_derived:
        print("Working files under", args.data_dir)
        report_derived(derived)
        if replacements:
            approx = 2 * sum(derived[rel]["bytes"] for rel in replacements)
            print(
                f"Allow about {approx / 2**20:.1f} MiB for working file backups and staging, plus DB and PNG backups."
            )
        if not any(not item.get("missing") for item in derived.values()):
            print("WARNING  No working files found. Check the directory and container mounts.")
    if not pending:
        print("Nothing to delete in the selected scope.")
        return
    manifest = json.dumps(plan, sort_keys=True, indent=2) + "\n"
    token = hashlib.sha256(manifest.encode("utf-8")).hexdigest()[:16]
    if args.apply is None:
        print(f"No changes. Review, then repeat with the same arguments plus --apply {token}")
        return
    if token != args.apply:
        raise RuntimeError("Confirmation mismatch. Run a fresh preview and review it.")
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    folder = Path(tempfile.mkdtemp(prefix=f"biodiv-backup-{stamp}-", dir=args.data_dir))
    print("Private backup directory", folder, flush=True)
    (folder / "manifest.json").write_text(manifest, encoding="utf-8")
    stage_derived(args, derived, replacements, folder)
    if args.clean_derived and inspect_derived(args)[0] != derived:
        raise RuntimeError("Working files changed during staging. Run a fresh preview.")
    if conn is not None:
        apply_database(args, conn, client, plan, params, folder)
        print("PostgreSQL committed.", flush=True)
    else:
        (folder / "backup-complete").touch()
    try:
        if conn is not None:
            (folder / "db-committed").touch()
        if replacements:
            publish_derived(args, derived, replacements, folder)
        if conn is not None:
            delete_images(client, plan, args.data_dir)
            with conn, conn.cursor() as cur:
                if any(inspect_rows(cur, plan["targets"], params).values()):
                    raise RuntimeError("Matching database rows appeared again.")
            if any(inspect_images(client, bucket, args)):
                raise RuntimeError("Matching images remain or reappeared.")
            print("Verified zero remaining rows and PNGs in the selected scope.")
        (folder / "cleanup-complete").touch()
    except Exception as exc:
        status = "PostgreSQL committed. " if conn is not None else ""
        raise RuntimeError(
            status + f"Cleanup incomplete. Keep {folder}, fix the cause and preview again. {exc}"
        ) from exc
    if not args.clean_derived:
        print("Working files were excluded. Use --derived-only to filter them separately.")


def main():
    args = parse_args()
    os.umask(0o077)
    if args.derived_only:
        run(args)
    else:
        conn, client, bucket, endpoint = connect()
        with closing(conn):
            run(args, conn, client, bucket, endpoint)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:  # noqa: BLE001 - command-line error boundary
        print(f"ERROR  {error}", file=sys.stderr)
        sys.exit(1)
