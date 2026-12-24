"""WI5-2 metadata inventory. No record rows, credentials or uploads."""
import argparse
import hashlib
import json
import re
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, build_opener

RECORDS = ("23784504", "22014977", "24572403")
MAX = 4 * 1024 * 1024


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def fetch(url):
    with build_opener(NoRedirect).open(url, timeout=20) as response:
        payload = response.read(MAX + 1)
    if len(payload) > MAX:
        raise ValueError("metadata size limit")
    return payload


def value(item):
    if isinstance(item, dict):
        item = item.get("@id") or item.get("id")
    return item.strip() if isinstance(item, str) else ""


def absolute(item):
    uri = value(item)
    return bool(re.fullmatch(r"https?://[^\s{}]+", uri) and urlsplit(uri).hostname)


def inspect_csvw(payload):
    data = json.loads(payload)
    tables = data["tables"] if "tables" in data else [data]
    if not isinstance(tables, list) or not tables:
        raise ValueError("no table definitions")
    rows = []
    for table in tables:
        schema = table["tableSchema"]
        columns = schema["columns"]
        if not isinstance(columns, list) or not columns:
            raise ValueError("no columns")
        gaps = []
        mapped = described = 0
        for index, col in enumerate(columns, 1):
            name = value(col.get("name")) or f"column_{index}"
            uri = col.get("propertyUrl", schema.get("propertyUrl", table.get("propertyUrl")))
            if absolute(uri):
                mapped += 1
            else:
                gaps.append(name)
            described += bool(col.get("description") or col.get("dc:description"))
        rows.append(dict(table=Path(urlsplit(table["url"]).path).name, columns=len(columns),
                         described=described, absolute_properties=mapped, review_columns=gaps,
                         declared_sha256=bool(re.fullmatch("[a-fA-F0-9]{64}", value(table.get("schema:sha256"))))))
    return dict(csvw_sha256=hashlib.sha256(payload).hexdigest(),
                identifier=value(data.get("dc:identifier")), licence=value(data.get("dc:license")),
                source_declared=bool(data.get("dc:source")), tables=rows)


def remote(record, get=fetch):
    base = "https://zenodo.org/api/records/" + record
    data = json.loads(get(base))
    meta = data["metadata"]
    doi = "10.5281/zenodo." + record
    if str(data["id"]) != record or (data.get("doi") or meta.get("doi")) != doi:
        raise ValueError("version mismatch")
    files = {f["key"]: f for f in data["files"]}
    result = dict(record=record, doi=doi, access=meta.get("access_right"),
                  licence=value(meta.get("license")), files=len(files),
                  provenance_files=[k for k in files if "provenance" in k.lower()],
                  declared_checksums=sum(bool(f.get("checksum")) for f in files.values()))
    names = [k for k in files if k in ("file.json", "csvw.json") or k.endswith(".csvw.json")]
    if len(names) != 1:
        return dict(result, status="NOT_ASSESSED", reason="No unique supported CSVW attachment")
    name = names[0]
    payload = get(base + "/files/" + name + "/content")
    algorithm, expected = files[name]["checksum"].split(":", 1)
    if algorithm not in ("md5", "sha256") or hashlib.new(
            algorithm, payload, usedforsecurity=False).hexdigest() != expected:
        raise ValueError("checksum mismatch")
    csvw = inspect_csvw(payload)
    result["identifier_matches"] = csvw["identifier"] in (doi, "https://doi.org/" + doi)
    return dict(result, status="OBSERVED", csvw=csvw)


def markdown(results):
    lines = ["# WI5-2 FAIR metadata baseline", "",
             "Counts describe metadata declarations only. URI presence does not establish semantic accuracy.",
             "Provenance filenames alone cannot establish reproducibility. No FAIR score is assigned."]
    for item in results:
        lines.extend(["", f"## {item['record']} — {item['status']}", ""])
        if "reason" in item:
            lines.append(item["reason"])
        if "doi" in item:
            lines.append(f"Access: {item['access']} · Licence: {item['licence'] or 'unknown'} · "
                         f"Checksums declared: {item['declared_checksums']}/{item['files']} · "
                         f"Provenance filenames: {len(item['provenance_files'])}")
        if "csvw" not in item:
            continue
        data = item["csvw"]
        lines.extend(["", "CSVW identifier: " + (data["identifier"] or "unreported"),
                      "", "CSVW licence: " + (data["licence"] or "unreported"),
                      "", "CSVW source declared: " + str(data["source_declared"]),
                      "", "| Table | Columns | Descriptions | Absolute property URIs |",
                      "| --- | ---: | ---: | ---: |"])
        rows = data["tables"]
        for row in rows:
            lines.append("| {table} | {columns} | {described} | {absolute_properties} |".format(**row))
        n = sum(r["columns"] for r in rows)
        mapped = sum(r["absolute_properties"] for r in rows)
        lines.extend(["", f"Absolute property annotations: {mapped}/{n} ({mapped/n:.1%}).",
                      "", "### Columns for semantic review", ""])
        for row in rows:
            if row["review_columns"]:
                lines.append("- " + row["table"] + ": " + ", ".join(row["review_columns"]))
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--csvw", type=Path, nargs="+")
    group.add_argument("--zenodo", action="store_true", help="Read three pinned public releases")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    results = []
    for entry in args.csvw or RECORDS:
        key = entry.name if args.csvw else entry
        try:
            if args.csvw:
                if entry.stat().st_size > MAX:
                    raise ValueError("metadata size limit")
                result = dict(record=key, status="OBSERVED", csvw=inspect_csvw(entry.read_bytes()))
            else:
                result = remote(entry)
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            result = dict(record=key, status="NOT_ASSESSED", reason=type(exc).__name__)
        results.append(result)
    args.output.mkdir(parents=True, exist_ok=False)
    (args.output/"baseline.json").write_text(json.dumps(results, indent=2)+"\n", encoding="utf-8")
    (args.output/"baseline.md").write_text(markdown(results), encoding="utf-8")
    return int(any(r["status"] != "OBSERVED" for r in results))


if __name__ == "__main__":
    raise SystemExit(main())
