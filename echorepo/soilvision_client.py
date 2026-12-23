"""Fixed-destination client. No sample identifiers, query input or user credentials."""
import json
import math
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

import requests

LIMIT = 8 * 1024 * 1024


def enabled():
    return os.getenv("SOILVISION_ENABLED") == "1"


def analyse(pixels):
    origin = urlsplit(os.environ["SOILVISION_ORIGIN"])
    if (origin.scheme != "https" or not origin.hostname or origin.username is not None
            or origin.path not in ("", "/") or origin.query or origin.fragment):
        raise ValueError("Invalid SoilVision origin")
    password = Path(os.environ["SOILVISION_PASSWORD_FILE"]).read_text().strip()
    if not password:
        raise ValueError("Missing pilot password")
    url = f"https://{origin.netloc}/api/v1/analyze?echorepo=true"
    with requests.Session() as client:
        client.trust_env = False
        with client.post(
            url, data=pixels, headers={"Content-Type": "image/png"},
            auth=(os.environ["SOILVISION_USERNAME"], password),
            verify=os.getenv("SOILVISION_CA_FILE") or True,
            timeout=(3, 20), allow_redirects=False, stream=True,
        ) as response:
            if response.status_code in (413, 415, 422, 429, 503):
                return {}, response.status_code
            if response.status_code != 200:
                return {}, 502
            raw = response.raw.read(16385, decode_content=True)
            if len(raw) > 16384:
                return {}, 502
            data = json.loads(raw)
    return compact(data), 200


def compact(data):
    if (not isinstance(data, dict) or data.get("schema") != "echorepo-colour-v1"
            or data.get("status") not in ("ok", "review", "insufficient_soil_pixels")
            or not re.fullmatch("[0-9a-f]{64}", str(data.get("reference_sha256")))):
        raise ValueError("Unexpected response")
    lab = data.get("lab")
    if lab is not None and not (
        isinstance(lab, list) and len(lab) == 3 and
        all(type(v) in (float, int) and math.isfinite(v) for v in lab)
    ):
        raise ValueError("Unexpected Lab")
    if data["status"] == "ok" and lab is None:
        raise ValueError("Missing Lab")
    match = data.get("munsell")
    if match is not None and (not isinstance(match, str) or len(match) > 64):
        raise ValueError("Unexpected notation")
    return dict(status=data["status"], lab=lab, munsell=match,
                reference_sha256=data["reference_sha256"])
