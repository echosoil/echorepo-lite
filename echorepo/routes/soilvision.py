"""Optional, authenticated relay for a user-selected photo preview."""
import secrets

from flask import Blueprint, abort, jsonify, request, session

from .. import soilvision_client as client
from ..auth.decorators import login_required

bp = Blueprint("soilvision", __name__)


@bp.app_context_processor
def photo_controls():
    if not client.enabled() or not session.get("kc"):
        return {}
    return {"soilvision_token": session.setdefault("soilvision_csrf", secrets.token_hex(32))}


@bp.post("/soilvision/colour")
@login_required
def colour():
    if not client.enabled():
        abort(404)
    token = session.get("soilvision_csrf")
    supplied = request.headers.get("X-SoilVision-CSRF", "")
    if not token or not supplied.isascii() or not secrets.compare_digest(token, supplied):
        abort(403)
    if request.mimetype != "image/png" or request.headers.get("Content-Encoding", "identity") != "identity":
        abort(415)
    if not request.content_length or request.content_length > client.LIMIT:
        abort(413)
    body = request.stream.read(client.LIMIT + 1)
    if len(body) != request.content_length or not body.startswith(b"\x89PNG\r\n\x1a\n"):
        abort(422)
    try:
        result, status = client.analyse(body)
    except Exception:
        # Never forward upstream response text, credentials, paths or photo data.
        result, status = {}, 502
    response = jsonify(result)
    response.status_code = status
    response.headers["Cache-Control"] = "no-store"
    if status in (429, 503):
        response.headers["Retry-After"] = "2"
    return response
