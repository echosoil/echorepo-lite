from unittest.mock import patch

from flask import Flask

from echorepo.routes.soilvision import bp


def test_soilvision_relay(monkeypatch):
    app = Flask(__name__)
    app.secret_key = "test-only"
    app.register_blueprint(bp)
    app.add_url_rule("/login", "auth.login", lambda: "login")
    url = "/soilvision/colour"
    browser = app.test_client()
    png = b"\x89PNG\r\n\x1a\nmock"
    headers = {"X-SoilVision-CSRF": "token"}
    with patch("echorepo.routes.soilvision.client.analyse") as analyse:
        assert browser.post(url).status_code == 302
        with browser.session_transaction() as state:
            state.update(kc={"sub": "test"}, soilvision_csrf="token")
        monkeypatch.delenv("SOILVISION_ENABLED", raising=False)
        assert browser.post(url).status_code == 404
        monkeypatch.setenv("SOILVISION_ENABLED", "1")
        assert browser.post(url).status_code == 403
        assert browser.post(url, headers=headers, data=b"url").status_code == 415
        options = dict(headers=headers, content_type="image/png")
        assert browser.post(url, data=b"bad", **options).status_code == 422
        analyse.assert_not_called()
        analyse.return_value = ({"status": "review"}, 200)
        response = browser.post(url, data=png, **options)
        analyse.assert_called_once_with(png)
        assert response.json == {"status": "review"}
        assert response.headers["Cache-Control"] == "no-store"
        analyse.side_effect = ValueError("private")
        response = browser.post(url, data=png, **options)
        assert response.status_code == 502 and b"private" not in response.data
