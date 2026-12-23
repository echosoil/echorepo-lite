import importlib.util
import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "soilvision_client", Path(__file__).resolve().parents[1] / "echorepo/soilvision_client.py"
)
client = importlib.util.module_from_spec(spec)
spec.loader.exec_module(client)


class ClientTests(unittest.TestCase):
    def test_contract(self):
        data = dict(schema="echorepo-colour-v1", status="review", lab=[33, 2, 1],
                    reference_sha256="a"*64, munsell=None, private="secret")
        self.assertNotIn("private", client.compact(data))
        for bad in (dict(schema="unknown"), dict(lab=[float("nan"), 1, 2]),
                    dict(status="unrecognised"), dict(reference_sha256=None)):
            with self.assertRaises(ValueError):
                client.compact({**data, **bad})

    @patch.dict(os.environ, {"SOILVISION_ORIGIN": "http://example.test"}, clear=True)
    def test_insecure_origin(self):
        self.assertFalse(client.enabled())
        with self.assertRaises(ValueError):
            client.analyse(b"pixels")

    @patch.dict(os.environ, {"SOILVISION_ORIGIN": "https://example.test",
                             "SOILVISION_PASSWORD_FILE": "/mock",
                             "SOILVISION_USERNAME": "test"}, clear=True)
    @patch.object(Path, "read_text", return_value="password")
    @patch.object(client.requests, "Session")
    def test_no_redirect_or_forwarded_headers(self, session, password):
        post = session.return_value.__enter__.return_value.post
        reply = post.return_value.__enter__.return_value
        for upstream, status in [(302, 502), (401, 502), (429, 429), (503, 503), (422, 422)]:
            reply.status_code = upstream
            self.assertEqual(client.analyse(b"pixels"), ({}, status))
        reply.status_code = 200
        reply.raw.read.return_value = json.dumps(dict(
            schema="echorepo-colour-v1", reference_sha256="a"*64,
            status="insufficient_soil_pixels"
        )).encode()
        self.assertEqual(client.analyse(b"pixels")[1], 200)
        self.assertEqual(post.call_args.args[0], "https://example.test/api/v1/analyze?echorepo=true")
        options = post.call_args.kwargs
        self.assertFalse(options["allow_redirects"])
        self.assertTrue(options["verify"])
        self.assertEqual(options["headers"], {"Content-Type": "image/png"})
        self.assertEqual(options["data"], b"pixels")
