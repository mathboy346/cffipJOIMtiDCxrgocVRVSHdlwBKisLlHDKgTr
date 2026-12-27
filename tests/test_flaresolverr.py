"""No-network tests for the optional FlareSolverr fallback.

All HTTP is mocked: the request shape, endpoint normalisation, and response
handling are asserted without any real FlareSolverr or network access.
"""

import os
import unittest
from unittest.mock import Mock, patch

from backend.scrapers import flaresolverr


def _fake_response(payload):
    resp = Mock()
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    return resp


class EnabledTests(unittest.TestCase):
    def test_unset_is_disabled(self):
        with patch.dict(os.environ, {"FLARESOLVERR_URL": ""}, clear=False):
            self.assertFalse(flaresolverr.enabled())

    def test_set_is_enabled(self):
        with patch.dict(os.environ, {"FLARESOLVERR_URL": "http://fs:8191"}, clear=False):
            self.assertTrue(flaresolverr.enabled())


class EndpointTests(unittest.TestCase):
    def test_appends_v1_to_bare_host(self):
        with patch.dict(os.environ, {"FLARESOLVERR_URL": "http://fs.example:8191"}, clear=False):
            self.assertEqual(
                flaresolverr.endpoint_url(), "http://fs.example:8191/v1"
            )

    def test_keeps_existing_v1_path(self):
        with patch.dict(os.environ, {"FLARESOLVERR_URL": "http://fs.example:8191/v1/"}, clear=False):
            self.assertEqual(
                flaresolverr.endpoint_url(), "http://fs.example:8191/v1"
            )


class BuildRequestTests(unittest.TestCase):
    def test_request_shape(self):
        req = flaresolverr.build_request(
            "https://example.com/x", "shard-3-bms", max_timeout_ms=30000
        )
        self.assertEqual(req["cmd"], "request.get")
        self.assertEqual(req["url"], "https://example.com/x")
        self.assertEqual(req["maxTimeout"], 30000)
        self.assertEqual(req["session"], "shard-3-bms")


class FetchTests(unittest.TestCase):
    def test_fetch_html_returns_solution_html(self):
        payload = {
            "status": "ok",
            "message": "solved",
            "solution": {"status": 200, "html": "<html>hi</html>"},
        }
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(flaresolverr.requests, "post", return_value=_fake_response(payload)) as post,
            patch.dict(os.environ, env, clear=False),
        ):
            html = flaresolverr.fetch_html("https://example.com/x", "shard-1-bms")
        self.assertEqual(html, "<html>hi</html>")
        # The request actually POSTed has the expected shape/endpoint.
        args, kwargs = post.call_args
        self.assertEqual(args[0], "http://fs:8191/v1")
        self.assertEqual(kwargs["json"]["cmd"], "request.get")
        self.assertEqual(kwargs["json"]["url"], "https://example.com/x")
        self.assertEqual(kwargs["json"]["session"], "shard-1-bms")

    def test_fetch_json_parses_solved_json(self):
        payload = {"status": "ok", "solution": {"status": 200, "html": '{"shows": [1]}'}}
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(flaresolverr.requests, "post", return_value=_fake_response(payload)),
            patch.dict(os.environ, env, clear=False),
        ):
            data = flaresolverr.fetch_json("https://example.com/x", "shard-1-bms")
        self.assertEqual(data, {"shows": [1]})

    def test_non_ok_status_is_none(self):
        payload = {"status": "error", "message": "boom"}
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(flaresolverr.requests, "post", return_value=_fake_response(payload)),
            patch.dict(os.environ, env, clear=False),
        ):
            self.assertIsNone(flaresolverr.fetch_html("https://example.com/x", "s"))

    def test_missing_solution_is_none(self):
        payload = {"status": "ok", "message": "still solving"}
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(flaresolverr.requests, "post", return_value=_fake_response(payload)),
            patch.dict(os.environ, env, clear=False),
        ):
            self.assertIsNone(flaresolverr.fetch_html("https://example.com/x", "s"))

    def test_transport_error_is_none(self):
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(flaresolverr.requests, "post", side_effect=OSError("boom")),
            patch.dict(os.environ, env, clear=False),
        ):
            self.assertIsNone(flaresolverr.fetch_html("https://example.com/x", "s"))

    def test_non_json_solved_html_is_none(self):
        payload = {"status": "ok", "solution": {"status": 200, "html": "<html>not json</html>"}}
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(flaresolverr.requests, "post", return_value=_fake_response(payload)),
            patch.dict(os.environ, env, clear=False),
        ):
            self.assertIsNone(flaresolverr.fetch_json("https://example.com/x", "s"))

    def test_disabled_short_circuits_without_http(self):
        env = {"FLARESOLVERR_URL": ""}
        with (
            patch.object(flaresolverr.requests, "post") as post,
            patch.dict(os.environ, env, clear=False),
        ):
            self.assertIsNone(flaresolverr.fetch_html("https://example.com/x", "s"))
            self.assertIsNone(flaresolverr.fetch_json("https://example.com/x", "s"))
            post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
