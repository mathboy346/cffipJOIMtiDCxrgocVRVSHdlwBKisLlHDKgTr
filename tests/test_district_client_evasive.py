"""No-network tests for the District client's evasive options: persistent
shard-local session, sticky proxy pinning, and the FlareSolverr fallback
ahead of the Worker fallback on 403s."""

import json
import os
import unittest
from unittest.mock import Mock, patch

from backend.scrapers.district import client


class SessionBuildTests(unittest.TestCase):
    def test_session_with_sticky_proxy(self):
        env = {
            "SHARD_ID": "3",
            "DISTRICT_PROXY_POOL": "http://a:8000,http://b:8000,http://c:8000",
        }
        with patch.dict(os.environ, env, clear=False):
            session = client.build_session()
        # Shard 3 of a 3-proxy pool pins the third proxy (0-based index 2).
        self.assertEqual(session.proxies.get("http"), "http://c:8000")
        self.assertEqual(session.proxies.get("https"), "http://c:8000")

    def test_session_direct_when_pool_unset(self):
        with patch.dict(os.environ, {}, clear=False):
            for k in ("SHARD_ID", "DISTRICT_PROXY_POOL", "PROXY_POOL"):
                os.environ.pop(k, None)
            session = client.build_session()
        self.assertEqual(session.proxies, {})

    def test_selected_proxy_description_masks_credentials(self):
        env = {"SHARD_ID": "1", "DISTRICT_PROXY_POOL": "http://user:pass@a:8000"}
        with patch.dict(os.environ, env, clear=False):
            self.assertEqual(client.selected_proxy_description(), "http://a:8000")

    def test_get_session_is_reused(self):
        # The shard-local session (cookie jar) persists across fetches.
        with patch.dict(os.environ, {}, clear=False):
            client._SESSION = None
            first = client._get_session()
            second = client._get_session()
        self.assertIs(first, second)
        client._SESSION = None

    def test_curl_cffi_selected_when_available(self):
        fake = Mock()
        env = {"SHARD_ID": "2", "DISTRICT_HTTP_CLIENT": "curl_cffi"}
        with (
            patch.object(client, "cffi_requests", fake),
            patch.dict(os.environ, env, clear=False),
        ):
            session = client.build_session()
            expected_profile = client._cffi_profile()
        fake.Session.assert_called_once_with(impersonate=expected_profile)
        self.assertEqual(expected_profile, client.CURL_CFFI_PROFILES[(2 - 1) % 2])

    def test_falls_back_to_requests_when_curl_cffi_unavailable(self):
        env = {"DISTRICT_HTTP_CLIENT": "curl_cffi"}
        with (
            patch.object(client, "cffi_requests", None),
            patch.dict(os.environ, env, clear=False),
        ):
            session = client.build_session()
        self.assertIsInstance(session, client.requests.Session)

    def test_default_is_requests_when_env_unset(self):
        with patch.dict(os.environ, {"DISTRICT_HTTP_CLIENT": ""}, clear=False):
            session = client.build_session()
        self.assertIsInstance(session, client.requests.Session)


class ListingFetchTests(unittest.TestCase):
    def test_listing_uses_shard_session(self):
        resp = Mock(status_code=200, text="<html>listing</html>")
        resp.raise_for_status.return_value = None
        session = Mock()
        session.get.return_value = resp
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.dict(os.environ, {"FLARESOLVERR_URL": ""}, clear=False),
        ):
            out = client.fetch_movies_listing_html()
        self.assertEqual(out, "<html>listing</html>")
        args, _ = session.get.call_args
        self.assertIn("district.in/movies", args[0])

    def test_listing_flaresolverr_on_403(self):
        resp = Mock(status_code=403)
        session = Mock()
        session.get.return_value = resp
        env = {"FLARESOLVERR_URL": "http://fs:8191", "SHARD_ID": "2"}
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.object(client.flaresolverr, "fetch_html", return_value="<html>solved</html>") as fh,
            patch.dict(os.environ, env, clear=False),
        ):
            out = client.fetch_movies_listing_html()
        self.assertEqual(out, "<html>solved</html>")
        # FlareSolverr got this shard's stable session name.
        self.assertEqual(fh.call_args.kwargs["session"], "shard-2-district")

    def test_listing_worker_fallback_when_flaresolverr_off(self):
        resp403 = Mock(status_code=403)
        resp200 = Mock(status_code=200, text="<html>worker</html>")
        resp200.raise_for_status.return_value = None
        session = Mock()
        session.get.return_value = resp403
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.object(client, "_worker_configured", return_value=True),
            patch.object(client, "_via_worker", return_value=resp200) as vw,
            patch.dict(os.environ, {"FLARESOLVERR_URL": ""}, clear=False),
        ):
            out = client.fetch_movies_listing_html()
        self.assertEqual(out, "<html>worker</html>")
        vw.assert_called_once()


class SessionsFetchTests(unittest.TestCase):
    def _next_data_html(self, payload: dict) -> str:
        return (
            '<script id="__NEXT_DATA__" type="application/json">'
            + json.dumps(payload)
            + "</script>"
        )

    def test_success_parses_next_data(self):
        payload = {"props": {"pageProps": {"selectedShowDate": "2026-12-28"}}}
        resp = Mock(status_code=200, text=self._next_data_html(payload))
        session = Mock()
        session.get.return_value = resp
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.dict(os.environ, {"FLARESOLVERR_URL": ""}, clear=False),
        ):
            data = client.fetch_movie_sessions_raw(
                "123", "mumbai", from_date="2026-12-28"
            )
        self.assertEqual(data, payload)
        _, kwargs = session.get.call_args
        self.assertEqual(kwargs["params"], {"fromdate": "2026-12-28"})

    def test_403_flaresolverr_html_parsed(self):
        payload = {"props": {"pageProps": {"selectedShowDate": "2026-12-28"}}}
        resp = Mock(status_code=403)
        session = Mock()
        session.get.return_value = resp
        env = {"FLARESOLVERR_URL": "http://fs:8191", "SHARD_ID": "4"}
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.object(
                client.flaresolverr,
                "fetch_html",
                return_value=self._next_data_html(payload),
            ) as fh,
            patch.dict(os.environ, env, clear=False),
        ):
            data = client.fetch_movie_sessions_raw("123", "mumbai")
        self.assertEqual(data, payload)
        self.assertEqual(fh.call_args.kwargs["session"], "shard-4-district")

    def test_403_worker_fallback_when_flaresolverr_off(self):
        resp403 = Mock(status_code=403)
        resp200 = Mock(status_code=200)
        resp200.json.return_value = {"props": {"pageProps": {}}}
        session = Mock()
        session.get.return_value = resp403
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.object(client, "_worker_configured", return_value=True),
            patch.object(client, "_via_worker", return_value=resp200) as vw,
            patch.dict(os.environ, {"FLARESOLVERR_URL": ""}, clear=False),
        ):
            data = client.fetch_movie_sessions_raw("123", "mumbai", from_date="2026-12-28")
        self.assertEqual(data, {"props": {"pageProps": {}}})
        vw.assert_called_once()
        self.assertEqual(vw.call_args.args[0]["from_date"], "2026-12-28")

    def test_404_raises_not_found(self):
        resp = Mock(status_code=404)
        session = Mock()
        session.get.return_value = resp
        with (
            patch.object(client, "_get_session", return_value=session),
            patch.dict(os.environ, {"FLARESOLVERR_URL": ""}, clear=False),
        ):
            with self.assertRaises(client.NotFoundError):
                client.fetch_movie_sessions_raw("123", "mumbai")


if __name__ == "__main__":
    unittest.main()
