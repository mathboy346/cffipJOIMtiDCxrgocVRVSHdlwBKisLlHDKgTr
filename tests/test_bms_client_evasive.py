"""No-network tests for the BMS client's evasive options: shard-stable
identity, curl_cffi profile selection with graceful fallback, sticky proxy
pinning, partner headers, and the FlareSolverr fallback wiring."""

import os
import unittest
from unittest.mock import Mock, patch

from backend.scrapers import flaresolverr
from backend.scrapers.sharded import client


class IdentityStabilityTests(unittest.TestCase):
    def setUp(self):
        client.reset_identity()

    def test_same_shard_keeps_identity_across_reset(self):
        with patch.dict(os.environ, {"SHARD_ID": "5"}, clear=False):
            client.reset_identity()
            first = client.get_identity()
            client.reset_identity()
            second = client.get_identity()
            # Same shard -> same UA, proxy, and impersonation profile even
            # after the session/cookie jar was reset.
            self.assertEqual(second.ua, first.ua)
            self.assertEqual(second.proxy, first.proxy)
            self.assertEqual(second.cffi_profile, first.cffi_profile)
            self.assertEqual(second.flaresolverr_session, f"shard-5-bms")

    def test_identity_derived_from_shard_id(self):
        ident = client.Identity(shard_id=3)
        self.assertEqual(ident.ua, client.USER_AGENTS[(3 - 1) % len(client.USER_AGENTS)])
        self.assertEqual(
            ident.cffi_profile,
            client.CURL_CFFI_PROFILES[(3 - 1) % len(client.CURL_CFFI_PROFILES)],
        )
        self.assertEqual(ident.flaresolverr_session, "shard-3-bms")

    def test_headers_keep_partner_header_and_no_ip_spoofing(self):
        with patch.dict(os.environ, {"BMS_PARTNER_HEADER": "X-Partner: acme"}, clear=False):
            ident = client.Identity(shard_id=1)
            hdrs = ident.headers()
            self.assertEqual(hdrs["X-Partner"], "acme")
            self.assertEqual(hdrs["User-Agent"], ident.ua)
            self.assertNotIn("X-Forwarded-For", hdrs)
            self.assertNotIn("Client-IP", hdrs)

    def test_partner_header_optional(self):
        with patch.dict(os.environ, {"BMS_PARTNER_HEADER": ""}, clear=False):
            hdrs = client.Identity(shard_id=1).headers()
            self.assertNotIn("X-Partner", hdrs)


class ProxyPinningTests(unittest.TestCase):
    def test_identity_pins_one_proxy_per_shard(self):
        env = {"SHARD_ID": "2", "BMS_PROXY_POOL": "http://a:8000,http://b:8000"}
        with patch.dict(os.environ, env, clear=False):
            ident = client.Identity(shard_id=2)
            self.assertEqual(ident.proxy, "http://b:8000")
            self.assertEqual(
                ident.proxies, {"http": "http://b:8000", "https": "http://b:8000"}
            )

    def test_no_pool_means_direct(self):
        env = {"SHARD_ID": "1"}
        with patch.dict(os.environ, env, clear=False):
            for k in ("BMS_PROXY_POOL", "PROXY_POOL"):
                os.environ.pop(k, None)
            ident = client.Identity(shard_id=1)
            self.assertIsNone(ident.proxy)
            self.assertIsNone(ident.proxies)

    def test_selected_proxy_description_masks_credentials(self):
        env = {"SHARD_ID": "1", "BMS_PROXY_POOL": "http://user:pass@a:8000"}
        with patch.dict(os.environ, env, clear=False):
            self.assertEqual(client.selected_proxy_description(), "http://a:8000")


class HttpClientSelectionTests(unittest.TestCase):
    def test_curl_cffi_selected_when_available(self):
        # The patched _curl_cffi_requests() stands in for the curl_cffi.requests
        # module, so the session is built via fake.Session(impersonate=...).
        fake = Mock()
        with (
            patch.object(client, "_curl_cffi_requests", return_value=fake),
            patch.dict(os.environ, {"BMS_HTTP_CLIENT": "curl_cffi"}, clear=False),
        ):
            self.assertEqual(client.http_client_name(), "curl_cffi")
            ident = client.Identity(shard_id=1)
            fake.Session.assert_called_once_with(impersonate=ident.cffi_profile)

    def test_curl_cffi_profiles_avoid_chrome(self):
        for sid in range(1, 9):
            self.assertNotEqual(client.curl_cffi_profile_for(sid), "chrome")
            self.assertIn(
                client.curl_cffi_profile_for(sid), client.CURL_CFFI_PROFILES
            )

    def test_falls_back_when_curl_cffi_unavailable(self):
        expected = "cloudscraper" if client.cloudscraper is not None else "requests"
        with (
            patch.object(client, "_curl_cffi_requests", return_value=None),
            patch.dict(os.environ, {"BMS_HTTP_CLIENT": "curl_cffi"}, clear=False),
        ):
            self.assertEqual(client.http_client_name(), expected)
            # Identity still builds a usable session without curl_cffi.
            self.assertIsNotNone(client.Identity(shard_id=1).session)

    def test_default_is_cloudscraper_when_env_unset(self):
        expected = "cloudscraper" if client.cloudscraper is not None else "requests"
        with patch.dict(os.environ, {"BMS_HTTP_CLIENT": ""}, clear=False):
            self.assertEqual(client.http_client_name(), expected)

    def test_explicit_cloudscraper_choice(self):
        with patch.dict(os.environ, {"BMS_HTTP_CLIENT": "cloudscraper"}, clear=False):
            self.assertEqual(client.http_client_name(), "cloudscraper")


class FetchApiRawTests(unittest.TestCase):
    """fetch_api_raw wiring: proxies passed through, FlareSolverr fallback on
    blocked/challenge responses, BlockedError when the fallback is off/fails."""

    def _identity(self):
        ident = client.Identity(shard_id=1)
        ident.session = Mock()
        return ident

    def test_success_json_returned(self):
        resp = Mock()
        resp.status_code = 200
        resp.text = '{"shows": []}'
        resp.json.return_value = {"shows": []}
        ident = self._identity()
        ident.session.get.return_value = resp
        with patch.object(client, "get_identity", return_value=ident):
            self.assertEqual(client.fetch_api_raw("V1", "20261228"), {"shows": []})
        _, kwargs = ident.session.get.call_args
        self.assertIn("headers", kwargs)
        self.assertEqual(kwargs["timeout"], client.API_TIMEOUT)

    def test_proxies_passed_when_pinned(self):
        resp = Mock()
        resp.status_code = 200
        resp.text = '{"shows": []}'
        resp.json.return_value = {"shows": []}
        ident = self._identity()
        ident.proxies = {"http": "http://p:8000", "https": "http://p:8000"}
        ident.session.get.return_value = resp
        with patch.object(client, "get_identity", return_value=ident):
            client.fetch_api_raw("V1", "20261228")
        _, kwargs = ident.session.get.call_args
        self.assertEqual(kwargs["proxies"], ident.proxies)

    def test_403_without_flaresolverr_raises_blocked(self):
        resp = Mock()
        resp.status_code = 403
        resp.text = ""
        ident = self._identity()
        ident.session.get.return_value = resp
        env = {"FLARESOLVERR_URL": ""}
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.dict(os.environ, env, clear=False),
        ):
            with self.assertRaises(client.BlockedError):
                client.fetch_api_raw("V1", "20261228")

    def test_403_with_flaresolverr_returns_solved_json(self):
        resp = Mock()
        resp.status_code = 403
        resp.text = ""
        ident = self._identity()
        ident.session.get.return_value = resp
        env = {"FLARESOLVERR_URL": "http://fs:8191", "SHARD_ID": "1"}
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.object(flaresolverr, "fetch_json", return_value={"shows": ["x"]}) as fj,
            patch.dict(os.environ, env, clear=False),
        ):
            data = client.fetch_api_raw("V1", "20261228")
        self.assertEqual(data, {"shows": ["x"]})
        # The fallback used this shard's stable FlareSolverr session name.
        self.assertEqual(fj.call_args.kwargs["session"], "shard-1-bms")

    def test_challenge_page_with_flaresolverr_returns_solved_json(self):
        resp = Mock()
        resp.status_code = 200
        resp.text = "<html><div class='cf-challenge'>Attention Required!</div></html>"
        ident = self._identity()
        ident.session.get.return_value = resp
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.object(flaresolverr, "fetch_json", return_value={"ok": True}),
            patch.dict(os.environ, env, clear=False),
        ):
            self.assertEqual(client.fetch_api_raw("V1", "20261228"), {"ok": True})

    def test_403_with_failing_flaresolverr_still_raises_blocked(self):
        resp = Mock()
        resp.status_code = 403
        resp.text = ""
        ident = self._identity()
        ident.session.get.return_value = resp
        env = {"FLARESOLVERR_URL": "http://fs:8191"}
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.object(flaresolverr, "fetch_json", return_value=None),
            patch.dict(os.environ, env, clear=False),
        ):
            with self.assertRaises(client.BlockedError):
                client.fetch_api_raw("V1", "20261228")


class WorkerFallbackTests(unittest.TestCase):
    """fetch_api_raw falls back to the BMS Worker on a 403 when configured."""

    def _identity(self):
        ident = client.Identity(shard_id=1)
        ident.session = Mock()
        return ident

    def test_403_with_worker_configured_returns_worker_json(self):
        resp = Mock()
        resp.status_code = 403
        resp.text = ""
        ident = self._identity()
        ident.session.get.return_value = resp
        worker_resp = Mock()
        worker_resp.status_code = 200
        worker_resp.text = '{"shows": ["worker"]}'
        worker_resp.json.return_value = {"shows": ["worker"]}
        fake_requests = Mock()
        fake_requests.get.return_value = worker_resp
        env = {
            "FLARESOLVERR_URL": "",
            "BMS_WORKER_URL": "https://worker.example",
            "BMS_WORKER_KEY": "k",
        }
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.object(client, "requests", fake_requests),
            patch.dict(os.environ, env, clear=False),
        ):
            data = client.fetch_api_raw("V1", "20261228")
        self.assertEqual(data, {"shows": ["worker"]})
        _, kwargs = fake_requests.get.call_args
        self.assertEqual(kwargs["params"], {"v": "V1", "d": "20261228"})
        self.assertEqual(kwargs["headers"], {"x-worker-key": "k"})

    def test_403_with_failing_worker_still_raises_blocked(self):
        resp = Mock()
        resp.status_code = 403
        resp.text = ""
        ident = self._identity()
        ident.session.get.return_value = resp
        worker_resp = Mock()
        worker_resp.status_code = 502
        worker_resp.text = "denied"
        fake_requests = Mock()
        fake_requests.get.return_value = worker_resp
        env = {
            "FLARESOLVERR_URL": "",
            "BMS_WORKER_URL": "https://worker.example",
            "BMS_WORKER_KEY": "k",
        }
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.object(client, "requests", fake_requests),
            patch.dict(os.environ, env, clear=False),
        ):
            with self.assertRaises(client.BlockedError):
                client.fetch_api_raw("V1", "20261228")

    def test_403_without_worker_raises_blocked(self):
        resp = Mock()
        resp.status_code = 403
        resp.text = ""
        ident = self._identity()
        ident.session.get.return_value = resp
        env = {
            "FLARESOLVERR_URL": "",
            "BMS_WORKER_URL": "",
            "BMS_WORKER_KEY": "",
        }
        with (
            patch.object(client, "get_identity", return_value=ident),
            patch.dict(os.environ, env, clear=False),
        ):
            with self.assertRaises(client.BlockedError):
                client.fetch_api_raw("V1", "20261228")


if __name__ == "__main__":
    unittest.main()
