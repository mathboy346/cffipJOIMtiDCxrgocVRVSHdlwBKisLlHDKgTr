"""No-network tests for proxy-pool parsing and sticky per-shard selection."""

import os
import unittest
from unittest.mock import patch

from backend.scrapers import proxy_pool


class ParseProxyPoolTests(unittest.TestCase):
    def test_comma_separated(self):
        pool = proxy_pool.parse_proxy_pool("http://a:8000, http://b:8000")
        self.assertEqual(pool, ["http://a:8000", "http://b:8000"])

    def test_newline_separated(self):
        pool = proxy_pool.parse_proxy_pool("http://a:8000\nhttp://b:8000\n")
        self.assertEqual(pool, ["http://a:8000", "http://b:8000"])

    def test_mixed_separators_and_whitespace(self):
        pool = proxy_pool.parse_proxy_pool(
            " http://a:8000 ,\n  http://b:8000 ,http://c:8000\n"
        )
        self.assertEqual(pool, ["http://a:8000", "http://b:8000", "http://c:8000"])

    def test_bare_hostport_gets_http_scheme(self):
        self.assertEqual(
            proxy_pool.parse_proxy_pool("proxy.example:3128"),
            ["http://proxy.example:3128"],
        )

    def test_credentials_and_other_schemes_preserved(self):
        pool = proxy_pool.parse_proxy_pool("user:pass@p:8000, socks5://p2:1080")
        self.assertEqual(pool, ["http://user:pass@p:8000", "socks5://p2:1080"])

    def test_empty_values(self):
        self.assertEqual(proxy_pool.parse_proxy_pool(""), [])
        self.assertEqual(proxy_pool.parse_proxy_pool(" , \n "), [])


class SelectStickyProxyTests(unittest.TestCase):
    POOL = ["http://a:8000", "http://b:8000", "http://c:8000"]

    def test_deterministic_per_shard(self):
        first = [proxy_pool.select_sticky_proxy(self.POOL, sid) for sid in range(1, 7)]
        second = [proxy_pool.select_sticky_proxy(self.POOL, sid) for sid in range(1, 7)]
        self.assertEqual(first, second)

    def test_shard_one_gets_first_proxy(self):
        self.assertEqual(proxy_pool.select_sticky_proxy(self.POOL, 1), "http://a:8000")

    def test_cycles_past_pool_length(self):
        self.assertEqual(proxy_pool.select_sticky_proxy(self.POOL, 4), "http://a:8000")
        self.assertEqual(proxy_pool.select_sticky_proxy(self.POOL, 5), "http://b:8000")

    def test_zero_or_negative_shard_is_clamped(self):
        self.assertEqual(proxy_pool.select_sticky_proxy(self.POOL, 0), "http://a:8000")

    def test_empty_pool_is_direct(self):
        self.assertIsNone(proxy_pool.select_sticky_proxy([], 1))


class DescribeProxyTests(unittest.TestCase):
    def test_credentials_masked(self):
        self.assertEqual(
            proxy_pool.describe_proxy("http://user:pass@proxy.example:8000"),
            "http://proxy.example:8000",
        )

    def test_plain_untouched(self):
        self.assertEqual(
            proxy_pool.describe_proxy("http://proxy.example:8000"),
            "http://proxy.example:8000",
        )

    def test_bare_hostport_described(self):
        self.assertEqual(
            proxy_pool.describe_proxy("proxy.example:3128"),
            "http://proxy.example:3128",
        )

    def test_none_is_empty(self):
        self.assertEqual(proxy_pool.describe_proxy(None), "")


class ProxyPoolForEnvTests(unittest.TestCase):
    def test_scraper_specific_var_wins_over_shared(self):
        env = {"BMS_PROXY_POOL": "http://a:8000", "PROXY_POOL": "http://b:8000"}
        with patch.dict(os.environ, env, clear=False):
            self.assertEqual(
                proxy_pool.proxy_pool_for(("BMS_PROXY_POOL", "PROXY_POOL")),
                ["http://a:8000"],
            )

    def test_falls_back_to_shared_var(self):
        with patch.dict(os.environ, {"PROXY_POOL": "http://b:8000"}, clear=False):
            for k in ("BMS_PROXY_POOL", "DISTRICT_PROXY_POOL"):
                os.environ.pop(k, None)
            self.assertEqual(
                proxy_pool.proxy_pool_for(("BMS_PROXY_POOL", "PROXY_POOL")),
                ["http://b:8000"],
            )

    def test_all_unset_is_empty(self):
        with patch.dict(os.environ, {}, clear=False):
            for k in ("BMS_PROXY_POOL", "DISTRICT_PROXY_POOL", "PROXY_POOL"):
                os.environ.pop(k, None)
            self.assertEqual(proxy_pool.proxy_pool_for(("BMS_PROXY_POOL", "PROXY_POOL")), [])


if __name__ == "__main__":
    unittest.main()
