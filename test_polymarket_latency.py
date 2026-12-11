import subprocess
import unittest
from unittest.mock import patch

import httpx

from polymarket_latency import Market, curl_sample, http_probe, summary


class PolymarketLatencyTest(unittest.TestCase):
    def test_gamma_discovery_links_each_outcome_to_its_token(self):
        slug = "btc-updown-5m-1800"
        data = {
            "slug": slug,
            "conditionId": "0xf00",
            "outcomes": '["Down", "Up"]',
            "clobTokenIds": '["10", "20"]',
        }
        self.assertEqual(Market.from_gamma(data, slug).assets, {"down": "10", "up": "20"})
        self.assertEqual(Market.from_gamma({**data, "positionIds": [100, 200]}, slug).assets,
                         {"down": "100", "up": "200"})
        with self.assertRaises(ValueError):
            Market.from_gamma(data, "btc-updown-5m-2100")

    def test_curl_failure_has_no_latency_sample(self):
        failure = subprocess.CompletedProcess([], 6, stdout="000 0 0.013", stderr="DNS failed")
        with patch("polymarket_latency.subprocess.run", return_value=failure):
            self.assertEqual(curl_sample("curl", "https://clob.polymarket.com"), {"error": "DNS lookup failed"})

    def test_cold_ttfb_is_in_milliseconds(self):
        result = subprocess.CompletedProcess([], 0, stdout="200 0.105 0.146", stderr="")
        with patch("polymarket_latency.subprocess.run", return_value=result):
            observed = curl_sample("curl", "https://clob.polymarket.com")
        self.assertAlmostEqual(observed["first_byte_ms"], 105)
        self.assertAlmostEqual(observed["total_ms"], 146)

    def test_first_httpx_request_is_separate_from_warm_samples(self):
        handler = lambda request: httpx.Response(200, json={"public": True})
        client = httpx.Client(transport=httpx.MockTransport(handler))
        with patch("polymarket_latency.httpx.Client", return_value=client):
            stats, payload = http_probe("https://clob.polymarket.com", 3, None)
        self.assertEqual(stats["cold_ttfb"]["samples"], 0)
        self.assertEqual(stats["warm_headers"]["samples"], 3)
        self.assertIsNotNone(stats["httpx_first"])
        self.assertEqual(payload, {"public": True})
        self.assertEqual(summary([20., 10., 100.])["p95_ms"], 100.)
