"""Tests for src/data_collection/fetch_shares_outstanding.py."""
import json
import tempfile
import unittest
from pathlib import Path

from src.data_collection.fetch_shares_outstanding import (
    parse_nasdaq_screener, refresh_shares_outstanding)


def _payload(*rows):
    return {"data": {"rows": [dict(zip(("symbol", "lastsale", "marketCap"), r)) for r in rows]}}


class ParseTests(unittest.TestCase):
    def test_shares_are_market_cap_over_last_sale(self):
        self.assertEqual(parse_nasdaq_screener(_payload(("LAES", "$3.00", "750000000.00"))),
                         {"LAES": 250_000_000.0})

    def test_a_class_share_takes_the_yahoo_spelling(self):
        self.assertIn("BRK-B", parse_nasdaq_screener(_payload(("BRK/B", "$500.00", "1000000.00"))))

    def test_rows_without_a_usable_cap_or_price_are_skipped(self):
        out = parse_nasdaq_screener(_payload(
            ("BF/B", "$28.97", ""), ("ZERO", "$5.00", "0.00"), ("NOPX", "NA", "100.00"),
            ("OK", "$2.00", "10.00")))
        self.assertEqual(out, {"OK": 5.0})


class RefreshTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = Path(self.dir.name) / "shares.json"
        self.path.write_text(json.dumps({"date": "2026-12-01",
                                         "shares": {"OLD": 5.0, "A": 1.0}}))

    def tearDown(self):
        self.dir.cleanup()

    def test_fresh_counts_overwrite_and_unlisted_tickers_keep_their_last_count(self):
        out = refresh_shares_outstanding(
            self.path, wanted=["A"], fetch_nasdaq=lambda: {"A": 2.0}, fetch_fallback=lambda ts: {})
        self.assertEqual(out, {"A": 2.0, "OLD": 5.0})
        self.assertEqual(json.loads(self.path.read_text())["shares"], out)

    def test_the_fallback_asks_only_for_wanted_tickers_nasdaq_did_not_return(self):
        asked = []

        def fallback(tickers):
            asked.extend(tickers)
            return {"ET": 3.4e9}

        out = refresh_shares_outstanding(self.path, wanted=["A", "ET"],
                                         fetch_nasdaq=lambda: {"A": 2.0}, fetch_fallback=fallback)
        self.assertEqual(asked, ["ET"])
        self.assertEqual(out["ET"], 3.4e9)

    def test_a_failed_fetch_keeps_the_cached_counts(self):
        def boom():
            raise OSError("refused")

        out = refresh_shares_outstanding(self.path, wanted=["A"], fetch_nasdaq=boom,
                                         fetch_fallback=lambda ts: {})
        self.assertEqual(out, {"OLD": 5.0, "A": 1.0})


if __name__ == "__main__":
    unittest.main()
