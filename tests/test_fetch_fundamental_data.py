"""Regression tests for Finviz fundamentals parsing.

Guards against the June 2026 breakage where Finviz split the quote snapshot
into several <table class="snapshot-table2"> blocks. The fetcher used
soup.find() (first table only), so every field except those in the first
block (Index..IPO) parsed to None and Float(M)/EPS%/Sales% went blank
dashboard-wide.
"""

import contextlib
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from playwright.sync_api import Error as PlaywrightError

import src.data_collection.fetch_fundamental_data as ffd
from src.data_collection import finviz_browser


# Mimics today's Finviz layout: the snapshot is rendered as MULTIPLE
# snapshot-table2 blocks. Only Market Cap lives in the first block; the
# fundamentals we care about live in later blocks.
MULTI_TABLE_HTML = """
<html><body>
  <table class="js-snapshot-table snapshot-table2 screener_snapshot-table-body">
    <tr><td>Index</td><td>DJIA, NDX, S&amp;P 500</td><td>Market Cap</td><td>463.91B</td></tr>
    <tr><td>Income</td><td>12.23B</td><td>Sales</td><td>60.75B</td></tr>
  </table>
  <table class="snapshot-table2">
    <tr><td>P/E</td><td>38.37</td><td>Shs Float</td><td>3.93B</td></tr>
    <tr><td>Short Float</td><td>1.57%</td><td>Inst Own</td><td>81.20%</td></tr>
  </table>
  <table class="snapshot-table2">
    <tr><td>EPS this Y</td><td>99.99%</td><td>EPS Q/Q</td><td>12.22%</td></tr>
    <tr><td>Sales Q/Q</td><td>11.96%</td></tr>
    <tr><td>Inst Trans</td><td>-0.31%</td><td>Perf Week</td><td>2.10%</td></tr>
  </table>
</body></html>
"""


def _fetch(html):
    with patch.object(ffd.finviz_browser, "fetch_html", return_value=html):
        return ffd.get_fundamental_data("TEST", page=object())


class FinvizMultiTableParseTests(unittest.TestCase):
    def test_extracts_fields_from_non_first_snapshot_tables(self) -> None:
        result = _fetch(MULTI_TABLE_HTML)

        self.assertIsNotNone(result)
        # Market Cap is in the first table; the regression is about everything else.
        self.assertEqual(result["market_cap"], 463.91e9)
        # These live in the 2nd/3rd snapshot-table2 blocks — find() missed them.
        self.assertEqual(result["shares_float"], 3.93e9)
        self.assertEqual(result["pe_ratio"], 38.37)
        self.assertEqual(result["eps_growth_qq"], 12.22)
        self.assertEqual(result["sales_growth_qq"], 11.96)
        self.assertEqual(result["short_interest"], 1.57)
        self.assertEqual(result["inst_ownership"], 81.20)
        self.assertEqual(result["inst_transactions"], -0.31)

    def test_returns_none_when_no_snapshot_table(self) -> None:
        self.assertIsNone(_fetch("<html><body>nope</body></html>"))


class FetchErrorTests(unittest.TestCase):
    def test_an_http_error_is_retried_then_skipped(self) -> None:
        error = finviz_browser.FinvizFetchError("HTTP 404")
        with patch.object(ffd.finviz_browser, "fetch_html", side_effect=error) as fetch, \
                patch.object(ffd.time, "sleep"):
            self.assertIsNone(ffd.get_fundamental_data("TEST", page=object()))
        self.assertEqual(fetch.call_count, ffd.MAX_RETRIES)

    def test_a_browser_error_on_a_live_page_is_retried(self) -> None:
        page = Mock()
        page.is_closed.return_value = False
        page.context.browser.is_connected.return_value = True
        error = PlaywrightError("net::ERR_TIMED_OUT")
        with patch.object(ffd.finviz_browser, "fetch_html", side_effect=error) as fetch, \
                patch.object(ffd.time, "sleep"):
            self.assertIsNone(ffd.get_fundamental_data("TEST", page=page))
        self.assertEqual(fetch.call_count, ffd.MAX_RETRIES)

    def test_a_dead_browser_stops_the_step_after_one_call(self) -> None:
        # With one page for ~800 tickers, retrying each against a crashed
        # browser costs about 100 minutes and saves nothing.
        page = Mock()
        page.is_closed.return_value = True
        error = PlaywrightError("Target page, context or browser has been closed")
        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(ffd, "DB_PATH", Path(tmp) / "fundamentals.db"), \
                patch.object(ffd.finviz_browser, "open_page",
                             return_value=contextlib.nullcontext(page)), \
                patch.object(ffd.finviz_browser, "fetch_html", side_effect=error) as fetch, \
                patch.object(ffd.time, "sleep"):
            with self.assertRaises(finviz_browser.FinvizBrowserClosedError):
                ffd.batch_fetch_fundamentals(["AAA", "BBB", "CCC"])
        self.assertEqual(fetch.call_count, 1)

    def test_a_disconnected_browser_counts_as_gone(self) -> None:
        page = Mock()
        page.is_closed.return_value = False
        page.context.browser.is_connected.return_value = False
        self.assertTrue(finviz_browser.browser_gone(page))

    def test_a_challenge_that_never_clears_stops_the_step(self) -> None:
        # It blocks every ticker, so retrying each one would spend the run.
        error = finviz_browser.FinvizChallengeError("still challenged")
        with patch.object(ffd.finviz_browser, "fetch_html", side_effect=error) as fetch:
            with self.assertRaises(finviz_browser.FinvizChallengeError):
                ffd.get_fundamental_data("TEST", page=object())
        self.assertEqual(fetch.call_count, 1)


class OldCacheTests(unittest.TestCase):
    def test_a_cache_holding_eps_this_y_is_dropped(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "fundamentals.db"
            conn = sqlite3.connect(db)
            conn.execute("CREATE TABLE fundamentals (ticker TEXT PRIMARY KEY, "
                         "eps_growth_yoy REAL, last_updated TIMESTAMP)")
            conn.execute("INSERT INTO fundamentals VALUES ('AAA', 94.77, ?)",
                         (datetime.now(timezone.utc),))
            conn.commit()
            conn.close()
            with patch.object(ffd, "DB_PATH", db):
                self.assertEqual(ffd.get_cached_fundamentals(["AAA"]), {})


class ExpiredRowTests(unittest.TestCase):
    def test_a_fetch_run_deletes_rows_past_the_ttl(self) -> None:
        # The exporters read rows with no age check, so a row for a ticker
        # that left the screens must not outlive the TTL.
        old = datetime(2026, 8, 1, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "fundamentals.db"
            with patch.object(ffd, "DB_PATH", db), \
                    patch.object(ffd.finviz_browser, "open_page",
                                 return_value=contextlib.nullcontext(object())), \
                    patch.object(ffd, "get_fundamental_data", return_value={"short_interest": 3.0}), \
                    patch.object(ffd.time, "sleep"):
                ffd.init_database()
                ffd.save_to_database("GONE", {"short_interest": 25.0})
                conn = sqlite3.connect(db)
                conn.execute("UPDATE fundamentals SET last_updated = ?", (old,))
                conn.commit()
                conn.close()

                ffd.batch_fetch_fundamentals(["NEW"])

                conn = sqlite3.connect(db)
                tickers = [row[0] for row in conn.execute("SELECT ticker FROM fundamentals")]
                conn.close()
        self.assertEqual(tickers, ["NEW"])


if __name__ == "__main__":
    unittest.main()
