"""Guards for the CloakBrowser helper that steps 7 and 7b read Finviz with.

From 2026-11-24 Finviz answered GitHub runners with a Cloudflare challenge
page. That page carries no screener data, so a fetch that hands it to a
parser must raise, never report an empty market. The fakes below stand in
for a Playwright page: no browser starts and no request leaves the machine.
"""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from src.data_collection import finviz_browser as fb


class _Response:
    def __init__(self, status=200, body="<html>ok</html>", headers=None):
        self.status = status
        self.headers = headers or {}
        self.url = "https://finviz.com/screener/stocks"
        self._body = body

    def text(self):
        return self._body


CHALLENGE = _Response(403, "<title>Just a moment...</title>",
                      {"cf-mitigated": "challenge"})


class _Page:
    """A page whose title stays on the challenge for ``challenge_polls`` reads."""

    def __init__(self, responses, challenge_polls):
        self._responses = list(responses)
        self._polls_left = challenge_polls
        self.context = mock.Mock()
        self.context.cookies.return_value = []
        self.url = "https://finviz.com/screener/stocks"
        self.on_challenge = False

    def goto(self, url, wait_until=None):
        response = self._responses.pop(0)
        self.on_challenge = response is CHALLENGE
        return response

    def title(self):
        if not self.on_challenge:
            return "Finviz"
        if self._polls_left <= 0:
            self.on_challenge = False
            return "Finviz"
        self._polls_left -= 1
        return fb.CHALLENGE_TITLE


class FetchHtmlTests(unittest.TestCase):
    def test_a_plain_page_returns_its_body(self):
        page = _Page([_Response(body="<html>rows</html>")], challenge_polls=0)
        self.assertEqual(fb.fetch_html(page, "u"), "<html>rows</html>")

    def test_a_challenge_that_clears_returns_the_real_page(self):
        page = _Page([CHALLENGE, _Response(body="<html>rows</html>")],
                     challenge_polls=3)
        with mock.patch.object(fb.time, "sleep") as sleep:
            html = fb.fetch_html(page, "u")

        self.assertEqual(html, "<html>rows</html>")
        # One-second steps, each after a cookie read: the README says one
        # long sleep or page.wait_for_timeout() makes the challenge fail.
        self.assertTrue(sleep.call_args_list)
        self.assertTrue(all(c.args == (1,) for c in sleep.call_args_list))
        self.assertEqual(page.context.cookies.call_count, sleep.call_count)

    def test_a_challenge_that_never_clears_raises(self):
        page = _Page([CHALLENGE], challenge_polls=10_000)
        with mock.patch.object(fb.time, "sleep") as sleep:
            with self.assertRaises(fb.FinvizChallengeError):
                fb.fetch_html(page, "u", timeout=5)
        self.assertEqual(sleep.call_count, 5)

    def test_a_challenge_header_alone_counts_as_a_challenge(self):
        page = _Page([CHALLENGE, _Response(body="<html>rows</html>")],
                     challenge_polls=0)
        page.title = mock.Mock(return_value="Finviz")
        with mock.patch.object(fb.time, "sleep"):
            self.assertEqual(fb.fetch_html(page, "u"), "<html>rows</html>")

    def test_a_failed_title_read_does_not_end_the_wait(self):
        # A challenge that reloads itself makes the title read raise. That
        # is not a cleared challenge, so the wait must go on.
        reads = [fb.PlaywrightError("navigating"), fb.PlaywrightError("navigating"),
                 fb.CHALLENGE_TITLE, fb.CHALLENGE_TITLE, "Finviz"]
        page = _Page([CHALLENGE, _Response(body="<html>rows</html>")],
                     challenge_polls=0)
        # The challenge header starts the wait, so the first read is a poll.
        # The last "Finviz" is the check after the second goto.
        titles = iter(reads + ["Finviz"])

        def title():
            value = next(titles)
            if isinstance(value, Exception):
                raise value
            return value

        page.title = title
        with mock.patch.object(fb.time, "sleep") as sleep:
            html = fb.fetch_html(page, "u")

        self.assertEqual(html, "<html>rows</html>")
        self.assertEqual(sleep.call_count, len(reads))

    def test_title_reads_that_always_fail_use_the_whole_timeout(self):
        page = _Page([CHALLENGE], challenge_polls=0)
        page.title = mock.Mock(side_effect=fb.PlaywrightError("navigating"))
        with mock.patch.object(fb.time, "sleep") as sleep:
            with self.assertRaises(fb.FinvizChallengeError):
                fb.fetch_html(page, "u", timeout=5)
        self.assertEqual(sleep.call_count, 5)

    def test_an_http_error_raises(self):
        page = _Page([_Response(status=404)], challenge_polls=0)
        with self.assertRaises(fb.FinvizFetchError):
            fb.fetch_html(page, "u")


class EvidenceTests(unittest.TestCase):
    """What a refused page leaves behind when FINVIZ_EVIDENCE_DIR is set."""

    def _page(self, responses, challenge_polls=10_000):
        page = _Page(responses, challenge_polls)
        page.context.cookies.return_value = [
            {"name": "__cf_bm", "value": "secret-1"},
            {"name": "cf_clearance", "value": "secret-2"},
        ]
        page.screenshot = mock.Mock(
            side_effect=lambda path, full_page: Path(path).write_bytes(b"png"))
        page.content = mock.Mock(return_value="<html>challenge</html>")
        return page

    def _fetch(self, page, timeout=3):
        with tempfile.TemporaryDirectory() as tmp,                 mock.patch.dict(os.environ, {fb.EVIDENCE_DIR_ENV: tmp}),                 mock.patch.object(fb.time, "sleep"):
            with self.assertRaises(fb.FinvizFetchError):
                fb.fetch_html(page, "u", timeout=timeout)
            folders = list(Path(tmp).iterdir())
            self.assertEqual(len(folders), 1)
            folder = folders[0]
            report = json.loads((folder / "report.json").read_text(encoding="utf-8"))
            files = sorted(p.name for p in folder.iterdir())
        return report, files

    def test_a_challenge_that_never_clears_saves_the_page(self):
        headers = {"cf-mitigated": "challenge", "cf-ray": "abc-LAX",
                   "set-cookie": "__cf_bm=secret-0"}
        challenge = _Response(403, "<title>Just a moment...</title>", headers)
        page = self._page([challenge])
        page.on_challenge = True
        page.goto = mock.Mock(side_effect=lambda url, wait_until=None: challenge)
        page.title = mock.Mock(return_value=fb.CHALLENGE_TITLE)

        report, files = self._fetch(page)

        self.assertEqual(files, ["page.html", "report.json", "screenshot.png"])
        self.assertEqual(report["titles_per_second"], [fb.CHALLENGE_TITLE] * 3)
        self.assertEqual(report["responses"][0]["status"], 403)
        self.assertEqual(report["responses"][0]["headers"]["cf-ray"], "abc-LAX")
        self.assertEqual(report["cookie_names"], ["__cf_bm", "cf_clearance"])
        # No cookie value reaches the evidence, which CI uploads as an artifact.
        self.assertNotIn("secret", json.dumps(report))

    def test_a_block_page_without_a_challenge_saves_the_page(self):
        page = self._page([_Response(status=403, body="Error 1020")], challenge_polls=0)
        report, files = self._fetch(page)
        self.assertIn("page.html", files)
        self.assertEqual(report["titles_per_second"], [])

    def test_an_unreadable_part_does_not_hide_the_challenge(self):
        page = self._page([_Response(status=429)], challenge_polls=0)
        page.screenshot.side_effect = fb.PlaywrightError("navigating")
        report, files = self._fetch(page)
        self.assertNotIn("screenshot.png", files)
        self.assertIn("unreadable", report["screenshot"])

    def test_no_evidence_without_the_setting(self):
        page = self._page([_Response(status=403)], challenge_polls=0)
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(fb.EVIDENCE_DIR_ENV, None)
            with self.assertRaises(fb.FinvizFetchError):
                fb.fetch_html(page, "u")
        page.screenshot.assert_not_called()

    def test_a_missing_ticker_saves_nothing(self):
        page = self._page([_Response(status=404)], challenge_polls=0)
        with tempfile.TemporaryDirectory() as tmp,                 mock.patch.dict(os.environ, {fb.EVIDENCE_DIR_ENV: tmp}):
            with self.assertRaises(fb.FinvizFetchError):
                fb.fetch_html(page, "u")
            self.assertEqual(list(Path(tmp).iterdir()), [])


if __name__ == "__main__":
    unittest.main()
