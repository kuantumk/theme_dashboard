"""Guards for the CloakBrowser helper that steps 7 and 7b read Finviz with.

From 2026-11-24 Finviz answered GitHub runners with a Cloudflare challenge
page. That page carries no screener data, so a fetch that hands it to a
parser must raise, never report an empty market. The fakes below stand in
for a Playwright page: no browser starts and no request leaves the machine.
"""

import unittest
from unittest import mock

from src.data_collection import finviz_browser as fb


class _Response:
    def __init__(self, status=200, body="<html>ok</html>", headers=None):
        self.status = status
        self.headers = headers or {}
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


if __name__ == "__main__":
    unittest.main()
