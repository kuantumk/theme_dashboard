"""Read Finviz pages through CloakBrowser.

From 2026-11-24 Finviz answered Python ``requests`` from GitHub runners with a
Cloudflare managed challenge (HTTP 403, ``cf-mitigated: challenge``, title
"Just a moment..."). A plain HTTP client cannot pass that challenge, so step 7
(quote pages) and step 7b (the SI screen) read Finviz through CloakBrowser, a
patched Chromium that sets its own Chrome identity. No User-Agent is sent.

The free CloakBrowser key allows one browser session at a time. Each step
opens one browser, reuses one page for every request, and closes it before
the next step starts. CloakBrowser reads the key from
``CLOAKBROWSER_LICENSE_KEY``.

When ``FINVIZ_EVIDENCE_DIR`` is set, a challenge that does not clear, or a
403 or 429 answer, saves a screenshot, the page HTML, the response headers
and the page title for each second of the wait into that folder. The log line alone cannot tell a slow
challenge from an interactive one or from a block page.
"""

import json
import logging
import os
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from playwright.sync_api import Error as PlaywrightError

logger = logging.getLogger(__name__)

CHALLENGE_TITLE = "Just a moment..."

EVIDENCE_DIR_ENV = "FINVIZ_EVIDENCE_DIR"

# A Cloudflare managed challenge usually clears in a few seconds.
CHALLENGE_TIMEOUT_SECONDS = 30


class FinvizFetchError(RuntimeError):
    """Finviz answered with an HTTP error status."""


class FinvizChallengeError(FinvizFetchError):
    """A Cloudflare challenge did not clear in time.

    The caller must not read the challenge page as a page with no data.
    ``titles`` holds the page title read after each second of the wait.
    """

    def __init__(self, message: str, titles=None):
        super().__init__(message)
        self.titles = list(titles or [])


@contextmanager
def open_page():
    """Yield one CloakBrowser page and close the browser on exit."""
    from cloakbrowser import launch

    browser = launch(headless=True)
    try:
        yield browser.new_page()
    finally:
        browser.close()


class FinvizBrowserClosedError(RuntimeError):
    """The step's page closed or its browser disconnected.

    Every later request on that page fails, so the step must stop instead of
    retrying each remaining ticker.
    """


def browser_gone(page) -> bool:
    browser = page.context.browser
    return page.is_closed() or (browser is not None and not browser.is_connected())


def _title(page):
    """The page title, or None when the read fails.

    A challenge reloads the page, and a title read during that navigation
    raises. That says nothing about whether the challenge cleared.
    """
    try:
        return page.title()
    except PlaywrightError:
        return None


def _is_challenge(page, response) -> bool:
    if response is not None and response.headers.get("cf-mitigated") == "challenge":
        return True
    return _title(page) == CHALLENGE_TITLE


def _wait_for_challenge(page, timeout: int) -> None:
    # The CloakBrowser README says page.wait_for_timeout() and one long sleep
    # both make the challenge fail. It waits in 1-second steps that read the
    # cookies between sleeps.
    titles = []
    for second in range(1, timeout + 1):
        page.context.cookies()
        time.sleep(1)
        title = _title(page)
        titles.append(title)
        if title is not None and title != CHALLENGE_TITLE:
            logger.info("Cloudflare challenge cleared in %d s at %s", second, page.url)
            return
    raise FinvizChallengeError(
        f"Cloudflare challenge did not clear in {timeout} s at {page.url}", titles
    )


def _response_record(response):
    if response is None:
        return None
    # Set-Cookie carries the session's Cloudflare cookies; the names are
    # recorded separately and the values are not needed.
    headers = {k: v for k, v in response.headers.items() if k.lower() != "set-cookie"}
    return {"url": response.url, "status": response.status, "headers": headers}


def save_evidence(page, url: str, responses, titles) -> None:
    """Save what the browser saw when Finviz refused the page.

    Does nothing unless ``FINVIZ_EVIDENCE_DIR`` is set. Each part is saved on
    its own, because a challenge page can be mid-navigation and refuse one
    read while the others work; a failed save must not hide the challenge.
    """
    root = os.environ.get(EVIDENCE_DIR_ENV)
    if not root:
        return
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder = Path(root) / stamp
    folder.mkdir(parents=True, exist_ok=True)

    report = {
        "requested_url": url,
        "page_url": page.url,
        "saved_at_utc": stamp,
        "titles_per_second": titles,
        "responses": [_response_record(r) for r in responses],
    }
    try:
        report["cookie_names"] = sorted(c["name"] for c in page.context.cookies())
    except PlaywrightError as exc:
        report["cookie_names"] = f"unreadable: {exc}"
    try:
        page.screenshot(path=str(folder / "screenshot.png"), full_page=True)
    except PlaywrightError as exc:
        report["screenshot"] = f"unreadable: {exc}"
    try:
        (folder / "page.html").write_text(page.content(), encoding="utf-8")
    except PlaywrightError as exc:
        report["html"] = f"unreadable: {exc}"
    (folder / "report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    logger.warning("Saved Finviz evidence to %s", folder)


def fetch_html(page, url: str, timeout: int = CHALLENGE_TIMEOUT_SECONDS) -> str:
    """Return the HTML that Finviz serves for ``url``.

    Raises ``FinvizChallengeError`` when a challenge stays up, and
    ``FinvizFetchError`` on an HTTP error status.

    The text comes from the response body, not from ``page.content()``: the
    page scripts can change the DOM after load, and the parsers read the
    server's HTML. After a challenge clears, the URL is loaded again so that
    the body is the real page.
    """
    response = page.goto(url, wait_until="domcontentloaded")
    if _is_challenge(page, response):
        responses = [response]
        try:
            _wait_for_challenge(page, timeout)
            response = page.goto(url, wait_until="domcontentloaded")
            responses.append(response)
            if _is_challenge(page, response):
                raise FinvizChallengeError(f"Cloudflare challenge came back at {url}")
        except FinvizChallengeError as exc:
            save_evidence(page, url, responses, exc.titles)
            raise
    if response is None:
        raise FinvizFetchError(f"No response for {url}")
    if response.status >= 400:
        # 403 with no challenge is a block page (Cloudflare 1020) and 429 a
        # rate limit; both need the page to diagnose. A 404 is an unlisted
        # ticker and is routine in step 7.
        if response.status in (403, 429):
            save_evidence(page, url, [response], [])
        raise FinvizFetchError(f"HTTP {response.status} for {url}")
    return response.text()
