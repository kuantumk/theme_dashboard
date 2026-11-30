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
"""

import time
from contextlib import contextmanager

from playwright.sync_api import Error as PlaywrightError

CHALLENGE_TITLE = "Just a moment..."

# A Cloudflare managed challenge usually clears in a few seconds.
CHALLENGE_TIMEOUT_SECONDS = 30


class FinvizFetchError(RuntimeError):
    """Finviz answered with an HTTP error status."""


class FinvizChallengeError(FinvizFetchError):
    """A Cloudflare challenge did not clear in time.

    The caller must not read the challenge page as a page with no data.
    """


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
    for _ in range(timeout):
        page.context.cookies()
        time.sleep(1)
        title = _title(page)
        if title is not None and title != CHALLENGE_TITLE:
            return
    raise FinvizChallengeError(
        f"Cloudflare challenge did not clear in {timeout} s at {page.url}"
    )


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
        _wait_for_challenge(page, timeout)
        response = page.goto(url, wait_until="domcontentloaded")
        if _is_challenge(page, response):
            raise FinvizChallengeError(f"Cloudflare challenge came back at {url}")
    if response is None:
        raise FinvizFetchError(f"No response for {url}")
    if response.status >= 400:
        raise FinvizFetchError(f"HTTP {response.status} for {url}")
    return response.text()
