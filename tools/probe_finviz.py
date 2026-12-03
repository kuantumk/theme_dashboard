"""Read Finviz the way steps 7 and 7b do, and report what came back.

Reads ``--quotes`` quote pages in one CloakBrowser session, as step 7 does,
then the SI screen in a new session, as step 7b does. The quote tickers are
the committed screened union, so they are the names a daily run reads.
Writes no data file. Set ``FINVIZ_EVIDENCE_DIR`` to save the page when
Finviz refuses one (see ``finviz_browser``).

Exit 0 when every read succeeded, 1 otherwise.

    uv run python tools/probe_finviz.py --quotes 40
"""

import argparse
import json
import logging
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.data_collection import finviz_browser  # noqa: E402
from src.data_collection.fetch_fundamental_data import (  # noqa: E402
    RATE_LIMIT,
    get_fundamental_data,
)
from src.data_collection.fetch_short_interest import fetch_short_interest  # noqa: E402

SCREENED_UNION = Path(__file__).resolve().parent.parent / "data" / "screened_union.json"

logger = logging.getLogger("probe_finviz")


def probe_quotes(count: int) -> bool:
    tickers = json.loads(SCREENED_UNION.read_text(encoding="utf-8"))["tickers"][:count]
    read = 0
    started = time.monotonic()
    with finviz_browser.open_page() as page:
        for ticker in tickers:
            t0 = time.monotonic()
            try:
                data = get_fundamental_data(ticker, page)
            except finviz_browser.FinvizFetchError as exc:
                logger.error("Quote %s: %s", ticker, exc)
                break
            read += 1
            logger.info("Quote %s: %s in %.1f s", ticker,
                        "parsed" if data else "no data", time.monotonic() - t0)
            time.sleep(RATE_LIMIT)
    logger.info("Quotes: %d of %d read in %.0f s", read, len(tickers),
                time.monotonic() - started)
    return read == len(tickers)


def probe_screen() -> bool:
    t0 = time.monotonic()
    try:
        payload = fetch_short_interest()
    except finviz_browser.FinvizFetchError as exc:
        logger.error("SI screen: %s", exc)
        return False
    logger.info("SI screen read in %.1f s", time.monotonic() - t0)
    return bool(payload["rows"])


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--quotes", type=int, default=0,
                        help="quote pages to read before the SI screen (step 7 reads 30-100)")
    args = parser.parse_args(argv)

    ok = probe_quotes(args.quotes) if args.quotes else True
    ok = probe_screen() and ok
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
