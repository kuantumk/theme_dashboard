"""
Fetch fundamental data from Finviz and cache in SQLite.

Includes: float, market cap, P/E, EPS/sales growth, short interest, institutional transactions.
Uses SQLite for caching with 7-day refresh policy.
"""

import re
import time
import sqlite3
from datetime import datetime, timedelta, timezone
from typing import Dict, Optional, List
from bs4 import BeautifulSoup
from playwright.sync_api import Error as PlaywrightError
from tqdm import tqdm

from config.settings import CONFIG, FUNDAMENTALS_DB, PRICE_DATA_TA_FILE
import src.stock_utils as su
from src.data_collection import finviz_browser
from src.data_collection.finviz_browser import FinvizChallengeError, FinvizFetchError

DB_PATH = FUNDAMENTALS_DB
DB_PATH.parent.mkdir(exist_ok=True)

RATE_LIMIT = CONFIG["fundamental_data"]["rate_limit_seconds"]
MAX_RETRIES = CONFIG["fundamental_data"]["max_retries"]
CACHE_DAYS = CONFIG["fundamental_data"]["cache_days"]


def init_database():
    """Initialize SQLite database with fundamentals schema."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    # A cache from before the switch to Q/Q growth holds "EPS this Y" values.
    # Within its 7-day TTL it would publish them as EPS Q/Q, so drop it.
    columns = {row[1] for row in cursor.execute('PRAGMA table_info(fundamentals)')}
    if columns and 'eps_growth_qq' not in columns:
        cursor.execute('DROP TABLE fundamentals')

    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fundamentals (
            ticker TEXT PRIMARY KEY,
            market_cap REAL,
            shares_float REAL,
            pe_ratio REAL,
            eps_growth_qq REAL,
            sales_growth_qq REAL,
            short_interest REAL,
            inst_ownership REAL,
            inst_transactions REAL,
            last_updated TIMESTAMP
        )
    ''')

    conn.commit()
    conn.close()


def parse_finviz_value(value_str: str) -> Optional[float]:
    """Parse finviz value strings (e.g., '12.34B', '5.67%', '-') to float."""
    if not value_str or value_str == '-':
        return None

    value_str = value_str.strip()
    if value_str.endswith('%'):
        try:
            return float(value_str[:-1])
        except ValueError:
            return None

    multipliers = {'B': 1e9, 'M': 1e6, 'K': 1e3}
    for suffix, multiplier in multipliers.items():
        if value_str.endswith(suffix):
            try:
                return float(value_str[:-1]) * multiplier
            except ValueError:
                continue

    try:
        return float(value_str)
    except ValueError:
        return None


def parse_snapshot_tables(soup: BeautifulSoup) -> Dict[str, str]:
    """Read every label -> value pair from a Finviz quote page's snapshot.

    Finviz renders the quote snapshot as SEVERAL
    <table class="snapshot-table2"> blocks (one per column group), not a
    single table. soup.find() would grab only the first block (Index..IPO)
    and miss Shs Float / P/E / EPS Q/Q / Sales Q/Q / Short Float /
    Inst Own / Inst Trans. Merge the pairs from every block.

    This is the one parser for the quote page. finvizfinance's
    ``ticker_fundament()`` stopped working in the late-June 2026 redesign (it
    reads the removed ``div.quote-links`` first), and that silently emptied
    the since-retired EP tab. Returns an empty dict when no block exists.
    """
    data_dict = {}
    for table in soup.find_all('table', class_='snapshot-table2'):
        for row in table.find_all('tr'):
            cells = row.find_all('td')
            for i in range(0, len(cells), 2):
                if i + 1 < len(cells):
                    key = cells[i].get_text(strip=True)
                    value = cells[i + 1].get_text(strip=True)
                    data_dict[key] = value
    return data_dict


def get_fundamental_data(ticker: str, page) -> Optional[Dict]:
    """Fetch fundamental data for a single ticker from finviz.

    ``page`` is the step's one CloakBrowser page. A Cloudflare challenge that
    does not clear, or a page whose browser is gone, raises and ends the
    step: it blocks every ticker, so retrying each one would only spend the
    rest of the run on it (about 100 minutes for 800 tickers).
    """
    url = f"https://finviz.com/quote.ashx?t={ticker}"

    for attempt in range(MAX_RETRIES):
        try:
            html = finviz_browser.fetch_html(page, url)
        except FinvizChallengeError:
            raise
        except (FinvizFetchError, PlaywrightError) as e:
            if isinstance(e, PlaywrightError) and finviz_browser.browser_gone(page):
                raise finviz_browser.FinvizBrowserClosedError(
                    f"CloakBrowser page is gone while fetching {ticker}"
                ) from e
            if attempt < MAX_RETRIES - 1:
                wait_time = (2 ** attempt) * RATE_LIMIT
                print(f"Error fetching {ticker}, retrying in {wait_time}s: {e}")
                time.sleep(wait_time)
                continue
            print(f"Failed to fetch {ticker} after {MAX_RETRIES} attempts")
            return None

        data_dict = parse_snapshot_tables(BeautifulSoup(html, 'html.parser'))
        if not data_dict:
            return None

        return {
            'market_cap': parse_finviz_value(data_dict.get('Market Cap')),
            'shares_float': parse_finviz_value(data_dict.get('Shs Float')),
            'pe_ratio': parse_finviz_value(data_dict.get('P/E')),
            'eps_growth_qq': parse_finviz_value(data_dict.get('EPS Q/Q')),
            'sales_growth_qq': parse_finviz_value(data_dict.get('Sales Q/Q', data_dict.get('Sales Y/Y TTM'))),
            'short_interest': parse_finviz_value(data_dict.get('Short Float')),
            'inst_ownership': parse_finviz_value(data_dict.get('Inst Own')),
            'inst_transactions': parse_finviz_value(data_dict.get('Inst Trans')),
        }

    return None


def save_to_database(ticker: str, fundamentals: Dict):
    """Save fundamentals data to SQLite database."""
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    cursor.execute('''
        INSERT OR REPLACE INTO fundamentals VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ''', (
        ticker,
        fundamentals.get('market_cap'),
        fundamentals.get('shares_float'),
        fundamentals.get('pe_ratio'),
        fundamentals.get('eps_growth_qq'),
        fundamentals.get('sales_growth_qq'),
        fundamentals.get('short_interest'),
        fundamentals.get('inst_ownership'),
        fundamentals.get('inst_transactions'),
        datetime.now(timezone.utc)
    ))

    conn.commit()
    conn.close()


def get_cached_fundamentals(tickers: List[str], max_age_days: int = None) -> Dict[str, Dict]:
    """Retrieve cached fundamentals for tickers (within max_age_days)."""
    init_database()

    if max_age_days is None:
        max_age_days = CACHE_DAYS

    cutoff_date = datetime.now(timezone.utc) - timedelta(days=max_age_days)

    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()

    placeholders = ','.join(['?'] * len(tickers))
    cursor.execute(f'''
        SELECT * FROM fundamentals
        WHERE ticker IN ({placeholders})
        AND last_updated >= ?
    ''', (*tickers, cutoff_date))

    results = {}
    for row in cursor.fetchall():
        ticker = row[0]
        results[ticker] = {
            'market_cap': row[1],
            'shares_float': row[2],
            'pe_ratio': row[3],
            'eps_growth_qq': row[4],
            'sales_growth_qq': row[5],
            'short_interest': row[6],
            'inst_ownership': row[7],
            'inst_transactions': row[8],
            'last_updated': row[9]
        }

    conn.close()
    return results


def batch_fetch_fundamentals(tickers: List[str], refresh_stale: bool = True):
    """Batch fetch fundamentals for multiple tickers with caching."""
    init_database()

    # CI keeps this file between runs, and the exporters read every row with
    # no age check. Without this delete, a ticker that left the screens would
    # keep its last figures for good. A failed refetch then reads as missing,
    # not as stale.
    cutoff = datetime.now(timezone.utc) - timedelta(days=CACHE_DAYS)
    conn = sqlite3.connect(DB_PATH)
    conn.execute('DELETE FROM fundamentals WHERE last_updated < ?', (cutoff,))
    conn.commit()
    conn.close()

    cached = get_cached_fundamentals(tickers) if refresh_stale else {}

    to_fetch = [t for t in tickers if t not in cached]

    if not to_fetch:
        print("All tickers have fresh cached data")
        return

    print(f"Fetching fundamentals for {len(to_fetch)} tickers (cached: {len(cached)})")

    with finviz_browser.open_page() as page:
        for ticker in tqdm(to_fetch, desc="Fetching fundamentals"):
            fundamentals = get_fundamental_data(ticker, page)

            if fundamentals:
                save_to_database(ticker, fundamentals)

            time.sleep(RATE_LIMIT)

    print(f"Completed fetching {len(to_fetch)} tickers")


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='Fetch fundamental data.')
    parser.add_argument('--all', action='store_true', help='Fetch for all tickers in daily_price.pkl')
    parser.add_argument('--limit', type=int, default=None, help='Limit number of tickers to fetch')
    args = parser.parse_args()

    if args.all:
        print(f"Loading tickers from {PRICE_DATA_TA_FILE}...")
        try:
            daily_price = su.load_object_from_pickle(PRICE_DATA_TA_FILE)
            tickers = [t for t in daily_price.keys() if t not in ['SPY', 'MDY', 'QQQ', 'IWM', '^GSPC']]
            print(f"Found {len(tickers)} tickers")

            if args.limit:
                tickers = tickers[:args.limit]
                print(f"Limiting to first {len(tickers)} tickers")

            batch_fetch_fundamentals(tickers)

        except FileNotFoundError:
            print(f"Error: {PRICE_DATA_TA_FILE} not found. Run create_technical_indicators.py first.")
    else:
        print("No --all flag provided. Running test with sample tickers.")
        test_tickers = ['AAPL', 'NVDA', 'TSLA']
        batch_fetch_fundamentals(test_tickers)

        cached = get_cached_fundamentals(test_tickers)
        for ticker, data in cached.items():
            print(f"\n{ticker}:")
            for key, value in data.items():
                print(f"  {key}: {value}")
