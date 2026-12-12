"""Shares outstanding for every listed stock, so the Themes tab can size each
theme by market cap on any session (shares x that session's close).

Nasdaq's stock screener returns the market cap and last sale of about 7,300
US stocks in one request. On 2026-12-12 it covered 2,080 of the 2,092 stocks
the theme map listed. Yahoo fills the rest (funds such as IBIT, and a few
names such as ET), one request each.

The counts are cached in a committed file. A failed fetch keeps the cached
counts, and a ticker Nasdaq stops listing keeps its last count, so a
back-dated session can still size a theme that held it.
"""
from __future__ import annotations

import json
import math
import urllib.request
from datetime import date
from pathlib import Path
from typing import Callable, Dict, Iterable

NASDAQ_SCREENER_URL = "https://api.nasdaq.com/api/screener/stocks?tableonly=true&download=true"


def _number(text) -> float:
    try:
        x = float(str(text).replace("$", "").replace(",", ""))
    except ValueError:
        return math.nan
    return x if math.isfinite(x) and x > 0 else math.nan


def parse_nasdaq_screener(payload: dict) -> Dict[str, float]:
    out = {}
    for row in payload["data"]["rows"]:
        shares = _number(row.get("marketCap")) / _number(row.get("lastsale"))
        if math.isfinite(shares):
            out[row["symbol"].replace("/", "-")] = shares
    return out


def fetch_nasdaq_shares(user_agent: str) -> Dict[str, float]:
    req = urllib.request.Request(NASDAQ_SCREENER_URL,
                                 headers={"User-Agent": user_agent, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return parse_nasdaq_screener(json.load(resp))


def fetch_yahoo_shares(tickers: Iterable[str]) -> Dict[str, float]:
    import yfinance as yf

    out = {}
    for t in tickers:
        try:
            shares = yf.Ticker(t).fast_info["shares"]
        except Exception as e:   # a delisted or unknown ticker
            print(f"   shares outstanding: no Yahoo count for {t} ({e})")
            continue
        if shares and math.isfinite(float(shares)):
            out[t] = float(shares)
    return out


def refresh_shares_outstanding(path: Path, wanted: Iterable[str],
                               fetch_nasdaq: Callable[[], Dict[str, float]],
                               fetch_fallback: Callable[[Iterable[str]], Dict[str, float]]
                               ) -> Dict[str, float]:
    """Fetch fresh counts into the cache at `path` and return the merged counts.

    Only the `wanted` tickers that Nasdaq did not return go to the fallback.
    When Nasdaq fails the fallback is skipped too: it would be asked for every
    wanted ticker, one request each.
    """
    path = Path(path)
    cached = json.loads(path.read_text(encoding="utf-8"))["shares"] if path.exists() else {}
    try:
        fresh = fetch_nasdaq()
    except Exception as e:
        print(f"   shares outstanding: Nasdaq fetch failed ({e}); using {len(cached)} cached counts")
        return cached
    missing = [t for t in wanted if t not in fresh]
    if missing:
        fresh.update(fetch_fallback(missing))
    merged = {**cached, **fresh}
    path.write_text(json.dumps({"date": date.today().isoformat(), "shares": dict(sorted(merged.items()))},
                               separators=(",", ":")), encoding="utf-8")
    return merged
