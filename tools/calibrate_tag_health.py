"""Calibrate the tag-health co-movement thresholds on real prices.

For every leaf member with enough data, compare two rank correlations of
market-removed daily returns over the last 63 sessions:

- own: with the median of the other members of its own leaf;
- random: with the median of one randomly chosen other leaf.

The random distribution says how much any two baskets move together in this
market. candidate_corr is its 95th percentile: a non-member above it moves
with the leaf more than 95% of random pairings do. misfit_corr is its median:
a member under it moves with its own leaf no more than a typical random leaf.

The two distributions overlap (2026-12-10: random p95 0.48 against an own-leaf
median of 0.45), so candidates are a shortlist for a web check, never a tag.

Usage:
  uv run python tools/calibrate_tag_health.py            # data/price_daily.pkl
  uv run python tools/calibrate_tag_health.py --yfinance # 6 months from Yahoo
  uv run python tools/calibrate_tag_health.py --prices X # a pickle of that shape
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config.settings import PRICE_DATA_FILE  # noqa: E402
from src.stock_utils import load_object_from_pickle  # noqa: E402
from src.themes.tag_health import (  # noqa: E402
    CALENDAR_TICKER, CORR_METHOD, MIN_CORR_MEMBERS, NON_LEAVES, daily_returns, leave_one_out_corr,
    market_removed,
)
from src.themes.theme_registry import load_ticker_themes  # noqa: E402

CORR_WINDOW = 63
MIN_RETURNS = 40
PCTS = (5, 25, 50, 75, 95)


def _yfinance_prices(tickers):
    import yfinance as yf
    out = {}
    tickers = sorted(set(tickers) | {CALENDAR_TICKER})
    for i in range(0, len(tickers), 200):
        batch = tickers[i:i + 200]
        data = yf.download(batch, period="6mo", auto_adjust=True, progress=False, threads=True)
        for t in batch:
            close = data["Close"][t].dropna()
            if close.empty:
                continue
            out[t] = pd.DataFrame({"close": close, "volume": data["Volume"][t].reindex(close.index)})
    return out


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--yfinance", action="store_true")
    parser.add_argument("--prices", type=Path, default=PRICE_DATA_FILE)
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args(argv)

    themes = load_ticker_themes()
    prices = _yfinance_prices(themes) if args.yfinance else load_object_from_pickle(args.prices)
    returns = market_removed(daily_returns(prices, CORR_WINDOW))

    leaves = {}
    for ticker, paths in themes.items():
        for path in paths:
            if path not in NON_LEAVES:
                leaves.setdefault(path, []).append(ticker)
    usable = {}
    for leaf, members in leaves.items():
        with_data = [m for m in members if m in returns and returns[m].count() >= MIN_RETURNS]
        if len(with_data) >= MIN_CORR_MEMBERS:
            usable[leaf] = with_data
    medians = {leaf: returns[m].median(axis=1) for leaf, m in usable.items()}

    rng = np.random.default_rng(args.seed)
    names = sorted(usable)
    own, rand = [], []
    for leaf in names:
        own.extend(leave_one_out_corr(returns, usable[leaf], MIN_RETURNS).values())
        for m in usable[leaf]:
            others = [x for x in names if x != leaf and m not in usable[x]]
            rand.append(returns[m].corr(medians[others[rng.integers(len(others))]], method=CORR_METHOD))

    own_p = np.nanpercentile(own, PCTS)
    rand_p = np.nanpercentile(rand, PCTS)
    print(f"Session {returns.index[-1].date()}, {len(usable)} leaves with {MIN_CORR_MEMBERS}+ members "
          f"with data, {len(own)} member correlations")
    print("percentile:     " + "  ".join(f"p{p:<5}" for p in PCTS))
    print("own leaf:       " + "  ".join(f"{v:6.3f}" for v in own_p))
    print("random leaf:    " + "  ".join(f"{v:6.3f}" for v in rand_p))
    candidate, misfit = round(float(rand_p[-1]), 2), round(float(rand_p[2]), 2)
    print(f"candidate_corr = {candidate} (p95 random), misfit_corr = {misfit} (p50 random)")
    if rand_p[-1] > own_p[2]:
        print("Note: p95 random is above the median own-leaf value, so the candidate "
              "list will hold noise; treat it as a shortlist only.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
