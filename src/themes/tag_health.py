"""Per-leaf health figures for the weekday tag audit.

The audit routine runs in the cloud from the repo, and ``data/price_daily.pkl``
is not committed, so the routine has no price data. This module turns the
day's prices into the committed ``data/tag_health.json``: liquidity and
staleness per tagged ticker, and per leaf the co-movement of its members, the
non-members that move with it, and the size of its latest move. Co-movement is
a rank correlation of market-removed returns; the move and its volatility use
raw returns.
"""
from __future__ import annotations

import json
import math
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Dict, List, Mapping, Optional

import numpy as np
import pandas as pd

from src.data_collection.download_price_daily import INDEX_TICKERS

CALENDAR_TICKER = "SPY"
NON_LEAVES = {"Singleton", "Uncategorized"}
DOLLAR_VOL_SESSIONS = 20
MIN_CORR_MEMBERS = 3
CORR_METHOD = "spearman"


@dataclass(frozen=True)
class TagHealthParams:
    corr_window: int
    min_returns: int
    liquid_dollar_vol: float
    coverage_dollar_vol: float
    misfit_corr: float
    candidate_corr: float
    candidates_per_leaf: int
    untagged_limit: int
    move_window: int
    vol_window: int

    @classmethod
    def from_config(cls, cfg: Mapping) -> "TagHealthParams":
        return cls(**{f.name: cfg[f.name] for f in fields(cls)})


def _r(x: Optional[float], places: int = 4) -> Optional[float]:
    if x is None or not math.isfinite(x):
        return None
    return round(float(x), places)


def daily_returns(price_data: Mapping[str, pd.DataFrame], sessions: int) -> pd.DataFrame:
    calendar = price_data[CALENDAR_TICKER].index[-(sessions + 1):]
    closes = pd.DataFrame({
        t: df["close"].reindex(calendar)
        for t, df in price_data.items()
        if t not in INDEX_TICKERS and "close" in df
    }, index=calendar)
    return closes.pct_change(fill_method=None).iloc[1:]


def market_removed(returns: pd.DataFrame) -> pd.DataFrame:
    # On a day the whole market falls, nearly every stock falls with it, and a
    # raw correlation counts that as moving with any basket. Subtracting the
    # day's median stock leaves the part of the move that belongs to the stock
    # or its theme (measured 2026-12-10, Pearson: a random leaf pairing fell
    # from a median of 0.24 to about 0).
    return returns.sub(returns.median(axis=1), axis=0)


def _with_data(returns: pd.DataFrame, members: List[str], min_returns: int) -> List[str]:
    return [m for m in members if m in returns and returns[m].count() >= min_returns]


def leave_one_out_corr(returns: pd.DataFrame, members: List[str], min_returns: int) -> Dict[str, float]:
    # Each member is compared with the median of the OTHER members: a median
    # that includes the member itself inflates the figure, most of all in a
    # small leaf. Rank correlation, because in a 3-member leaf the "median" of
    # the other two is their mean, and one bad price bar would otherwise turn
    # every member into a misfit.
    cols = _with_data(returns, members, min_returns)
    if len(cols) < MIN_CORR_MEMBERS:
        return {}
    sub = returns[cols]
    return {m: float(sub[m].corr(sub.drop(columns=m).median(axis=1), method=CORR_METHOD))
            for m in cols}


def _ticker_stats(price_data: Mapping[str, pd.DataFrame]) -> Dict[str, dict]:
    calendar = price_data[CALENDAR_TICKER].index
    stats = {}
    for t, df in price_data.items():
        if "close" not in df:
            continue
        last = df["close"].last_valid_index()
        if last is None:
            continue
        dv = (df["close"] * df["volume"]).dropna().iloc[-DOLLAR_VOL_SESSIONS:].mean()
        stats[t] = {
            "stale_sessions": int((calendar > last).sum()),
            "close": _r(df["close"].loc[last]),
            "dollar_vol": _r(dv, 0),
        }
    return stats


def build_tag_health(price_data: Mapping[str, pd.DataFrame],
                     themes: Mapping[str, List[str]],
                     params: TagHealthParams) -> dict:
    p = params
    sessions = max(p.corr_window, p.vol_window + p.move_window)
    returns = daily_returns(price_data, sessions)
    corr_returns = market_removed(returns).iloc[-p.corr_window:]
    stats = _ticker_stats(price_data)

    members_by_leaf: Dict[str, List[str]] = {}
    for ticker, paths in themes.items():
        for path in paths:
            if path not in NON_LEAVES:
                members_by_leaf.setdefault(path, []).append(ticker)

    def dollar_vol(t: str) -> float:
        return (stats.get(t) or {}).get("dollar_vol") or 0.0

    pool = [
        t for t in corr_returns.columns
        if stats[t]["stale_sessions"] == 0
        and dollar_vol(t) >= p.coverage_dollar_vol
        and corr_returns[t].count() >= p.min_returns
    ]
    pool_returns = corr_returns[pool]

    leaves = {}
    for leaf, members in sorted(members_by_leaf.items()):
        members = sorted(members)
        with_data = _with_data(corr_returns, members, p.min_returns)
        corr = leave_one_out_corr(corr_returns, members, p.min_returns)
        entry = {
            "n": len(members),
            "n_with_data": len(with_data),
            "n_liquid": sum(dollar_vol(m) >= p.liquid_dollar_vol for m in members),
            "median_corr": _r(float(np.median(list(corr.values())))) if corr else None,
            "corr": {m: _r(c) for m, c in corr.items()},
            "r5_median": None, "vol21_prior": None, "move_z": None,
            "candidates": [],
        }
        if with_data:
            leaf_median = returns[with_data].median(axis=1)
            moves = (1 + returns[with_data].iloc[-p.move_window:]).prod(skipna=False) - 1
            r5 = float(np.nanmedian(moves)) if moves.notna().any() else None
            # The volatility window ends where the move window starts, so a big
            # move cannot raise the volatility it is divided by.
            prior = leaf_median.iloc[-(p.vol_window + p.move_window):-p.move_window]
            vol = float(prior.std() * math.sqrt(252))
            entry["r5_median"] = _r(r5)
            entry["vol21_prior"] = _r(vol)
            if r5 is not None and vol > 0:
                entry["move_z"] = _r(r5 / (vol * math.sqrt(p.move_window / 252)))
        if corr:
            outsiders = pool_returns.drop(columns=[m for m in members if m in pool_returns])
            full = corr_returns[with_data].median(axis=1)
            cands = outsiders.corrwith(full, method=CORR_METHOD).dropna()
            cands = cands[cands >= p.candidate_corr].sort_values(ascending=False)
            entry["candidates"] = [[t, _r(c)] for t, c in cands.iloc[:p.candidates_per_leaf].items()]
        leaves[leaf] = entry

    untagged = sorted(
        ((t, dollar_vol(t)) for t, s in stats.items()
         if t not in INDEX_TICKERS and t not in themes
         and s["stale_sessions"] == 0 and dollar_vol(t) >= p.coverage_dollar_vol),
        key=lambda x: -x[1],
    )[:p.untagged_limit]

    return {
        "date": price_data[CALENDAR_TICKER].index[-1].strftime("%Y-%m-%d"),
        "params": asdict(params),
        "tickers": {t: stats[t] for t in sorted(themes) if t in stats},
        "no_price_data": sorted(t for t in themes if t not in stats),
        "leaves": leaves,
        "untagged_liquid": [[t, dv] for t, dv in untagged],
    }


def export_tag_health(path: Optional[Path] = None) -> Path:
    from config.settings import CONFIG, PRICE_DATA_FILE, TAG_HEALTH_FILE
    from src.stock_utils import load_object_from_pickle
    from src.themes.theme_registry import load_ticker_themes

    path = Path(path or TAG_HEALTH_FILE)
    cfg = CONFIG["tag_health"]
    payload = build_tag_health(load_object_from_pickle(PRICE_DATA_FILE),
                               load_ticker_themes(),
                               TagHealthParams.from_config(cfg))
    # The audit also reads keys that only it uses (max_leaf_members,
    # dead_sessions), so the file carries the whole config block.
    payload["params"] = dict(cfg)
    path.write_text(json.dumps(payload, indent=1), encoding="utf-8")
    print(f"   -> {path} ({len(payload['leaves'])} leaves, "
          f"{len(payload['tickers'])} tagged tickers with prices, session {payload['date']})")
    return path
