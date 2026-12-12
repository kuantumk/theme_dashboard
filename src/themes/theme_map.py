"""Data for the Themes tab: each theme's 5-session return against its 21-session
volatility, with the stocks behind it.

A theme's return is the MEDIAN of its members' returns, not the mean. A mean
breaks on a reverse split that Yahoo did not adjust: on 2026-12-03 FCHL went
from $0.007 to $1.48 in one bar, and its leaf's mean read +1,485% where the
median read +1.1%. A theme's volatility comes from the daily median return of
its members, annualised, so one such bar moves it little too.

A theme's market cap (the dot size) is the sum of its members' shares
outstanding times their close on the session. The share count is today's,
so on an older session the cap is an approximation.

Every figure reads only the bars up to its session, so the same builder backs
both the newest snapshot and the rebuilt history. Short interest is the one
exception: Finviz publishes a single current figure, so it reaches the newest
session only.
"""
from __future__ import annotations

import math
from dataclasses import asdict, dataclass, fields
from typing import Dict, List, Mapping, Optional

import numpy as np
import pandas as pd

from src.data_collection.download_price_daily import INDEX_TICKERS

CALENDAR_TICKER = "SPY"
NON_THEMES = {"Singleton", "Uncategorized"}
DOLLAR_VOL_SESSIONS = 20
DOLLAR_VOL_MIN_PERIODS = 10   # the same window as the indicator pipeline's avg_dollar_vol
BENCHMARK_LABELS = {"^GSPC": "SPX"}
# Stocks are rows under one field list, not one object each: with a key per
# value the 180-day history measured 37 MB on 2026-12-10 (2,092 stocks x 125
# sessions).
STOCK_FIELDS = ("r5", "vol21", "vars", "short", "tightness", "tight")


@dataclass(frozen=True)
class ThemeMapParams:
    min_dollar_vol: float
    min_members: int
    move_window: int
    vol_window: int
    benchmark: str

    @classmethod
    def from_config(cls, cfg: Mapping) -> "ThemeMapParams":
        return cls(**{f.name: cfg[f.name] for f in fields(cls)})


def _r(x, places: int = 4) -> Optional[float]:
    if x is None:
        return None
    x = float(x)
    return round(x, places) if math.isfinite(x) else None


def _is_true(v) -> bool:
    # bool(float('nan')) is True, so a missing flag must not count as tight.
    return isinstance(v, (bool, np.bool_)) and bool(v)


def _finite_mean(values) -> Optional[float]:
    vals = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    return sum(vals) / len(vals) if vals else None


class _Prepared:
    """The tagged stocks' columns, aligned once on the calendar."""

    def __init__(self, price_data: Mapping[str, pd.DataFrame], themes: Mapping[str, List[str]],
                 params: ThemeMapParams, shares: Mapping[str, float]):
        self.calendar = price_data[CALENDAR_TICKER].index
        tickers = [t for t in themes if t in price_data and t not in INDEX_TICKERS
                   and "close" in price_data[t]]

        def column(name, fn=None):
            out = {}
            for t in tickers:
                df = price_data[t]
                series = fn(df) if fn else (df[name] if name in df else pd.Series(np.nan, index=df.index))
                out[t] = series.reindex(self.calendar)
            return pd.DataFrame(out, index=self.calendar)

        self.close = column("close")
        self.returns = self.close.pct_change(fill_method=None)
        self.dollar_vol = column(None, lambda df: (df["close"] * df["volume"]).rolling(
            DOLLAR_VOL_SESSIONS, min_periods=DOLLAR_VOL_MIN_PERIODS).mean())
        self.vars = column("vars")
        self.tightness = column("tightness")
        self.tight = column("tight_range")
        # Today's share count against each session's split-adjusted close.
        # A stock with no count is NaN and adds nothing to its theme.
        self.mcap = self.close * pd.Series({t: shares.get(t, np.nan) for t in self.close.columns})
        bench = price_data.get(params.benchmark)
        self.bench_close = bench["close"].reindex(self.calendar) if bench is not None else None


def _theme_entry(name, members, prep, i, p, shorts, extra=None):
    win = slice(i - p.vol_window + 1, i + 1)
    basket = prep.returns.iloc[win][members].median(axis=1)
    r5 = [prep.close.iat[i, prep.close.columns.get_loc(t)] / prep.close.iat[i - p.move_window, prep.close.columns.get_loc(t)] - 1
          for t in members]
    short_vals = [shorts[t] for t in members if shorts.get(t) is not None]
    caps = prep.mcap.iloc[i][members].dropna()
    entry = {
        "name": name,
        **(extra or {}),
        "n": len(members),
        "r5": _r(float(np.median(r5))),
        "vol21": _r(basket.std() * math.sqrt(252)),
        "mcap": round(float(caps.sum())) if len(caps) else None,
        "n_mcap": len(caps),
        "short": _r(sum(short_vals) / len(short_vals)) if short_vals else None,
        "n_short": len(short_vals),
        "vars": _r(_finite_mean(prep.vars.iloc[i][members])),
        "tightness": _r(_finite_mean(prep.tightness.iloc[i][members])),
        "n_tight": sum(_is_true(prep.tight.iat[i, prep.tight.columns.get_loc(t)]) for t in members),
    }
    order = sorted(members, key=lambda t: -(r5[members.index(t)]))
    entry["members"] = order
    return entry


def _build_at(prep: _Prepared, themes, fundamentals, params: ThemeMapParams, i: int) -> dict:
    p = params
    newest = i == len(prep.calendar) - 1
    need = max(p.vol_window, p.move_window)
    session = prep.calendar[i]

    eligible = set()
    if i >= need:
        win = prep.returns.iloc[i - p.vol_window + 1:i + 1]
        full_window = win.notna().all()
        on_session = prep.close.iloc[i].notna() & prep.close.iloc[i - p.move_window].notna()
        liquid = prep.dollar_vol.iloc[i] >= p.min_dollar_vol
        eligible = set(prep.close.columns[(full_window & on_session & liquid).to_numpy()])

    shorts: Dict[str, Optional[float]] = {}
    if newest:
        for t in eligible:
            v = (fundamentals.get(t) or {}).get("short_interest")
            shorts[t] = float(v) if v is not None and math.isfinite(float(v)) else None

    leaf_members: Dict[str, List[str]] = {}
    l1_members: Dict[str, set] = {}
    for t, paths in themes.items():
        if t not in eligible:
            continue
        for path in paths:
            if path in NON_THEMES:
                continue
            leaf_members.setdefault(path, []).append(t)
            l1_members.setdefault(path.split(" / ")[0], set()).add(t)

    leaves = [_theme_entry(name, sorted(m), prep, i, p, shorts, {"l1": name.split(" / ")[0]})
              for name, m in leaf_members.items() if len(m) >= p.min_members]
    l1s = [_theme_entry(name, sorted(m), prep, i, p, shorts)
           for name, m in l1_members.items() if len(m) >= p.min_members]
    leaves.sort(key=lambda x: (-(x["r5"] if x["r5"] is not None else -math.inf), x["name"]))
    l1s.sort(key=lambda x: (-(x["r5"] if x["r5"] is not None else -math.inf), x["name"]))

    listed = sorted({t for x in leaves + l1s for t in x["members"]})
    rows = {}
    for t in listed:
        col = prep.close.columns.get_loc(t)
        win = prep.returns.iloc[i - p.vol_window + 1:i + 1, col]
        rows[t] = [
            _r(prep.close.iat[i, col] / prep.close.iat[i - p.move_window, col] - 1),
            # Two places: the tab prints these to two places or as a whole
            # percent, and four kept the history over its 20 MB budget.
            _r(win.std() * math.sqrt(252), 2),
            _r(prep.vars.iat[i, col], 2),
            _r(shorts.get(t)) if newest else None,
            _r(prep.tightness.iat[i, col], 2),
            _is_true(prep.tight.iat[i, col]),
        ]

    bench = {"ticker": p.benchmark, "label": BENCHMARK_LABELS.get(p.benchmark, p.benchmark),
             "r5": None, "vol21": None}
    if prep.bench_close is not None and i >= need:
        bc = prep.bench_close
        bench["r5"] = _r(bc.iloc[i] / bc.iloc[i - p.move_window] - 1)
        bench["vol21"] = _r(bc.pct_change(fill_method=None).iloc[i - p.vol_window + 1:i + 1].std() * math.sqrt(252))

    return {
        "report_date": session.strftime("%Y-%m-%d"),
        "params": asdict(p),
        "benchmark": bench,
        "l1s": l1s,
        "leaves": leaves,
        "stocks": {"fields": list(STOCK_FIELDS), "rows": rows},
    }


def build_theme_map(price_data: Mapping[str, pd.DataFrame], themes: Mapping[str, List[str]],
                    fundamentals: Mapping[str, dict], params: ThemeMapParams,
                    session: Optional[pd.Timestamp] = None,
                    shares: Optional[Mapping[str, float]] = None) -> dict:
    prep = _Prepared(price_data, themes, params, shares or {})
    i = len(prep.calendar) - 1 if session is None else prep.calendar.get_loc(pd.Timestamp(session))
    return _build_at(prep, themes, fundamentals, params, i)


def build_theme_map_history(price_data: Mapping[str, pd.DataFrame], themes: Mapping[str, List[str]],
                            fundamentals: Mapping[str, dict], params: ThemeMapParams,
                            days: int = 180,
                            shares: Optional[Mapping[str, float]] = None) -> List[dict]:
    prep = _Prepared(price_data, themes, params, shares or {})
    cutoff = prep.calendar[-1] - pd.Timedelta(days=days)
    idx = [i for i, d in enumerate(prep.calendar) if d >= cutoff]
    return [_build_at(prep, themes, fundamentals, params, i) for i in reversed(idx)]
