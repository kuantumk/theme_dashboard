"""Compare our theme map on one session with the external map the Themes tab follows.

The external map is a picture, so REFERENCE holds the figures measured off it
for its session, 2026-11-30 (dot sizes read as stock counts, 5-session return
and 21-session volatility read off the axes). The tool builds our map for the
same session from Yahoo prices for every tagged ticker and prints the two side
by side, then a floor study: how much each dollar-volume floor changes the map
against no floor.

    uv run python tools/compare_theme_map.py --session 2026-11-30 \
        --floors 0 1e6 2e6 5e6 10e6 --cache <scratch>/px.pkl
"""
from __future__ import annotations

import argparse
import json
import pickle
import sys
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

REFERENCE = {
    "session": "2026-11-30",
    # About 500 sub-themes; 300 is the count of dots that could be told apart.
    "subthemes_min": 300,
    "size_p10_p50_p90": (4.5, 16.5, 46),
    "vol_p10_p50_p90": (0.17, 0.43, 0.96),
    "r5_p10_p50_p90": (0.033, 0.100, 0.167),
    "top": [
        ("Post-Quantum Cryptography", 12, 0.338),
        ("Quantum Components & Materials", 12, 0.320),
        ("Quantum Processing Hardware", 11, 0.262),
        ("Photonic Materials & Substrates", 4, 0.258),
        ("Quantum Software & Algorithms", 13, 0.251),
        ("Alzheimer's Disease Therapeutics", 22, 0.249),
        ("OT & Industrial Cybersecurity", 20, 0.248),
        ("Quantum-as-a-Service", 9, 0.237),
        ("Electronic-Grade Industrial Gases", 3, 0.219),
        ("Hardware Security", 17, 0.218),
        ("Edge Security & Zero Trust", 13, 0.200),
    ],
}


def _pct(values) -> tuple:
    return tuple(float(x) for x in np.percentile(values, [10, 50, 90])) if values else ()


def map_stats(snapshot: dict) -> dict:
    """Size, move and volatility spread of one snapshot's sub-themes, plus its top 11."""
    leaves = snapshot["leaves"]
    ranked = sorted(leaves, key=lambda x: -x["r5"])
    return {
        "subthemes": len(leaves),
        "size_p10_p50_p90": _pct([x["n"] for x in leaves]),
        "vol_p10_p50_p90": _pct([x["vol21"] for x in leaves]),
        "r5_p10_p50_p90": _pct([x["r5"] for x in leaves]),
        "top": [(x["name"], x["n"], x["r5"]) for x in ranked[:11]],
    }


def load_prices(tickers, cache: Path | None) -> dict:
    """Daily close and volume per ticker from Yahoo; a cache file keeps them between runs."""
    import yfinance as yf

    px = pickle.loads(cache.read_bytes()) if cache and cache.exists() else {}
    missing = sorted(set(tickers) - set(px))
    if missing:
        raw = yf.download(missing, start="2025-12-01", auto_adjust=True, group_by="ticker",
                          threads=True, progress=False)
        for t in missing:
            if t in raw.columns.get_level_values(0):
                df = raw[t].dropna(subset=["Close"]).rename(columns=str.lower)
                if len(df):
                    px[t] = df[["close", "volume"]]
        if cache:
            cache.write_bytes(pickle.dumps(px))
    return px


def _fmt(t: tuple, pct: bool) -> str:
    return "/".join(f"{x:.0%}" if pct else f"{x:.1f}" for x in t)


def floor_study(px, themes, base, floors, session) -> pd.DataFrame:
    from scipy.stats import spearmanr
    from src.themes.theme_map import build_theme_map

    snaps = {f: build_theme_map(px, themes, {}, replace(base, min_dollar_vol=f), session=session)
             for f in floors}
    dv = pd.Series({t: float((px[t]["close"] * px[t]["volume"]).loc[:session].tail(20).mean())
                    for t in themes if t in px}).dropna()
    ref = {x["name"]: x for x in snaps[floors[0]]["leaves"]}
    top_ref = set(sorted(ref, key=lambda n: -ref[n]["r5"])[:20])
    rows = []
    for f in floors:
        cur = {x["name"]: x for x in snaps[f]["leaves"]}
        common = sorted(set(ref) & set(cur))
        top_cur = set(sorted(cur, key=lambda n: -cur[n]["r5"])[:20])
        rows.append({
            "floor $M": f / 1e6,
            "sub-themes": len(cur),
            "stocks kept": (dv >= f).mean(),
            "dollar vol kept": dv[dv >= f].sum() / dv.sum(),
            "rank corr r5": spearmanr([ref[n]["r5"] for n in common],
                                      [cur[n]["r5"] for n in common])[0],
            "top-20 overlap": len(top_ref & top_cur) / 20,
        })
    return pd.DataFrame(rows)


def main(argv=None) -> None:
    from config.settings import CONFIG
    from src.themes.theme_map import ThemeMapParams, build_theme_map

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--session", default=REFERENCE["session"])
    parser.add_argument("--floors", nargs="+", type=float, default=[0, 1e6, 2e6, 5e6, 10e6])
    parser.add_argument("--cache", type=Path, help="Pickle file that keeps the Yahoo prices")
    args = parser.parse_args(argv)

    themes = json.loads((ROOT / "data" / "ticker_themes.json").read_text(encoding="utf-8"))
    params = ThemeMapParams.from_config(CONFIG["theme_map"])
    px = load_prices(set(themes) | {params.benchmark}, args.cache)
    session = pd.Timestamp(args.session)
    ours = map_stats(build_theme_map(px, themes, {}, params, session=session))

    print(f"Session {args.session}, floor ${params.min_dollar_vol / 1e6:.0f}M")
    print(f"{'':28}{'ours':>22}{'external':>22}")
    print(f"{'sub-themes':28}{ours['subthemes']:>22}{'about 500 (300+ seen)':>22}")
    for key, pct in (("size_p10_p50_p90", False), ("vol_p10_p50_p90", True), ("r5_p10_p50_p90", True)):
        print(f"{key:28}{_fmt(ours[key], pct):>22}{_fmt(REFERENCE[key], pct):>22}")
    print("\nTop 11 by 5-session return:")
    for (n1, k1, r1), (n2, k2, r2) in zip(ours["top"], REFERENCE["top"]):
        print(f"  {n1[:44]:44} {k1:3} {r1:+6.1%}   | {n2[:34]:34} {k2:3} {r2:+6.1%}")

    print("\nFloor study (each floor against no floor):")
    with pd.option_context("display.width", 160, "display.float_format", "{:.3f}".format):
        print(floor_study(px, themes, params, sorted(args.floors), session).to_string(index=False))


if __name__ == "__main__":
    main()
