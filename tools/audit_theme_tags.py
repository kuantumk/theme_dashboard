"""Audit data/ticker_themes.json for tagging quality.

Mechanical checks that don't require AI judgment. Run periodically (the
weekday audit routine runs it every session) and before merging taxonomy
edits. The companion skill ./.claude/skills/audit-theme-tags/SKILL.md wraps
this with AI-judgment passes (business-pivot detection, web-verified L2
selection, untagged-ticker classification).

Reads:
  - data/ticker_themes.json
  - config/theme_taxonomy.yaml (via src.themes.theme_taxonomy)
  - data/screened_union.json ({"date", "tickers"}) written by the daily
    workflow, for the [UNTAGGED] screened-ticker worklist
  - data/tag_health.json written by the daily workflow (step 8b), for the
    [SIZE], [DEAD] and [COHESION] checks

Exit code:
  0 -> no [BUG] findings (WARN/INFO/UNTAGGED/GENERALIST/SIZE/DEAD/COHESION
       may still be present; those never affect the exit code)
  1 -> one or more [BUG] findings (mechanical defects that produce viz
       bugs or break downstream tooling)
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.themes.theme_registry import filter_untagged  # noqa: E402
from src.themes.theme_taxonomy import (  # noqa: E402
    _children,
    load_taxonomy,
    split_path,
    validate_path,
)

TICKER_THEMES_FILE = ROOT / "data" / "ticker_themes.json"
SCREENED_UNION_FILE = ROOT / "data" / "screened_union.json"
TAG_HEALTH_FILE = ROOT / "data" / "tag_health.json"
HEALTH_MAX_AGE_DAYS = 5
# A sub-theme lists on the theme map only with enough stocks over its $5M
# floor (tag_health.liquid_dollar_vol); 5 keeps one stock from setting its move.
MIN_LIQUID_MEMBERS = 5
# A soft cap: the CLI accepts more paths, the audit reports them.
SOFT_MAX_PATHS = 6


def load_ticker_themes(themes_file: Path = TICKER_THEMES_FILE) -> Dict[str, List[str]]:
    with open(themes_file, encoding="utf-8") as f:
        return json.load(f)


def load_screened_union(union_file: Path) -> Tuple[Optional[str], List[str]]:
    """Load the screened-ticker worklist from `data/screened_union.json`
    (`{"date": "YYYY-MM-DD", "tickers": [...]}`), written each run by the daily
    workflow. Returns `(session_date, sorted_upper_tickers)`. Replaces the
    consolidated `_union_MMDDYYYY.txt` files removed with the parquet migration.
    """
    with open(union_file, encoding="utf-8") as f:
        payload = json.load(f)
    tickers = sorted(
        {str(t).strip().upper() for t in payload.get("tickers", []) if str(t).strip()}
    )
    return payload.get("date"), tickers


def check_untagged_screened(
    themes: Dict[str, List[str]], union_tickers: List[str]
) -> List[str]:
    """Screened tickers awaiting first-time classification: no entry, empty
    list, or Uncategorized-only. Singleton-only is a deliberate terminal
    classification and is NOT flagged (the audit skill's rescue pass revisits
    Singletons on evidence instead)."""
    return filter_untagged(union_tickers, themes)


def check_bare_l1_with_children(
    themes: Dict[str, List[str]], tax: Dict
) -> List[Tuple[str, str, str]]:
    """Bare-L1 paths are only valid for L1s with no children. Returns
    (ticker, path, l1) for each violation."""
    findings = []
    for ticker, paths in themes.items():
        for p in paths:
            l1, l2, _ = split_path(p)
            if l2 is None and l1 in tax and _children(tax[l1]):
                findings.append((ticker, p, l1))
    return findings


def check_invalid_paths(
    themes: Dict[str, List[str]], tax: Dict
) -> List[Tuple[str, str]]:
    """Paths that fail validate_path (taxonomy may have changed under them)."""
    findings = []
    for ticker, paths in themes.items():
        for p in paths:
            if not validate_path(p, tax):
                findings.append((ticker, p))
    return findings


def check_empty_tags(themes: Dict[str, List[str]]) -> List[str]:
    return [t for t, paths in themes.items() if not paths]


def check_excessive_paths(themes: Dict[str, List[str]]) -> List[Tuple[str, int]]:
    return [(t, len(paths)) for t, paths in themes.items() if len(paths) > SOFT_MAX_PATHS]


def check_duplicate_paths(
    themes: Dict[str, List[str]],
) -> List[Tuple[str, List[str]]]:
    findings = []
    for ticker, paths in themes.items():
        seen = Counter(paths)
        dupes = [p for p, n in seen.items() if n > 1]
        if dupes:
            findings.append((ticker, dupes))
    return findings


def count_generic_only(themes: Dict[str, List[str]]) -> Dict[str, int]:
    """Count tickers whose only tag is Singleton or Uncategorized."""
    out = {"Singleton": 0, "Uncategorized": 0}
    for paths in themes.values():
        if len(paths) == 1 and paths[0] in out:
            out[paths[0]] += 1
    return out


def load_tag_health(path: Path) -> Optional[dict]:
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def check_generalist(themes: Dict[str, List[str]]) -> List[Tuple[str, str]]:
    """Generalist leaves stay in the taxonomy for legacy readers but hold no
    tickers; any tag on one should move to a specific leaf."""
    return [(t, p) for t, paths in sorted(themes.items()) for p in paths
            if p.endswith(" / Generalist")]


def check_leaf_size(health: dict) -> List[Tuple[str, int, int]]:
    cap = health["params"]["max_leaf_members"]
    return [(leaf, v["n"], v["n_liquid"]) for leaf, v in sorted(health["leaves"].items())
            if v["n"] > cap or v["n_liquid"] < MIN_LIQUID_MEMBERS]


def coverage_summary(themes: Dict[str, List[str]], health: Optional[dict]) -> dict:
    """How wide the tagging is: links, paths per ticker and sub-theme sizes.

    The size fields read tag_health.json and are left out without it.
    """
    counts = Counter(len(paths) for paths in themes.values() if paths)
    leaves = {p for paths in themes.values() for p in paths
              if p not in ("Singleton", "Uncategorized")}
    out = {
        "links": sum(len(paths) for paths in themes.values()),
        "paths_per_ticker": dict(sorted(counts.items())),
        "subthemes": len(leaves),
    }
    if health:
        cap = health["params"]["max_leaf_members"]
        sizes = [v["n_liquid"] for v in health["leaves"].values()]
        out["subthemes_in_range"] = sum(
            v["n_liquid"] >= MIN_LIQUID_MEMBERS and v["n"] <= cap
            for v in health["leaves"].values())
        out["size_p10_p50_p90"] = tuple(
            round(float(x), 1) for x in np.percentile(sizes, [10, 50, 90])) if sizes else None
    return out


def check_dead(themes: Dict[str, List[str]], health: dict) -> List[Tuple[str, Optional[int]]]:
    """Tagged tickers the exporter found no prices for (None), or whose last
    bar is older than dead_sessions. A ticker tagged after the export is in
    neither list, so it is not reported."""
    limit = health["params"]["dead_sessions"]
    no_prices = set(health.get("no_price_data", []))
    out: List[Tuple[str, Optional[int]]] = []
    for ticker in sorted(themes):
        stats = health["tickers"].get(ticker)
        if ticker in no_prices:
            out.append((ticker, None))
        elif stats is not None and stats["stale_sessions"] > limit:
            out.append((ticker, stats["stale_sessions"]))
    return out


def check_cohesion(health: dict) -> Tuple[List[Tuple[str, str, float]], List[Tuple[str, str, float]]]:
    floor = health["params"]["misfit_corr"]
    misfits, candidates = [], []
    for leaf, v in sorted(health["leaves"].items()):
        misfits += [(leaf, t, c) for t, c in sorted(v["corr"].items()) if c is not None and c < floor]
        candidates += [(leaf, t, c) for t, c in v["candidates"]]
    return misfits, candidates


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Mechanical audit of ticker theme tags.",
    )
    parser.add_argument(
        "--themes-file",
        type=Path,
        default=TICKER_THEMES_FILE,
        help="Path to ticker_themes.json (default: data/ticker_themes.json)",
    )
    parser.add_argument(
        "--union-file",
        type=Path,
        default=SCREENED_UNION_FILE,
        help=(
            "Screened-ticker worklist JSON for the [UNTAGGED] check "
            "(default: data/screened_union.json)"
        ),
    )
    parser.add_argument(
        "--health-file",
        type=Path,
        default=TAG_HEALTH_FILE,
        help="Tag-health JSON for the SIZE/DEAD/COHESION checks (default: data/tag_health.json)",
    )
    args = parser.parse_args(argv)

    themes = load_ticker_themes(args.themes_file)
    tax = load_taxonomy()
    print(f"Auditing {len(themes)} tickers in {args.themes_file.name}")
    print("=" * 60)

    bug_count = 0
    warn_count = 0

    # BUG: bare-L1 with children
    bare_l1 = check_bare_l1_with_children(themes, tax)
    if bare_l1:
        bug_count += len(bare_l1)
        print(f"\n[BUG] Bare-L1 paths for L1s that have children: {len(bare_l1)}")
        by_l1: Dict[str, List[Tuple[str, str]]] = {}
        for ticker, path, l1 in bare_l1:
            by_l1.setdefault(l1, []).append((ticker, path))
        for l1, items in sorted(by_l1.items()):
            tickers = sorted({t for t, _ in items})
            child_l2s = sorted(_children(tax[l1]).keys())
            print(f"  {l1} (valid L2s: {child_l2s})")
            print(f"    Tickers: {tickers}")
            print(f"    Fix: pick an L2 per ticker, then run")
            print(
                f"      python -m src.themes.retag --ticker <T> "
                f'--reason "..." --paths "{l1} / <L2>" --reasons "<why this L2>"'
            )

    # BUG: invalid paths
    invalid = check_invalid_paths(themes, tax)
    if invalid:
        bug_count += len(invalid)
        print(f"\n[BUG] Paths that don't validate against taxonomy: {len(invalid)}")
        for ticker, path in invalid[:20]:
            print(f"  {ticker}: {path!r}")
        if len(invalid) > 20:
            print(f"  ... and {len(invalid) - 20} more")

    # WARN: empty tag list
    empty = check_empty_tags(themes)
    if empty:
        warn_count += len(empty)
        head = empty[:20]
        suffix = " ..." if len(empty) > 20 else ""
        print(f"\n[WARN] Tickers with empty tag list: {len(empty)}")
        print(f"  {head}{suffix}")

    # WARN: too many paths
    too_many = check_excessive_paths(themes)
    if too_many:
        warn_count += len(too_many)
        print(f"\n[WARN] Tickers with > {SOFT_MAX_PATHS} paths: {len(too_many)}")
        for ticker, count in too_many[:10]:
            print(f"  {ticker}: {count} paths -> {themes[ticker]}")

    # WARN: duplicate paths within ticker
    dupes = check_duplicate_paths(themes)
    if dupes:
        warn_count += len(dupes)
        print(f"\n[WARN] Tickers with duplicate paths: {len(dupes)}")
        for ticker, d in dupes[:10]:
            print(f"  {ticker}: {d}")

    # UNTAGGED: screened tickers awaiting first-time classification. This is
    # the audit routine's tagging worklist, not a defect — a non-empty list is
    # expected between the daily screen and the routine run, so it never
    # affects the exit code.
    untagged: List[str] = []
    union_file = args.union_file
    if union_file is None or not union_file.exists():
        print("\n[UNTAGGED] No screened_union.json found - skipping screened-ticker check")
    else:
        worklist_date, union_tickers = load_screened_union(union_file)
        untagged = check_untagged_screened(themes, union_tickers)
        print(
            f"\n[UNTAGGED] Screened tickers awaiting classification: {len(untagged)} "
            f"(worklist {union_file.name}, session {worklist_date or 'unknown date'})"
        )
        if untagged:
            print(f"  Tickers: {untagged}")
            print("  Fix: classify each via the audit-theme-tags skill, writing with")
            print(
                '    python -m src.themes.retag --ticker <T> '
                '--reason "New ticker classification: ..." --paths "<L1 / L2 [/ L3]>" '
                '--reasons "<why this path>"'
            )

    # GENERALIST: needs no price data, so it always runs.
    generalist = check_generalist(themes)
    if generalist:
        print(f"\n[GENERALIST] Tags on a Generalist leaf: {len(generalist)}")
        for ticker, path in generalist[:20]:
            print(f"  {ticker}: {path!r} (all paths: {themes[ticker]})")
        print("  Fix: move each to a specific leaf (or Singleton) with")
        print('    python -m src.themes.retag --ticker <T> --reason "Generalist leaf emptied: ..." --paths ... --reasons ...')

    health = load_tag_health(args.health_file)
    skip = None
    if health is None:
        skip = "No tag_health.json found"
    else:
        age = (date.today() - date.fromisoformat(health["date"])).days
        if age > HEALTH_MAX_AGE_DAYS:
            skip = f"tag_health.json is {age} days old (date {health['date']})"
    if skip:
        print(f"\n[INFO] {skip} - skipping SIZE, DEAD and COHESION checks")
    else:
        sized = check_leaf_size(health)
        if sized:
            print(f"\n[SIZE] Leaves over {health['params']['max_leaf_members']} members "
                  f"or under {MIN_LIQUID_MEMBERS} liquid members: {len(sized)}")
            for leaf, n, n_liquid in sized[:20]:
                print(f"  {leaf}: {n} members, {n_liquid} liquid")
            print("  Fix: input to the leaf-split phase (Phase 4b of the audit skill)")

        dead = check_dead(themes, health)
        if dead:
            print(f"\n[DEAD] Tagged tickers with no recent price data: {len(dead)}")
            for ticker, stale in dead[:20]:
                why = "no price data" if stale is None else f"last bar {stale} sessions ago"
                print(f"  {ticker}: {why}")
            print("  Fix: web-check delisting or rename, then")
            print('    python -m src.themes.retag --ticker <T> --reason "Delisted ..." --remove')

        misfits, candidates = check_cohesion(health)
        if misfits or candidates:
            print(f"\n[COHESION] Members under misfit_corr {health['params']['misfit_corr']}: "
                  f"{len(misfits)}; cross-listing candidates: {len(candidates)}")
            for leaf, ticker, corr in misfits[:20]:
                print(f"  misfit   {ticker} in {leaf}: {corr}")
            for leaf, ticker, corr in candidates[:20]:
                print(f"  candidate {ticker} for {leaf}: {corr}")
            print("  Misfits go to Phase 3; candidates go to Phase 5 and need a web check.")

    cov = coverage_summary(themes, None if skip else health)
    print(f"\n[COVERAGE] {cov['links']} links over {len(themes)} tickers, "
          f"{cov['subthemes']} sub-themes")
    print(f"  Paths per ticker: {cov['paths_per_ticker']}")
    if "subthemes_in_range" in cov:
        print(f"  Sub-themes with {MIN_LIQUID_MEMBERS}+ liquid and at most "
              f"{health['params']['max_leaf_members']} members: {cov['subthemes_in_range']} "
              f"of {len(health['leaves'])}; liquid members p10/p50/p90 {cov['size_p10_p50_p90']}")

    # INFO: generic-only counts
    generic = count_generic_only(themes)
    print(
        f"\n[INFO] Generic-only tags: "
        f"Singleton={generic['Singleton']}, "
        f"Uncategorized={generic['Uncategorized']}"
    )

    print("\n" + "=" * 60)
    print(
        f"Summary: {bug_count} BUG finding(s), {warn_count} WARN finding(s), "
        f"{len(untagged)} untagged screened ticker(s)"
    )
    return 1 if bug_count > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
