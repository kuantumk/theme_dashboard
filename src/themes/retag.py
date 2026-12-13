"""The one write path for ticker theme tags.

Tags committed to ``data/ticker_themes.json`` change only through this CLI.
Humans and the weekday audit routine both use it; the caller supplies the
judgment.

A ticker holds one or more taxonomy paths. The first is its main narrative;
the table tabs read only that one. The others are cross-listings, read by the
Themes and Themes Tickers tabs. Every path a ticker did not hold before needs
a reason in ``--reasons`` (aligned with ``--paths``; an empty string keeps a
path the ticker already holds)::

    python -m src.themes.retag --ticker HON --reason "Quantinuum stake" \\
        --paths "Industrials / Diversified" "Quantum Computing / Processing Hardware" \\
        --reasons "" "Holds about 48% of Quantinuum"

``--batch FILE`` applies a JSON list of ``{"ticker", "paths", "reasons",
"reason"}`` entries. Every entry is checked before anything is written, so
one bad entry writes nothing.

Remove a ticker only when it was delisted or renamed, after a web check::

    python -m src.themes.retag --ticker OLDT --reason "Delisted 2026-11" --remove

Each change appends an entry to ``data/theme_review_state.json`` under
``manual_retags``. Link reasons live there under ``link_reasons``; a path
dropped from a ticker drops its reason.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import List, Optional

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config.settings import THEME_REVIEW_STATE_FILE  # noqa: E402
from src.themes.theme_registry import load_ticker_themes, save_ticker_themes  # noqa: E402
from src.themes.theme_taxonomy import is_valid_tag, load_taxonomy  # noqa: E402


def _validate_entry(ticker: str, paths: List[str], reasons: Optional[List[str]],
                    held: List[str], taxonomy: dict) -> None:
    if not paths:
        raise SystemExit(f"{ticker}: no paths given")
    invalid = [p for p in paths if not is_valid_tag(p, taxonomy)]
    if invalid:
        raise SystemExit(
            f"{ticker}: invalid path(s) {invalid} — not in the taxonomy, or a bare "
            "L1 whose L1 has children (pick an L2)")
    if len(set(paths)) != len(paths):
        raise SystemExit(f"{ticker}: duplicate paths {paths}")
    if "Singleton" in paths and len(paths) > 1:
        raise SystemExit(f"{ticker}: Singleton is a one-path tag; drop it or the other paths")
    if reasons is not None and len(reasons) != len(paths):
        raise SystemExit(f"{ticker}: {len(reasons)} reasons for {len(paths)} paths")
    reasons = reasons or [""] * len(paths)
    missing = [p for p, r in zip(paths, reasons) if p not in held and not r.strip()]
    if missing:
        raise SystemExit(f"{ticker}: new link(s) {missing} need a reason in --reasons")


def _load_state() -> dict:
    state_file = Path(THEME_REVIEW_STATE_FILE)
    if not state_file.exists():
        return {}
    try:
        with open(state_file, encoding="utf-8") as f:
            return json.load(f)
    except json.JSONDecodeError:
        return {}


def apply_retags(entries: List[dict]) -> None:
    """Check every entry, then write the tag file and the review state once.

    An entry is ``{"ticker", "paths", "reasons", "reason"}``; ``paths`` set to
    ``None`` removes the ticker.
    """
    taxonomy = load_taxonomy()
    ticker_themes = load_ticker_themes()
    seen = set()
    for e in entries:
        ticker = str(e.get("ticker", "")).strip().upper()
        if not ticker:
            raise SystemExit(f"Entry without a ticker: {e}")
        if ticker in seen:
            raise SystemExit(f"{ticker} appears twice in one batch")
        seen.add(ticker)
        if not str(e.get("reason", "")).strip():
            raise SystemExit(f"{ticker}: no reason given")
        if e.get("paths") is None:
            if ticker not in ticker_themes:
                raise SystemExit(f"{ticker} has no tags to remove")
            continue
        _validate_entry(ticker, list(e["paths"]), e.get("reasons"),
                        list(ticker_themes.get(ticker, [])), taxonomy)

    state = _load_state()
    log = state.setdefault("manual_retags", [])
    links = state.setdefault("link_reasons", {})
    now = datetime.now().isoformat(timespec="seconds")
    for e in entries:
        ticker = e["ticker"].strip().upper()
        old_paths = list(ticker_themes.get(ticker, []))
        if e.get("paths") is None:
            new_paths: List[str] = []
            del ticker_themes[ticker]
            links.pop(ticker, None)
        else:
            new_paths = list(e["paths"])
            reasons = e.get("reasons") or [""] * len(new_paths)
            ticker_themes[ticker] = new_paths
            kept = {p: v for p, v in links.get(ticker, {}).items() if p in new_paths}
            for p, r in zip(new_paths, reasons):
                if r.strip():
                    kept[p] = {"reason": r.strip(), "at": now}
            if kept:
                links[ticker] = kept
            else:
                links.pop(ticker, None)
        log.append({"ticker": ticker, "old_paths": old_paths, "new_paths": new_paths,
                    "reason": e["reason"], "at": now})
        print(f"{ticker}: {old_paths} -> {new_paths}")

    save_ticker_themes(ticker_themes)
    state_file = Path(THEME_REVIEW_STATE_FILE)
    state_file.parent.mkdir(parents=True, exist_ok=True)
    with open(state_file, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    print(f"Saved {len(entries)} tickers; audit entries appended to {THEME_REVIEW_STATE_FILE}")


def main(argv: Optional[List[str]] = None) -> None:
    parser = argparse.ArgumentParser(
        description="Re-tag tickers against the canonical taxonomy."
    )
    parser.add_argument("--ticker", help="Ticker symbol (uppercased)")
    parser.add_argument("--reason", help="Why this re-tag is happening (logged for audit)")
    parser.add_argument(
        "--reasons",
        nargs="+",
        help="One reason per path in --paths; an empty string keeps a path already held",
    )
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--paths",
        nargs="+",
        help=(
            "Provide one or more paths; the first is the main narrative, "
            'e.g. --paths "AI / Data Center / Memory"'
        ),
    )
    action.add_argument(
        "--remove",
        action="store_true",
        help="Delete the ticker's entry (delisted or renamed tickers only)",
    )
    action.add_argument("--batch", help="JSON file: a list of {ticker, paths, reasons, reason}")
    args = parser.parse_args(argv)

    if args.batch:
        if args.ticker or args.reason or args.reasons:
            parser.error("--batch takes no --ticker, --reason or --reasons")
        with open(args.batch, encoding="utf-8") as f:
            entries = json.load(f)
        if not isinstance(entries, list):
            raise SystemExit("--batch file must hold a JSON list")
        apply_retags(entries)
        return

    if not args.ticker or not args.reason:
        parser.error("--ticker and --reason are required without --batch")
    if args.reasons and not args.paths:
        parser.error("--reasons goes with --paths")
    apply_retags([{
        "ticker": args.ticker,
        "paths": None if args.remove else args.paths,
        "reasons": args.reasons,
        "reason": args.reason,
    }])


if __name__ == "__main__":
    main()
