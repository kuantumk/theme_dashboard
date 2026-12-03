"""Daily non-LLM theme sync: profile-cache warming + untagged surfacing.

This module never writes ``data/ticker_themes.json``. The weekday Claude Code
audit routine (``.claude/routines/theme_tag_audit.md``) runs the
``audit-theme-tags`` skill, which classifies the untagged tickers this sync
surfaces and writes every tag through the retag CLI. This module keeps the
non-LLM inputs running in CI:

1. **Company-profile cache warming** — ``ensure_company_profiles`` for the
   generic-tagged screened set, so the committed cache gives the routine
   company context without needing yfinance access.
2. **Untagged surfacing** — the routine's worklist (see
   ``theme_registry.is_untagged``): screened tickers with no entry, an empty
   list, or ``Uncategorized``-only. ``Singleton``-only is excluded.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Iterable, List, Mapping, Set

from config.settings import LOG_DIR
from src.themes.company_profiles import ensure_company_profiles
from src.themes.theme_registry import (
    filter_untagged,
    load_ticker_themes,
    normalize_theme_list,
)


# Generic placeholder tags, not real themes: a ticker whose tags are all
# generic gets its profile warmed for the audit routine.
GENERIC_THEMES = {"Uncategorized", "Singleton"}


@dataclass
class ThemeSyncResult:
    """Outcome of the daily non-LLM theme sync.

    ``untagged_tickers`` is the worklist the weekday audit routine consumes:
    screened tickers with no entry, an empty list, or ``Uncategorized``-only
    (``Singleton``-only excluded — see ``theme_registry.is_untagged``).
    ``profile_candidates`` is the broader generic set (Singleton included)
    whose company profiles were warmed for the routine.
    """

    profile_candidates: List[str]
    untagged_tickers: List[str]
    audit_report_path: str | None = None


def normalize_tickers(tickers: Iterable[str]) -> List[str]:
    cleaned = {
        str(ticker).strip().upper()
        for ticker in tickers
        if str(ticker).strip()
    }
    return sorted(cleaned)


def identify_tickers_needing_classification(
    screened_tickers: Iterable[str],
    ticker_themes: Mapping[str, List[str]],
) -> List[str]:
    """Screened tickers with only generic tags (or none).

    This is the *broad* generic set — ``Singleton``-only included — used to
    warm the company-profile cache for the audit routine. The routine's
    actual tagging worklist is the narrower ``theme_registry.filter_untagged``
    set, which excludes ``Singleton``-only.
    """
    candidates: List[str] = []
    for ticker in normalize_tickers(screened_tickers):
        current = normalize_theme_list(ticker_themes.get(ticker))
        if not current or all(theme in GENERIC_THEMES for theme in current):
            candidates.append(ticker)
    return candidates


def write_sync_audit(
    result: ThemeSyncResult,
    *,
    screened_ticker_count: int,
) -> str:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    audit_path = LOG_DIR / f"theme_sync_audit_{datetime.now().strftime('%Y-%m-%d')}.json"
    payload = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "screened_ticker_count": screened_ticker_count,
        "profile_candidates": result.profile_candidates,
        "untagged_tickers": result.untagged_tickers,
    }
    with audit_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")
    return str(audit_path)


def sync_screened_ticker_themes(screener_tickers: Set[str]) -> ThemeSyncResult:
    """Daily non-LLM theme sync: profile warming + untagged surfacing.

    LLM classification of the surfaced untagged tickers happens in the weekday
    Claude Code audit routine (``.claude/routines/theme_tag_audit.md``), not here.
    """
    screened_tickers = normalize_tickers(screener_tickers)
    ticker_themes = load_ticker_themes()

    # Broader generic set (Singleton included): warm the committed profile
    # cache so the audit routine has company context for both first-time
    # classification and Singleton rescue.
    profile_candidates = identify_tickers_needing_classification(
        screened_tickers,
        ticker_themes,
    )
    if profile_candidates:
        try:
            ensure_company_profiles(profile_candidates)
        except Exception as exc:
            print(f"Warning: profile cache warming failed: {exc}")
    else:
        print("No screened tickers need profile warming")

    result = ThemeSyncResult(
        profile_candidates=profile_candidates,
        untagged_tickers=filter_untagged(screened_tickers, ticker_themes),
    )
    result.audit_report_path = write_sync_audit(result, screened_ticker_count=len(screened_tickers))

    print(
        "\nTheme sync summary: "
        f"{len(result.profile_candidates)} profile(s) warmed, "
        f"{len(result.untagged_tickers)} untagged awaiting routine"
    )
    print(f"Sync audit saved to {result.audit_report_path}")
    return result
