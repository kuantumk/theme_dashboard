"""Shared helpers for loading and saving ticker theme mappings."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, Iterable, List, Mapping

from config.settings import TICKER_THEMES_FILE


ThemeMap = Dict[str, List[str]]


def normalize_theme_list(themes: Iterable[str] | None) -> List[str]:
    """Normalize a theme list while preserving order."""
    if themes is None:
        return []

    normalized: List[str] = []
    seen = set()
    for theme in themes:
        if theme is None:
            continue
        clean = str(theme).strip()
        if not clean or clean in seen:
            continue
        normalized.append(clean)
        seen.add(clean)
    return normalized


def normalize_theme_map(theme_map: Mapping[str, Iterable[str] | None]) -> ThemeMap:
    """Normalize ticker/theme mappings into a stable structure."""
    normalized: ThemeMap = {}
    for ticker, themes in theme_map.items():
        clean_ticker = str(ticker).strip().upper()
        if not clean_ticker:
            continue
        normalized[clean_ticker] = normalize_theme_list(themes)
    return normalized


def load_theme_map(path: Path) -> ThemeMap:
    """Load a theme mapping from disk if it exists."""
    if not path.exists():
        return {}

    with path.open(encoding="utf-8") as handle:
        raw = json.load(handle)

    if not isinstance(raw, dict):
        raise ValueError(f"Theme mapping at {path} must be a JSON object")

    return normalize_theme_map(raw)


def load_ticker_themes() -> ThemeMap:
    """Load the persisted ticker theme mapping."""
    return load_theme_map(TICKER_THEMES_FILE)


def save_ticker_themes(ticker_themes: Mapping[str, Iterable[str] | None]) -> None:
    """Persist ticker themes after normalization."""
    merged = normalize_theme_map(ticker_themes)
    TICKER_THEMES_FILE.parent.mkdir(parents=True, exist_ok=True)
    with TICKER_THEMES_FILE.open("w", encoding="utf-8") as handle:
        json.dump(merged, handle, indent=2, sort_keys=True)
        handle.write("\n")


def primary_paths(ticker_themes: Mapping[str, Iterable[str] | None]) -> ThemeMap:
    """Each ticker's first path only: its main narrative.

    The table tabs and the daily report list a stock once, under this path.
    The Themes and Themes Tickers tabs read every path instead.
    """
    return {t: list(paths)[:1] if paths else [] for t, paths in ticker_themes.items()}


def is_untagged(themes: Iterable[str] | None) -> bool:
    """True when a tag list still needs first-time classification.

    Untagged = no entry, an empty list, or ``Uncategorized``-only.
    ``Singleton``-only does NOT count: a Singleton is a deliberate terminal
    classification (no peer group), revisited by the audit routine's
    evidence-based rescue pass rather than re-classified mechanically.
    """
    normalized = normalize_theme_list(themes)
    if not normalized:
        return True
    return all(theme == "Uncategorized" for theme in normalized)


def filter_untagged(tickers: Iterable[str], ticker_themes: Mapping[str, Iterable[str] | None]) -> List[str]:
    """Return the sorted subset of ``tickers`` that is untagged per ``is_untagged``."""
    untagged = set()
    for ticker in tickers:
        clean = str(ticker).strip().upper()
        if clean and is_untagged(ticker_themes.get(clean)):
            untagged.add(clean)
    return sorted(untagged)
