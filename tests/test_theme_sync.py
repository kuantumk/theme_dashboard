import json
import unittest
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch

import src.themes.tag_new_tickers as tagger
from src.themes.tag_new_tickers import ThemeSyncResult, write_sync_audit
from src.themes.theme_registry import filter_untagged, is_untagged


class SyncAuditTests(unittest.TestCase):
    def test_sync_audit_includes_untagged_and_profile_candidates(self) -> None:
        result = ThemeSyncResult(
            profile_candidates=["AIM", "SGL"],
            untagged_tickers=["AIM"],
        )

        with TemporaryDirectory() as tmp_dir, patch.object(tagger, "LOG_DIR", Path(tmp_dir)):
            audit_path = write_sync_audit(result, screened_ticker_count=2)
            payload = json.loads(Path(audit_path).read_text(encoding="utf-8"))

        self.assertEqual(payload["untagged_tickers"], ["AIM"])
        self.assertEqual(payload["profile_candidates"], ["AIM", "SGL"])
        self.assertEqual(payload["screened_ticker_count"], 2)


class UntaggedPredicateTests(unittest.TestCase):
    """The shared untagged definition (theme_registry.is_untagged) drives both
    the daily report's 'awaiting audit' list and the audit script's [UNTAGGED]
    check — Singleton-only is a deliberate classification and never counts."""

    def test_missing_empty_and_uncategorized_only_are_untagged(self) -> None:
        self.assertTrue(is_untagged(None))
        self.assertTrue(is_untagged([]))
        self.assertTrue(is_untagged(["Uncategorized"]))

    def test_singleton_only_is_not_untagged(self) -> None:
        self.assertFalse(is_untagged(["Singleton"]))

    def test_canonical_and_mixed_are_not_untagged(self) -> None:
        self.assertFalse(is_untagged(["Space / Launch"]))
        self.assertFalse(is_untagged(["Uncategorized", "Space / Launch"]))

    def test_filter_untagged_sorts_and_normalizes(self) -> None:
        themes = {"AAA": ["Uncategorized"], "BBB": ["Singleton"], "CCC": ["Space / Launch"]}
        self.assertEqual(filter_untagged(["ccc", "bbb", "aaa", "ddd"], themes), ["AAA", "DDD"])


class SlimmedSyncTests(unittest.TestCase):
    def test_sync_surfaces_untagged_without_writing_tags(self) -> None:
        store = {
            "OLD": ["AI / Data Center / Memory"],
            "UNC": ["Uncategorized"],
            "SGL": ["Singleton"],
        }
        warmed = []

        with patch.object(tagger, "load_ticker_themes", side_effect=lambda: {k: list(v) for k, v in store.items()}),              patch.object(tagger, "ensure_company_profiles", side_effect=lambda t: warmed.extend(t) or {}),              patch("src.themes.theme_registry.save_ticker_themes") as save,              patch.object(tagger, "write_sync_audit", return_value="unused.json"):
            result = tagger.sync_screened_ticker_themes({"OLD", "UNC", "SGL", "NEW"})

        # Untagged worklist: missing entry + Uncategorized-only; Singleton-only excluded.
        self.assertEqual(result.untagged_tickers, ["NEW", "UNC"])
        # Profile cache warmed for the broader generic set (Singleton included).
        self.assertEqual(sorted(warmed), ["NEW", "SGL", "UNC"])
        # The retag CLI is the only write path for tags.
        save.assert_not_called()


if __name__ == "__main__":
    unittest.main()
