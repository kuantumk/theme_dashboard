"""Tests for the retag CLI's --remove flag (src/themes/retag.py)."""
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from src.themes import retag


class RetagRemoveTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.themes_file = tmp / "ticker_themes.json"
        self.state_file = tmp / "theme_review_state.json"
        self.themes_file.write_text(
            json.dumps({"OLD": ["Space / Launch"], "KEEP": ["Space / Launch"]}),
            encoding="utf-8",
        )
        patches = [
            mock.patch("src.themes.theme_registry.TICKER_THEMES_FILE", self.themes_file),
            mock.patch("src.themes.retag.THEME_REVIEW_STATE_FILE", self.state_file),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        self.addCleanup(self._tmp.cleanup)

    def _themes(self) -> dict:
        return json.loads(self.themes_file.read_text(encoding="utf-8"))

    def test_remove_deletes_the_entry_and_logs_it(self) -> None:
        retag.main(["--ticker", "old", "--reason", "Delisted 2026-11", "--remove"])
        self.assertEqual(self._themes(), {"KEEP": ["Space / Launch"]})
        entry = json.loads(self.state_file.read_text(encoding="utf-8"))["manual_retags"][-1]
        self.assertEqual(
            (entry["ticker"], entry["old_paths"], entry["new_paths"]),
            ("OLD", ["Space / Launch"], []),
        )

    def test_remove_of_an_unknown_ticker_exits_without_writing(self) -> None:
        with self.assertRaises(SystemExit):
            retag.main(["--ticker", "NOPE", "--reason", "x", "--remove"])
        self.assertFalse(self.state_file.exists())
        self.assertEqual(set(self._themes()), {"OLD", "KEEP"})

    def test_paths_and_remove_together_are_refused(self) -> None:
        with self.assertRaises(SystemExit):
            retag.main(["--ticker", "OLD", "--reason", "x", "--remove",
                        "--paths", "Space / Launch"])
        self.assertEqual(set(self._themes()), {"OLD", "KEEP"})


if __name__ == "__main__":
    unittest.main()
