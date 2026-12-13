"""Tests for the retag CLI (src/themes/retag.py)."""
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


SEVEN = [
    "AI / Software & Analytics",
    "Software & Internet / SaaS & Vertical",
    "Fintech & Crypto / Consumer Finance",
    "Oil & Gas / E&P",
    "Biotech / Oncology / General",
    "AI / Data Center / Cloud & Hyperscalers",
    "Fintech & Crypto / Payments",
]
A, B = SEVEN[0], SEVEN[1]


class RetagPathsTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        tmp = Path(self._tmp.name)
        self.themes_file = tmp / "ticker_themes.json"
        self.state_file = tmp / "theme_review_state.json"
        self.themes_file.write_text(json.dumps({"T": [A], "U": [A]}), encoding="utf-8")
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

    def _state(self) -> dict:
        return json.loads(self.state_file.read_text(encoding="utf-8"))

    def test_more_than_three_paths_are_kept(self) -> None:
        retag.main(["--ticker", "T", "--reason", "x", "--paths", *SEVEN,
                    "--reasons", "", *[f"r{i}" for i in range(1, 7)]])
        self.assertEqual(self._themes()["T"], SEVEN)

    def test_a_new_link_needs_a_reason(self) -> None:
        with self.assertRaises(SystemExit):
            retag.main(["--ticker", "T", "--reason", "x", "--paths", A, B])
        self.assertEqual(self._themes()["T"], [A])
        self.assertFalse(self.state_file.exists())

    def test_reasons_are_stored_per_link(self) -> None:
        retag.main(["--ticker", "T", "--reason", "x", "--paths", A, B,
                    "--reasons", "core", "stake in X"])
        links = self._state()["link_reasons"]["T"]
        self.assertEqual(links[B]["reason"], "stake in X")
        self.assertEqual(links[A]["reason"], "core")

    def test_kept_links_need_no_new_reason(self) -> None:
        retag.main(["--ticker", "T", "--reason", "x", "--paths", A, B,
                    "--reasons", "", "line Y"])
        self.assertEqual(self._themes()["T"], [A, B])
        links = self._state()["link_reasons"]["T"]
        self.assertNotIn(A, links)
        self.assertEqual(links[B]["reason"], "line Y")

    def test_dropping_a_path_drops_its_reason(self) -> None:
        retag.main(["--ticker", "T", "--reason", "x", "--paths", A, B,
                    "--reasons", "core", "line Y"])
        retag.main(["--ticker", "T", "--reason", "drop B", "--paths", A])
        self.assertEqual(self._themes()["T"], [A])
        self.assertEqual(set(self._state()["link_reasons"]["T"]), {A})

    def test_reasons_must_align_with_paths(self) -> None:
        with self.assertRaises(SystemExit):
            retag.main(["--ticker", "T", "--reason", "x", "--paths", A, B,
                        "--reasons", "only one"])
        self.assertEqual(self._themes()["T"], [A])

    def test_singleton_with_another_path_is_refused(self) -> None:
        with self.assertRaises(SystemExit):
            retag.main(["--ticker", "T", "--reason", "x", "--paths", A, "Singleton",
                        "--reasons", "", "y"])
        self.assertEqual(self._themes()["T"], [A])

    def _batch(self, entries) -> Path:
        f = Path(self._tmp.name) / "batch.json"
        f.write_text(json.dumps(entries), encoding="utf-8")
        return f

    def test_a_batch_with_one_invalid_path_writes_nothing(self) -> None:
        f = self._batch([
            {"ticker": "T", "paths": [A, B], "reasons": ["", "line"], "reason": "r"},
            {"ticker": "U", "paths": ["Not / A / Path"], "reasons": ["x"], "reason": "r"},
        ])
        with self.assertRaises(SystemExit):
            retag.main(["--batch", str(f)])
        self.assertEqual(self._themes(), {"T": [A], "U": [A]})
        self.assertFalse(self.state_file.exists())

    def test_a_batch_logs_one_manual_retag_per_entry(self) -> None:
        f = self._batch([
            {"ticker": "t", "paths": [A, B], "reasons": ["", "line"], "reason": "r1"},
            {"ticker": "NEW", "paths": [B], "reasons": ["core"], "reason": "r2"},
        ])
        retag.main(["--batch", str(f)])
        self.assertEqual(self._themes(), {"T": [A, B], "U": [A], "NEW": [B]})
        log = self._state()["manual_retags"]
        self.assertEqual([(e["ticker"], e["reason"]) for e in log],
                         [("T", "r1"), ("NEW", "r2")])

    def test_batch_and_ticker_together_are_refused(self) -> None:
        f = self._batch([])
        with self.assertRaises(SystemExit):
            retag.main(["--batch", str(f), "--ticker", "T", "--reason", "x", "--paths", A])


if __name__ == "__main__":
    unittest.main()
