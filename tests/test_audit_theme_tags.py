"""Tests for tools/audit_theme_tags.py (mechanical tag audit).

The script is not a package module, so it is loaded via importlib from its
file path. main() is exercised with explicit --themes-file/--union-file
overrides against temp files; the taxonomy is the real repo taxonomy.
"""
import importlib.util
import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]


def _load_audit_module():
    spec = importlib.util.spec_from_file_location(
        "audit_theme_tags", ROOT / "tools" / "audit_theme_tags.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


audit = _load_audit_module()


def _write_union(path: Path, date: str, tickers) -> None:
    path.write_text(json.dumps({"date": date, "tickers": tickers}), encoding="utf-8")


class LoadScreenedUnionTests(unittest.TestCase):
    def test_normalizes_and_sorts_tickers(self) -> None:
        with TemporaryDirectory() as tmp:
            union = Path(tmp) / "screened_union.json"
            _write_union(union, "2026-01-02", ["nvda", "", " TSLA ", "NVDA"])
            date, tickers = audit.load_screened_union(union)
        self.assertEqual(date, "2026-01-02")
        self.assertEqual(tickers, ["NVDA", "TSLA"])

    def test_empty_union_yields_no_findings(self) -> None:
        with TemporaryDirectory() as tmp:
            union = Path(tmp) / "screened_union.json"
            _write_union(union, "2026-01-02", [])
            _, tickers = audit.load_screened_union(union)
            self.assertEqual(tickers, [])
            self.assertEqual(audit.check_untagged_screened({}, []), [])


class CheckUntaggedScreenedTests(unittest.TestCase):
    def test_flags_missing_and_uncategorized_only_not_singleton(self) -> None:
        themes = {
            "UNC": ["Uncategorized"],
            "SGL": ["Singleton"],
            "CAN": ["Space / Launch"],
        }
        union = ["UNC", "SGL", "CAN", "NEW"]
        self.assertEqual(audit.check_untagged_screened(themes, union), ["NEW", "UNC"])


class MainExitCodeTests(unittest.TestCase):
    def _run_main(self, themes: dict, union_tickers) -> tuple[int, str]:
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            themes_file = tmp_path / "ticker_themes.json"
            themes_file.write_text(json.dumps(themes), encoding="utf-8")
            union_file = tmp_path / "screened_union.json"
            _write_union(union_file, "2026-01-02", union_tickers)

            buffer = io.StringIO()
            with redirect_stdout(buffer):
                code = audit.main(
                    [
                        "--themes-file",
                        str(themes_file),
                        "--union-file",
                        str(union_file),
                    ]
                )
        return code, buffer.getvalue()

    def test_untagged_alone_exits_zero(self) -> None:
        code, output = self._run_main(
            {"SGL": ["Singleton"], "CAN": ["Space / Launch"]},
            ["NEW", "CAN", "SGL"],
        )
        self.assertEqual(code, 0)
        self.assertIn("[UNTAGGED] Screened tickers awaiting classification: 1", output)
        self.assertIn("NEW", output)

    def test_bug_still_exits_one(self) -> None:
        # Bare-L1 path for an L1 with children (Space) is a [BUG].
        code, output = self._run_main(
            {"BARE": ["Space"], "CAN": ["Space / Launch"]},
            ["CAN"],
        )
        self.assertEqual(code, 1)
        self.assertIn("[BUG]", output)

    def test_missing_union_file_skips_check_and_exits_zero(self) -> None:
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            themes_file = tmp_path / "ticker_themes.json"
            themes_file.write_text(
                json.dumps({"CAN": ["Space / Launch"]}), encoding="utf-8"
            )

            buffer = io.StringIO()
            with redirect_stdout(buffer):
                code = audit.main(
                    [
                        "--themes-file",
                        str(themes_file),
                        "--union-file",
                        str(tmp_path / "nonexistent.json"),
                    ]
                )

        self.assertEqual(code, 0)
        self.assertIn("No screened_union.json found", buffer.getvalue())


PARAMS = {"max_leaf_members": 30, "dead_sessions": 20, "misfit_corr": 0.2}


def _health(day=None, **overrides):
    payload = {
        "date": (day or date.today()).isoformat(),
        "params": dict(PARAMS),
        "tickers": {"OLD": {"stale_sessions": 25}, "NEW": {"stale_sessions": 0},
                    "A": {"stale_sessions": 0}, "D": {"stale_sessions": 0}},
        "no_price_data": ["GONE"],
        "leaves": {
            "Space / Launch": {"n": 31, "n_liquid": 20, "corr": {"A": 0.7, "D": 0.05},
                               "candidates": [["E", 0.74]]},
            "Space / Infrastructure": {"n": 5, "n_liquid": 2, "corr": {}, "candidates": []},
            "Robotics / Service Robots": {"n": 5, "n_liquid": 3, "corr": {"A": 0.9},
                                          "candidates": []},
        },
    }
    payload.update(overrides)
    return payload


class TagHealthCheckTests(unittest.TestCase):
    def test_generalist_paths_are_flagged(self) -> None:
        themes = {"X": ["Cybersecurity / Generalist", "AI / Software & Analytics"],
                  "Y": ["Space / Launch"]}
        self.assertEqual(audit.check_generalist(themes), [("X", "Cybersecurity / Generalist")])

    def test_a_leaf_over_the_cap_or_under_three_liquid_is_flagged(self) -> None:
        self.assertEqual(sorted(audit.check_leaf_size(_health())),
                         [("Space / Infrastructure", 5, 2), ("Space / Launch", 31, 20)])

    def test_dead_lists_absent_and_stale_tickers_but_not_ones_tagged_after_the_export(self) -> None:
        themes = {"GONE": ["Space / Launch"], "OLD": ["Space / Launch"], "NEW": ["Space / Launch"],
                  "LATE": ["Space / Launch"]}
        self.assertEqual(sorted(audit.check_dead(themes, _health()), key=str),
                         [("GONE", None), ("OLD", 25)])

    def test_cohesion_splits_misfits_and_candidates(self) -> None:
        misfits, candidates = audit.check_cohesion(_health())
        self.assertEqual(misfits, [("Space / Launch", "D", 0.05)])
        self.assertEqual(candidates, [("Space / Launch", "E", 0.74)])


class TagHealthMainTests(unittest.TestCase):
    def _run(self, themes, health) -> tuple[int, str]:
        with TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            themes_file = tmp_path / "ticker_themes.json"
            themes_file.write_text(json.dumps(themes), encoding="utf-8")
            union_file = tmp_path / "screened_union.json"
            _write_union(union_file, "2026-01-02", [])
            health_file = tmp_path / "tag_health.json"
            if health is not None:
                health_file.write_text(json.dumps(health), encoding="utf-8")
            buffer = io.StringIO()
            with redirect_stdout(buffer):
                code = audit.main(["--themes-file", str(themes_file), "--union-file",
                                   str(union_file), "--health-file", str(health_file)])
        return code, buffer.getvalue()

    THEMES = {"X": ["Cybersecurity / Generalist"], "GONE": ["Space / Launch"],
              "OLD": ["Space / Launch"]}

    def test_a_fresh_health_file_reports_every_check_and_exits_zero(self) -> None:
        code, out = self._run(self.THEMES, _health())
        self.assertEqual(code, 0)
        for tag in ("[GENERALIST]", "[SIZE]", "[DEAD]", "[COHESION]"):
            self.assertIn(tag, out)

    def test_a_stale_health_file_skips_the_data_checks_and_exits_zero(self) -> None:
        code, out = self._run(self.THEMES, _health(day=date.today() - timedelta(days=10)))
        self.assertEqual(code, 0)
        self.assertIn("tag_health.json is 10 days old", out)
        self.assertIn("[GENERALIST]", out)
        self.assertNotIn("[SIZE]", out)

    def test_a_missing_health_file_skips_the_data_checks_and_exits_zero(self) -> None:
        code, out = self._run(self.THEMES, None)
        self.assertEqual(code, 0)
        self.assertIn("No tag_health.json found", out)
        self.assertNotIn("[DEAD]", out)


if __name__ == "__main__":
    unittest.main()
