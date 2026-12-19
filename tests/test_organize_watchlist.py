"""Tests for tools/organize_watchlist.py (Themes watchlist planner).

The script is not a package module, so it is loaded via importlib from its file path.
"""
import importlib.util
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("organize_watchlist", ROOT / "tools" / "organize_watchlist.py")
ow = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ow)

INTERCONNECT = "AI / Data Center / Interconnect"
OPTICS = "AI / Data Center / Optics"
SOLAR = "Clean Energy / Solar / Modules"
TAGS = {
    "ALAB": [INTERCONNECT], "CRDO": [INTERCONNECT, OPTICS],
    "LITE": [OPTICS], "COHR": [OPTICS],
    "TE": [SOLAR],
    "NEWB": [OPTICS],
    "BTCUSD": [SOLAR],   # a US ticker that collides with a crypto pair's name
}


def theme_map(r5):
    return {"report_date": "2026-12-18",
            "stocks": {"fields": ["r5", "vol21"], "rows": {t: [v, 0.5] for t, v in r5.items()}}}


TM = theme_map({"ALAB": 0.30, "CRDO": 0.10, "LITE": 0.05, "COHR": -0.02, "TE": -0.30, "NEWB": 0.40})
WATCHLIST = [
    "###AI / DATA CENTER / OPTICS", "NASDAQ:LITE", "NASDAQ:COHR", "NASDAQ:ALAB",
    "###OLD SECTION", "AMEX:SOXL",
    "###CRYPTO ASSETS & ETFs", "CRYPTO:BTCUSD",
    "###CLEAN ENERGY / SOLAR / MODULES", "NYSE:TE", "NASDAQ:CRDO",
]
PERF = {"AMEX:SOXL": 12.0, "CRYPTO:BTCUSD": -3.0}


def row(symbol, close=50.0, volume=3e6, adr=2.5, perf_1m=25.0, perf_w=8.0):
    return {"symbol": symbol, "close": close, "volume": volume, "ADR": adr, "Perf.1M": perf_1m, "Perf.W": perf_w}


class PlanTest(unittest.TestCase):
    def run_plan(self, screen=(), perf=PERF, assign=None, watchlist=WATCHLIST):
        return ow.plan(list(watchlist), ow.screen_rows(list(screen)), TAGS, TM, perf=perf, assign=assign)

    def test_regroups_by_primary_tag_and_keeps_every_symbol(self):
        p = self.run_plan()
        self.assertEqual(p["status"], "ok")
        sections = {s["header"]: s["symbols"] for s in p["sections"]}
        # CRDO's first path is Interconnect, so it leaves the solar section it sat in.
        self.assertEqual(sections["###AI / DATA CENTER / INTERCONNECT"], ["NASDAQ:ALAB", "NASDAQ:CRDO"])
        self.assertEqual(sections["###AI / DATA CENTER / OPTICS"], ["NASDAQ:LITE", "NASDAQ:COHR"])
        kept = {s for s in WATCHLIST if not s.startswith("###")}
        self.assertTrue(kept <= set(p["symbols"]))

    def test_untagged_symbols_stay_in_their_current_section(self):
        sections = {s["header"]: s["symbols"] for s in self.run_plan()["sections"]}
        self.assertEqual(sections["###OLD SECTION"], ["AMEX:SOXL"])
        # The crypto pair must not inherit the US ticker BTCUSD's solar tag.
        self.assertEqual(sections["###CRYPTO ASSETS & ETFs"], ["CRYPTO:BTCUSD"])

    def test_sections_rank_by_median_return_of_tagged_members(self):
        headers = [s["header"] for s in self.run_plan()["sections"]]
        # Interconnect median 20%, SOXL 12%, optics 1.5%, crypto -3%, solar -30%.
        self.assertEqual(headers, [
            "###AI / DATA CENTER / INTERCONNECT", "###OLD SECTION", "###AI / DATA CENTER / OPTICS",
            "###CRYPTO ASSETS & ETFs", "###CLEAN ENERGY / SOLAR / MODULES",
        ])

    def test_symbols_follow_their_header_in_the_flat_list(self):
        p = self.run_plan()
        flat = p["symbols"]
        self.assertEqual(flat[:3], ["###AI / DATA CENTER / INTERCONNECT", "NASDAQ:ALAB", "NASDAQ:CRDO"])

    def test_screen_adds_only_rows_that_pass_every_filter(self):
        screen = [
            row("NASDAQ:NEWB"),                                  # $150M traded, ADR 5%, +25%: passes
            row("NASDAQ:THIN", volume=1e6),                      # $50M traded
            row("NASDAQ:CALM", adr=1.0),                         # ADR 2%
            row("NASDAQ:SLOW", perf_1m=19.9),                    # under 20%
            row("NASDAQ:ALAB"),                                  # already on the list
        ]
        p = self.run_plan(screen=screen)
        self.assertEqual([a["symbol"] for a in p["added"]], ["NASDAQ:NEWB"])
        sections = {s["header"]: s["symbols"] for s in p["sections"]}
        # NEWB's dashboard return (40%) sorts it first in its section.
        self.assertEqual(sections["###AI / DATA CENTER / OPTICS"][0], "NASDAQ:NEWB")

    def test_new_untagged_symbol_needs_a_section(self):
        p = self.run_plan(screen=[row("NYSE:MYST")])
        self.assertEqual(p, {"status": "unassigned", "symbols": ["NYSE:MYST"]})
        p = self.run_plan(screen=[row("NYSE:MYST")], assign={"NYSE:MYST": SOLAR})
        sections = {s["header"]: s["symbols"] for s in p["sections"]}
        self.assertEqual(sections["###CLEAN ENERGY / SOLAR / MODULES"], ["NYSE:TE", "NYSE:MYST"])

    def test_asks_for_perf_once_then_accepts_a_missing_answer(self):
        p = self.run_plan(perf={})
        self.assertEqual(p["status"], "need_perf")
        self.assertEqual(set(p["symbols"]), {"AMEX:SOXL", "CRYPTO:BTCUSD"})
        p = self.run_plan(perf={"AMEX:SOXL": None, "CRYPTO:BTCUSD": None})
        self.assertEqual(p["status"], "ok")
        # Sections with no return at all go last.
        self.assertEqual({s["header"] for s in p["sections"][-2:]}, {"###OLD SECTION", "###CRYPTO ASSETS & ETFs"})

    def test_empty_sections_lose_their_header(self):
        p = self.run_plan(watchlist=["###GONE"] + WATCHLIST)
        self.assertEqual(p["remove"], ["###GONE"])
        self.assertNotIn("###GONE", p["symbols"])

    def test_missing_screen_column_stops_the_plan(self):
        rows = [{"symbol": "NASDAQ:NEWB", "close": 50.0, "volume": 3e6, "Perf.1M": 25.0}]
        p = self.run_plan(screen=rows)
        self.assertEqual(p, {"status": "screen_columns_missing", "columns": ["adr_pct"]})


class CliTest(unittest.TestCase):
    def test_exit_codes_and_raw_mcp_shapes(self):
        with TemporaryDirectory() as d:
            d = Path(d)
            (d / "wl.json").write_text(json.dumps({"watchlist": {"id": 1, "symbols": WATCHLIST}}))
            (d / "screen.json").write_text(json.dumps({"totalCount": 1, "data": [row("NASDAQ:NEWB")]}))
            (d / "tags.json").write_text(json.dumps(TAGS))
            (d / "tm.json").write_text(json.dumps(TM))
            base = ["--watchlist", str(d / "wl.json"), "--screen", str(d / "screen.json"),
                    "--tags", str(d / "tags.json"), "--theme-map", str(d / "tm.json"), "--out", str(d / "plan.json")]
            self.assertEqual(ow.main(base), 3)
            (d / "perf.json").write_text(json.dumps({"count": 2, "data": {s: {"Perf.W": v} for s, v in PERF.items()}}))
            self.assertEqual(ow.main(base + ["--perf", str(d / "perf.json")]), 0)
            plan = json.loads((d / "plan.json").read_text())
            self.assertEqual(plan["added"][0]["symbol"], "NASDAQ:NEWB")


if __name__ == "__main__":
    unittest.main()
