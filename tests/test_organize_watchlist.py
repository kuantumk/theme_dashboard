"""Tests for tools/organize_watchlist.py (Themes watchlist and EMA flag list planner).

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
RED = ["NYSE:TE", "AMEX:SPY"]


def lists(watchlist=WATCHLIST, red=True):
    out = [
        {"id": ow.THEMES_ID, "name": "Themes", "type": "custom", "symbols": list(watchlist)},
        {"id": 11, "name": "Leaders", "type": "custom", "symbols": ["NASDAQ:OLD", "NASDAQ:ALAB"]},
        {"id": 12, "name": "Mid", "type": "custom", "symbols": []},
        # The color flags share the names; the MCP cannot write them, so they must never be targets.
        {"id": 99, "name": "Leaders", "type": "colored", "color": "green", "symbols": ["NASDAQ:ZZZ"]},
    ]
    if red:
        out.append({"id": 98, "name": "Focus", "type": "colored", "color": "red", "symbols": RED})
    return {"watchlists": out}


def fields(perf_w=None, emas=(None, None, None)):
    return {"Perf.W": perf_w, "EMA9": emas[0], "EMA21": emas[1], "EMA50": emas[2]}


# Every Themes ticker but red TE: ALAB stacked up, CRDO 9 > 21 under 50, LITE stacked down,
# COHR 9 < 21 over 50 (fits no rule), SOXL no EMAs, BTCUSD stacked up.
BATCH_RAW = {
    "NASDAQ:ALAB": fields(emas=(3, 2, 1)), "NASDAQ:CRDO": fields(emas=(3, 2, 4)),
    "NASDAQ:LITE": fields(emas=(1, 2, 3)), "NASDAQ:COHR": fields(emas=(1, 3, 2)),
    "AMEX:SOXL": fields(12.0), "CRYPTO:BTCUSD": fields(-3.0, (5, 4, 3)),
}
BATCH = ow.batch_rows(BATCH_RAW)


def row(symbol, close=50.0, volume=3e6, adr=2.5, perf_1m=25.0, perf_w=8.0, emas=(3, 2, 1)):
    return {"symbol": symbol, "close": close, "volume": volume, "ADR": adr, "Perf.1M": perf_1m, "Perf.W": perf_w,
            "EMA9": emas[0], "EMA21": emas[1], "EMA50": emas[2]}


class PlanTest(unittest.TestCase):
    def run_plan(self, screen=(), batch=BATCH, assign=None, watchlist=WATCHLIST):
        return ow.plan(lists(watchlist), ow.screen_rows(list(screen)), TAGS, TM, batch=batch, assign=assign)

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

    def test_asks_for_returns_and_emas_once_then_accepts_a_missing_answer(self):
        p = self.run_plan(batch={})
        self.assertEqual(p["status"], "need_batch")
        self.assertEqual(p["columns"], ["Perf.W", "EMA9", "EMA21", "EMA50"])
        # Red TE has a dashboard return and needs no EMAs, so it is not fetched.
        self.assertEqual(set(p["symbols"]), set(BATCH_RAW))
        # The crypto pair is outside the US screener, so a name screen cannot answer it.
        self.assertEqual(set(p["names"]), {"ALAB", "CRDO", "LITE", "COHR", "SOXL"})
        p = self.run_plan(batch=ow.batch_rows({s: fields() for s in BATCH_RAW}))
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
        self.assertEqual(p, {"status": "screen_columns_missing", "columns": ["adr_pct", "ema9", "ema21", "ema50"]})

    def test_flag_lists_follow_the_ema_rules_in_themes_order(self):
        p = self.run_plan()
        flags = p["flags"]
        self.assertEqual(flags["Leaders"], {"id": 11, "remove": ["NASDAQ:OLD"],
                                            "symbols": ["NASDAQ:ALAB", "CRYPTO:BTCUSD"]})
        self.assertEqual(flags["Mid"], {"id": 12, "remove": [], "symbols": ["NASDAQ:CRDO"]})
        # No custom Laggers list yet: the skill creates it.
        self.assertEqual(flags["Laggers"], {"id": None, "remove": [], "symbols": ["NASDAQ:LITE"]})
        self.assertEqual(p["red"], ["NYSE:TE"])
        self.assertEqual(p["unflagged"], ["NASDAQ:COHR"])
        self.assertEqual(p["no_ema"], ["AMEX:SOXL"])

    def test_screen_emas_spare_a_batch_call_for_new_tickers(self):
        p = self.run_plan(screen=[row("NASDAQ:NEWB", emas=(1, 2, 3))])
        self.assertEqual(p["flags"]["Laggers"]["symbols"], ["NASDAQ:NEWB", "NASDAQ:LITE"])

    def test_batch_reads_the_short_hand_written_form(self):
        short = {s: [f["Perf.W"], f["EMA9"], f["EMA21"], f["EMA50"]] for s, f in BATCH_RAW.items()}
        self.assertEqual(ow.batch_rows(short), BATCH)

    def test_ema_rules(self):
        self.assertEqual(ow.ema_flag(3, 2, 1), "Leaders")
        self.assertEqual(ow.ema_flag(3, 2, 4), "Mid")
        self.assertEqual(ow.ema_flag(3, 1, 2), "Mid")
        self.assertEqual(ow.ema_flag(1, 2, 3), "Laggers")
        self.assertIsNone(ow.ema_flag(1, 3, 2))
        self.assertIsNone(ow.ema_flag(2, 2, 1))

    def test_missing_themes_or_red_list_stops_the_plan(self):
        p = ow.plan(lists(red=False), [], TAGS, TM, batch=BATCH)
        self.assertEqual(p, {"status": "lists_missing", "lists": ["red"]})


class CliTest(unittest.TestCase):
    def test_exit_codes_and_raw_mcp_shapes(self):
        with TemporaryDirectory() as d:
            d = Path(d)
            (d / "lists.json").write_text(json.dumps(lists()))
            # The live run_screener shape: rows nested under data.
            (d / "screen.json").write_text(json.dumps({"success": True, "data": {"totalCount": 1, "rows": [row("NASDAQ:NEWB")]}}))
            (d / "tags.json").write_text(json.dumps(TAGS))
            (d / "tm.json").write_text(json.dumps(TM))
            base = ["--lists", str(d / "lists.json"), "--screen", str(d / "screen.json"),
                    "--tags", str(d / "tags.json"), "--theme-map", str(d / "tm.json"), "--out", str(d / "plan.json")]
            self.assertEqual(ow.main(base), 3)
            (d / "batch.json").write_text(json.dumps({"count": 6, "data": BATCH_RAW}))
            self.assertEqual(ow.main(base + ["--batch", str(d / "batch.json")]), 0)
            plan = json.loads((d / "plan.json").read_text())
            self.assertEqual(plan["added"][0]["symbol"], "NASDAQ:NEWB")
            self.assertEqual(plan["flags"]["Leaders"]["symbols"], ["NASDAQ:ALAB", "NASDAQ:NEWB", "CRYPTO:BTCUSD"])


if __name__ == "__main__":
    unittest.main()
