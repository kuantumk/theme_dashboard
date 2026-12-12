"""Tests for src/themes/theme_map.py (the Themes tab's data)."""
import math
import unittest

import numpy as np
import pandas as pd

from src.themes.theme_map import ThemeMapParams, build_theme_map, build_theme_map_history

SESSIONS = 60
P = ThemeMapParams(min_dollar_vol=5e6, min_members=3, move_window=5, vol_window=21,
                   benchmark="^GSPC")
LAUNCH = "Space / Launch"
SATS = "Space / Satellites & Communication"
INFRA = "Space / Infrastructure"
INDEX = pd.bdate_range("2026-09-01", periods=SESSIONS)


def _frame(returns, volume=1_000_000.0, vars_=1.0, tightness=0.3, tight=True, index=INDEX):
    close = 20.0 * np.cumprod(1.0 + np.asarray(returns))
    return pd.DataFrame({"close": close, "volume": volume, "vars": vars_,
                         "tightness": tightness, "tight_range": tight}, index=index)


def _market(bad_last_bar=False):
    rng = np.random.default_rng(3)
    f = rng.normal(0, 0.02, SESSIONS)

    def follow():
        return f + rng.normal(0, 0.008, SESSIONS)

    px = {
        "SPY": _frame(rng.normal(0, 0.01, SESSIONS), 5e7),
        "^GSPC": _frame(rng.normal(0, 0.01, SESSIONS), 5e9),
        "A": _frame(follow(), vars_=2.0, tightness=0.2),
        "B": _frame(follow(), vars_=4.0, tightness=np.nan, tight=np.nan),
        "C": _frame(follow(), vars_=6.0, tightness=0.4, tight=False),
        "D": _frame(follow(), vars_=8.0, tightness=0.6),
        "E": _frame(follow()),
        "F": _frame(follow()),
        "THIN": _frame(follow(), volume=1_000.0),          # about $20K a day
        "OLD": _frame(follow()).iloc[:-3],                  # no bar on the session
        "I1": _frame(follow()),
        "I2": _frame(follow()),
    }
    if bad_last_bar:
        d = px["D"].copy()
        d.iloc[-1, d.columns.get_loc("close")] *= 17
        px["D"] = d
    return px


THEMES = {
    "A": [LAUNCH, SATS], "B": [LAUNCH], "C": [LAUNCH], "D": [LAUNCH],
    "E": [SATS], "F": [SATS], "THIN": [SATS], "OLD": [SATS],
    "I1": [INFRA], "I2": [INFRA], "GONE": [INFRA],
    "S1": ["Singleton"],
}
FUND = {"A": {"short_interest": 10.0}, "C": {"short_interest": 20.0},
        "D": {"short_interest": 30.0}, "E": {"short_interest": 5.0}}


def _leaf(out, name):
    return next(x for x in out["leaves"] if x["name"] == name)


def _stock(out, t):
    return dict(zip(out["stocks"]["fields"], out["stocks"]["rows"][t]))


def _r5(px, t, at=-1):
    c = px[t]["close"]
    return c.iloc[at] / c.iloc[at - 5] - 1


class ThemeMapTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.px = _market()
        cls.out = build_theme_map(cls.px, THEMES, FUND, P)

    def test_a_leaf_return_is_the_median_member_move(self):
        px = _market(bad_last_bar=True)
        leaf = _leaf(build_theme_map(px, THEMES, FUND, P), LAUNCH)
        self.assertAlmostEqual(leaf["r5"], np.median([_r5(px, t) for t in "ABCD"]), places=4)
        self.assertLess(leaf["r5"], 1.0)

    def test_leaf_volatility_is_the_basket_median_return_annualised(self):
        rets = pd.DataFrame({t: self.px[t]["close"].pct_change() for t in "ABCD"})
        expected = rets.iloc[-21:].median(axis=1).std() * math.sqrt(252)
        self.assertAlmostEqual(_leaf(self.out, LAUNCH)["vol21"], round(expected, 4), places=4)

    def test_an_l1_counts_a_ticker_in_two_of_its_leaves_once(self):
        space = next(x for x in self.out["l1s"] if x["name"] == "Space")
        # A, B, C, D, E, F, plus I1 and I2: their leaf is too small to list,
        # but they are still Space stocks.
        self.assertEqual(space["n"], 8)
        self.assertEqual(space["members"].count("A"), 1)
        self.assertIn("I1", space["members"])

    def test_illiquid_and_stale_stocks_do_not_count(self):
        self.assertNotIn("THIN", self.out["stocks"]["rows"])
        self.assertNotIn("OLD", self.out["stocks"]["rows"])
        self.assertEqual(_leaf(self.out, SATS)["n"], 3)

    def test_a_theme_under_min_members_is_left_out(self):
        self.assertNotIn(INFRA, [x["name"] for x in self.out["leaves"]])

    def test_averages_skip_missing_values_and_never_read_nan_as_tight(self):
        leaf = _leaf(self.out, LAUNCH)
        self.assertEqual(leaf["n_short"], 3)
        self.assertAlmostEqual(leaf["short"], 20.0, places=4)
        self.assertAlmostEqual(leaf["tightness"], np.mean([0.2, 0.4, 0.6]), places=4)
        self.assertEqual(leaf["n_tight"], 2)               # A and D; B is NaN, C is False
        self.assertAlmostEqual(leaf["vars"], 5.0, places=4)
        self.assertIsNone(_stock(self.out, "B")["short"])
        self.assertIsNone(_stock(self.out, "B")["tightness"])

    def test_index_tickers_are_never_stocks_and_the_benchmark_is_spx(self):
        self.assertNotIn("^GSPC", self.out["stocks"]["rows"])
        self.assertNotIn("SPY", self.out["stocks"]["rows"])
        self.assertEqual(self.out["benchmark"]["ticker"], "^GSPC")
        self.assertEqual(self.out["benchmark"]["label"], "SPX")
        self.assertAlmostEqual(self.out["benchmark"]["r5"], round(_r5(self.px, "^GSPC"), 4), places=4)
        self.assertIsNotNone(self.out["benchmark"]["vol21"])

    def test_stocks_are_rows_under_one_field_list(self):
        # 37 MB of history with a key per value on 2026-12-10; rows keep it small.
        self.assertEqual(self.out["stocks"]["fields"],
                         ["r5", "vol21", "vars", "short", "tightness", "tight"])
        self.assertAlmostEqual(_stock(self.out, "A")["r5"], round(_r5(self.px, "A"), 4), places=4)
        self.assertIs(_stock(self.out, "A")["tight"], True)

    def test_singleton_is_not_a_theme(self):
        self.assertNotIn("Singleton", [x["name"] for x in self.out["l1s"]])
        self.assertNotIn("Singleton", [x["name"] for x in self.out["leaves"]])

    def test_a_back_dated_session_reads_only_its_own_bars(self):
        s = INDEX[-10]
        cut = {t: df.loc[:s] for t, df in self.px.items()}
        self.assertEqual(build_theme_map(cut, THEMES, {}, P),
                         build_theme_map(self.px, THEMES, {}, P, session=s))

    def test_short_interest_reaches_the_newest_session_only(self):
        hist = build_theme_map_history(self.px, THEMES, FUND, P, days=30)
        self.assertIsNotNone(_leaf(hist[0], LAUNCH)["short"])
        for snap in hist[1:]:
            self.assertTrue(all(x["short"] is None for x in snap["leaves"] + snap["l1s"]))
            self.assertTrue(all(_stock(snap, t)["short"] is None for t in snap["stocks"]["rows"]))

    def test_history_is_newest_first_and_inside_the_window(self):
        hist = build_theme_map_history(self.px, THEMES, FUND, P, days=30)
        dates = [h["report_date"] for h in hist]
        self.assertEqual(dates, sorted(dates, reverse=True))
        self.assertEqual(dates[0], INDEX[-1].strftime("%Y-%m-%d"))
        self.assertLessEqual((pd.Timestamp(dates[0]) - pd.Timestamp(dates[-1])).days, 30)
        self.assertEqual(hist[0], build_theme_map(self.px, THEMES, FUND, P))

    def test_stock_rows_round_volatility_vars_and_tightness_to_two_places(self):
        # The history ran over its 20 MB budget with four places on these;
        # the tab prints them to two places or as a whole percent.
        f = self.out["stocks"]["fields"]
        for row in self.out["stocks"]["rows"].values():
            for field in ("vol21", "vars", "tightness"):
                v = row[f.index(field)]
                if v is not None:
                    self.assertEqual(v, round(v, 2), field)

    def test_a_theme_market_cap_is_shares_times_the_session_close(self):
        # D has no share count, so it adds nothing and is not counted.
        shares = {"A": 1e6, "B": 2e6, "C": 3e6}
        for at, snap in ((-1, build_theme_map(self.px, THEMES, {}, P, shares=shares)),
                         (-10, build_theme_map(self.px, THEMES, {}, P, shares=shares, session=INDEX[-10]))):
            leaf = _leaf(snap, LAUNCH)
            want = sum(n * self.px[t]["close"].iloc[at] for t, n in shares.items())
            self.assertAlmostEqual(leaf["mcap"], want, delta=1)
            self.assertEqual(leaf["n_mcap"], 3)

    def test_a_theme_with_no_share_counts_has_no_market_cap(self):
        leaf = _leaf(self.out, LAUNCH)
        self.assertIsNone(leaf["mcap"])
        self.assertEqual(leaf["n_mcap"], 0)


if __name__ == "__main__":
    unittest.main()
