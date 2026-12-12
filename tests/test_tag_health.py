"""Tests for src/themes/tag_health.py (leaf co-movement, liquidity, staleness)."""
import unittest

import numpy as np
import pandas as pd

from src.themes.tag_health import TagHealthParams, build_tag_health

SESSIONS = 120
P = TagHealthParams(
    corr_window=63, min_returns=40, liquid_dollar_vol=2e6, coverage_dollar_vol=10e6,
    misfit_corr=0.2, candidate_corr=0.6, candidates_per_leaf=5, untagged_limit=50,
    move_window=5, vol_window=21,
)
LAUNCH = "Space / Launch"
INFRA = "Space / Infrastructure"
ROBOTS = "Robotics / Service Robots"


def _frame(returns, index, volume=1_000_000.0):
    close = 20.0 * np.cumprod(1.0 + np.asarray(returns))
    return pd.DataFrame({"close": close, "volume": volume}, index=index)


def _market(seed=0, jump_last=0.0, bad_bar=False):
    """A, B, C share factor f; D is independent; E is untagged and follows f;
    R1, R2 follow factor g (a second leaf that also holds A); OLD stops early;
    N00-N39 are unrelated fillers. jump_last spreads that total jump over A-D's last 5 sessions only."""
    rng = np.random.default_rng(seed)
    index = pd.bdate_range("2026-06-01", periods=SESSIONS)
    f = rng.normal(0, 0.02, SESSIONS)
    g = rng.normal(0, 0.02, SESSIONS)

    def follow(factor):
        return factor + rng.normal(0, 0.008, SESSIONS)

    px = {
        "SPY": _frame(rng.normal(0, 0.01, SESSIONS), index, 5e7),
        "A": _frame(follow(f), index),
        "B": _frame(follow(f), index),
        "C": _frame(follow(f), index),
        "D": _frame(rng.normal(0, 0.02, SESSIONS), index),
        "E": _frame(follow(f), index),
        "R1": _frame(g + rng.normal(0, 0.008, SESSIONS), index),
        "R2": _frame(g + rng.normal(0, 0.008, SESSIONS), index),
        "I1": _frame(rng.normal(0, 0.02, SESSIONS), index),
        "I2": _frame(rng.normal(0, 0.02, SESSIONS), index),
        "OLD": _frame(rng.normal(0, 0.02, SESSIONS), index).iloc[:-7],
    }
    # Unrelated fillers, so the day's median stock reflects the market and not
    # the four tickers that share f (a real universe holds about 8,000).
    for i in range(40):
        px[f"N{i:02d}"] = _frame(rng.normal(0, 0.02, SESSIONS), index)
    if jump_last:
        for t in ("A", "B", "C", "D"):
            px[t] = _frame(_returns_with_jump(px[t]["close"], jump_last), index)
    if bad_bar:
        b = px["B"].copy()
        b.iloc[-30, b.columns.get_loc("close")] *= 17
        px["B"] = b
    return px


def _returns_with_jump(close, jump):
    r = close.pct_change().fillna(0.0).to_numpy().copy()
    r[-5:] += jump / 5
    return r


THEMES = {
    "A": [LAUNCH, ROBOTS], "B": [LAUNCH], "C": [LAUNCH], "D": [LAUNCH],
    "R1": [ROBOTS], "R2": [ROBOTS],
    "I1": [INFRA], "I2": [INFRA], "GONE": [INFRA],
    "OLD": ["Singleton"],
}


class TagHealthTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.out = build_tag_health(_market(), THEMES, P)

    def test_members_of_a_cohesive_leaf_correlate_and_an_unrelated_member_does_not(self):
        leaf = self.out["leaves"][LAUNCH]
        self.assertGreater(min(leaf["corr"][t] for t in "ABC"), 0.6)
        self.assertLess(abs(leaf["corr"]["D"]), 0.3)

    def test_a_leaf_with_two_members_with_data_has_no_correlation(self):
        leaf = self.out["leaves"][INFRA]
        self.assertEqual(
            (leaf["n"], leaf["n_with_data"], leaf["median_corr"], leaf["corr"]),
            (3, 2, None, {}),
        )

    def test_a_ticker_in_two_leaves_is_scored_in_each(self):
        self.assertIn("A", self.out["leaves"][LAUNCH]["corr"])
        self.assertIn("A", self.out["leaves"][ROBOTS]["corr"])

    def test_a_tagged_ticker_without_prices_is_absent_from_tickers(self):
        self.assertNotIn("GONE", self.out["tickers"])

    def test_stale_sessions_counts_spy_sessions_after_the_last_bar(self):
        self.assertEqual(self.out["tickers"]["OLD"]["stale_sessions"], 7)
        self.assertEqual(self.out["tickers"]["A"]["stale_sessions"], 0)

    def test_an_untagged_ticker_that_moves_with_the_leaf_is_a_candidate(self):
        out = self.out   # every synthetic ticker trades about $20M a day
        self.assertEqual(out["leaves"][LAUNCH]["candidates"][0][0], "E")
        self.assertIn("E", [t for t, _ in out["untagged_liquid"]])
        self.assertNotIn("SPY", [t for t, _ in out["untagged_liquid"]])

    def test_singleton_is_not_a_leaf(self):
        self.assertNotIn("Singleton", self.out["leaves"])

    def test_one_bad_bar_does_not_move_the_leaf_median(self):
        leaf = build_tag_health(_market(bad_bar=True), THEMES, P)["leaves"][LAUNCH]
        self.assertGreater(leaf["corr"]["A"], 0.6)
        self.assertGreater(leaf["corr"]["C"], 0.6)

    def test_vol21_prior_ends_before_the_move_window(self):
        base = build_tag_health(_market(), THEMES, P)["leaves"][LAUNCH]
        jumped = build_tag_health(_market(jump_last=0.5), THEMES, P)["leaves"][LAUNCH]
        self.assertAlmostEqual(jumped["vol21_prior"], base["vol21_prior"], places=6)
        self.assertGreater(jumped["r5_median"], base["r5_median"] + 0.3)
        self.assertGreater(jumped["move_z"], base["move_z"])


class MarketRemovedTests(unittest.TestCase):
    def test_a_stock_that_shares_only_the_market_move_is_not_a_member_match(self):
        # Every ticker carries a strong market factor m; A, B, C also share leaf
        # factor f. D carries only m. On raw returns D tracks the leaf closely.
        rng = np.random.default_rng(1)
        index = pd.bdate_range("2026-06-01", periods=SESSIONS)
        m = rng.normal(0, 0.03, SESSIONS)
        f = rng.normal(0, 0.015, SESSIONS)
        px = {"SPY": _frame(m * 0.5, index, 5e7)}
        for t in ("A", "B", "C"):
            px[t] = _frame(m + f + rng.normal(0, 0.005, SESSIONS), index)
        for t in ("D", "X1", "X2", "X3", "X4", "X5", "X6"):
            px[t] = _frame(m + rng.normal(0, 0.008, SESSIONS), index)
        themes = {"A": [LAUNCH], "B": [LAUNCH], "C": [LAUNCH], "D": [LAUNCH]}
        leaf = build_tag_health(px, themes, P)["leaves"][LAUNCH]
        self.assertLess(leaf["corr"]["D"], P.misfit_corr)
        self.assertGreater(min(leaf["corr"][t] for t in "ABC"), 0.6)
        self.assertNotIn("X1", [t for t, _ in leaf["candidates"]])


class ReviewFixTests(unittest.TestCase):
    def test_one_bad_bar_in_a_three_member_leaf_does_not_make_misfits(self):
        px = _market(bad_bar=True)
        themes = {"A": [LAUNCH], "B": [LAUNCH], "C": [LAUNCH]}
        leaf = build_tag_health(px, themes, P)["leaves"][LAUNCH]
        self.assertGreater(min(leaf["corr"].values()), 0.6)

    def test_index_tickers_are_neither_untagged_stocks_nor_candidates(self):
        px = _market()
        px["^GSPC"] = px["SPY"].assign(volume=5e9)
        px["QQQ"] = px["A"].assign(volume=5e9)   # tracks the leaf on purpose
        out = build_tag_health(px, THEMES, P)
        untagged = [t for t, _ in out["untagged_liquid"]]
        cands = [t for t, _ in out["leaves"][LAUNCH]["candidates"]]
        for index in ("^GSPC", "QQQ"):
            self.assertNotIn(index, untagged)
            self.assertNotIn(index, cands)

    def test_tagged_tickers_without_prices_are_listed(self):
        out = build_tag_health(_market(), THEMES, P)
        self.assertEqual(out["no_price_data"], ["GONE"])


if __name__ == "__main__":
    unittest.main()
