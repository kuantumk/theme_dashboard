"""The Themes tab: the theme map, its list, and its session bar."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
APP = (ROOT / "docs" / "app.js").read_text(encoding="utf-8")
TAB_BAR = HTML.split('class="tab-bar"')[1].split("</div>")[0]
BLOCK = HTML.split('id="content-thememap"')[1].split('<div class="tab-content"')[0] \
    if 'id="content-thememap"' in HTML else ""


class ThemeMapTabTests(unittest.TestCase):
    def test_the_themes_tab_sits_before_themes_tickers(self):
        order = re.findall(r'data-tab="([^"]+)"', TAB_BAR)
        self.assertIn("thememap", order)
        self.assertEqual(order.index("thememap") + 1, order.index("themes"))
        self.assertRegex(HTML, r'data-tab="thememap"[^>]*>Themes<')

    def test_the_list_pane_has_level_search_and_sort(self):
        for id_ in ("thememap-level", "thememap-search", "thememap-sort", "thememap-list"):
            self.assertIn(f'id="{id_}"', BLOCK)
        self.assertIn('data-level="l1s"', BLOCK)
        self.assertIn('data-level="leaves"', BLOCK)
        self.assertIn('placeholder="Search themes"', BLOCK)
        for value, label in (("r5", "Top performers"), ("short", "Short interest"),
                             ("vars", "VARS"), ("tightness", "Tightness")):
            self.assertRegex(BLOCK, rf'<option value="{value}"[^>]*>{label}<')

    def test_tightness_sorts_tightest_first_and_the_rest_highest_first(self):
        self.assertRegex(APP, r"tightness:\s*\{[^}]*ascending:\s*true")
        for key in ("r5", "short", "vars"):
            self.assertRegex(APP, rf"\b{key}:\s*\{{[^}}]*ascending:\s*false")

    def test_a_missing_file_says_when_data_arrives(self):
        self.assertIn("Theme map data arrives with the next daily run", APP)

    def test_the_chart_pane_holds_only_the_map(self):
        # The map is the tab: no stock chart may take its place.
        right = BLOCK.split('id="thememap-right"')[1]
        self.assertIn('id="thememap-map"', right)
        self.assertNotIn("chart-area", right)
        self.assertNotIn("showThemeMapChart", APP)

    def test_opening_a_theme_row_closes_the_one_open_before(self):
        # One row at a time, so the list does not grow with every click.
        self.assertRegex(APP, r"themeMapState\s*=\s*\{[^}]*\bopen:\s*null")
        self.assertNotIn("themeMapState.open.add", APP)
        self.assertRegex(_fn("initThemeMap"),
                         r"themeMapState\.open\s*=\s*themeMapState\.open\s*===\s*name\s*\?\s*null\s*:\s*name")

    def test_member_tickers_are_not_chart_links(self):
        # A .tn-link opens a chart and takes the arrow keys.
        self.assertNotIn("tn-link", _fn("themeMapMembers"))

    def test_a_dot_is_sized_by_its_stock_count_on_a_fixed_scale(self):
        # Measured on the external map (2026-11-30): radius = 0.6 + 0.6 * sqrt(stocks),
        # in pixels, not scaled to the largest theme.
        self.assertRegex(APP, r"TM_R_BASE\s*=\s*0\.6;")
        self.assertRegex(APP, r"TM_R_PER_ROOT\s*=\s*0\.6;")
        self.assertRegex(APP, r"Math\.sqrt\(t\.n\)")
        self.assertNotIn("mcap", APP)

    def test_the_theme_map_has_a_session_bar_and_a_tabs_entry(self):
        self.assertIn('id="thememap-tt-dates"', BLOCK)
        self.assertRegex(APP, r"id:\s*'thememap'[^}]*historyUrl:\s*THEME_MAP_HISTORY_URL")

    def test_a_back_dated_row_prints_a_dash_for_short_interest(self):
        self.assertRegex(APP, r"short\s*==\s*null\s*\?\s*'—'")

    def test_stocks_are_read_by_field_name_from_the_rows(self):
        # theme_map.json carries stocks as {"fields": [...], "rows": {...}}.
        self.assertIn("stocks.fields", APP)
        self.assertIn("stocks.rows", APP)


def _fn(name):
    body = APP.split(f"function {name}(")[1]
    return body.split("\n  }\n")[0]


class ReviewFixTests(unittest.TestCase):
    def test_a_session_still_loading_clears_the_theme_map(self):
        self.assertIn("cfg.onLoading", _fn("showSession"))
        self.assertRegex(APP, r"id:\s*'thememap'[^}]*onLoading:")

    def test_a_drag_ends_when_the_button_is_no_longer_held(self):
        self.assertRegex(_fn("initTabBarDrag"), r"e\.buttons\s*&\s*1")

    def test_legends_name_the_radar_tab_themes_tickers(self):
        legends = (ROOT / "docs" / "legends.js").read_text(encoding="utf-8")
        self.assertNotRegex(legends, r"the Themes tab\b|'Themes tab|Themes tab —|Themes tab:")


if __name__ == "__main__":
    unittest.main()
