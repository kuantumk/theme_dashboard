"""The Themes Tickers tab: ranked leaves that load collapsed."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HTML = (ROOT / "docs" / "index.html").read_text(encoding="utf-8")
APP = (ROOT / "docs" / "app.js").read_text(encoding="utf-8")
CSS = re.sub(r"/\*.*?\*/", "", (ROOT / "docs" / "style.css").read_text(encoding="utf-8"), flags=re.DOTALL)


def css_rule(selector):
    m = re.search(r"(?:^|\})\s*" + re.escape(selector) + r"\s*\{([^}]*)\}", CSS)
    return m.group(1) if m else ""


class ThemesTickersTests(unittest.TestCase):
    def test_the_tab_is_labelled_themes_tickers(self):
        self.assertRegex(HTML, r'data-tab="themes"[^>]*>Themes Tickers<')

    def test_leaves_render_collapsed_unless_opened(self):
        self.assertIn("radarOpenLeaves", APP)
        self.assertRegex(APP, r"radar-leaf\$\{radarOpenLeaves\.has\(")
        self.assertIn("display: none", css_rule(".radar-leaf:not(.open) .radar-stocks-wrap"))

    def test_the_expand_button_sits_after_the_dates_and_toggles_every_leaf(self):
        bar = HTML.split('id="time-travel-bar"')[1].split('id="themes-container"')[0]
        self.assertLess(bar.index('id="time-travel-dates"'), bar.index('id="themes-expand-btn"'))
        self.assertLess(bar.index('id="themes-expand-btn"'), bar.index('class="tt-filters"'))
        self.assertIn("function setAllRadarLeaves", APP)

    def test_arrow_keys_skip_tickers_in_collapsed_leaves(self):
        body = APP.split("function nextVisibleIndex")[1].split("\n  }\n")[0]
        self.assertIn("offsetParent", body)


if __name__ == "__main__":
    unittest.main()
