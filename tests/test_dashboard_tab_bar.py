"""The tab bar hides its scrollbar and scrolls by mouse drag instead."""
import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CSS = re.sub(r"/\*.*?\*/", "", (ROOT / "docs" / "style.css").read_text(encoding="utf-8"), flags=re.DOTALL)
APP = (ROOT / "docs" / "app.js").read_text(encoding="utf-8")


def css_rule(selector):
    """The declarations of the first rule whose selector is exactly `selector`."""
    m = re.search(r"(?:^|\})\s*" + re.escape(selector) + r"\s*\{([^}]*)\}", CSS)
    return m.group(1) if m else ""


class TabBarTests(unittest.TestCase):
    def test_the_tab_bar_hides_its_scrollbar_but_still_scrolls(self):
        rule = css_rule(".tab-bar")
        self.assertIn("overflow-x: auto", rule)
        self.assertIn("scrollbar-width: none", rule)
        self.assertIn("display: none", css_rule(".tab-bar::-webkit-scrollbar"))

    def test_a_mouse_drag_scrolls_the_bar_and_swallows_the_click(self):
        self.assertIn("function initTabBarDrag", APP)
        self.assertRegex(APP, r"TAB_DRAG_THRESHOLD_PX\s*=\s*5")
        self.assertRegex(APP, r"pointerType\s*!==\s*'mouse'")
        self.assertRegex(APP, r"addEventListener\('click',[^)]*\{\s*capture:\s*true")
        self.assertIn("initTabBarDrag()", APP)


if __name__ == "__main__":
    unittest.main()
