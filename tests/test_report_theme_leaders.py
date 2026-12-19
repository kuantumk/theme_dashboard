"""The report's sub-theme leaders follow the theme map's 5-session order."""

import unittest

from src.reporting.generate_daily_report import generate_theme_leaders_section

MAP = {
    'params': {'move_window': 5, 'min_dollar_vol': 5e6},
    'leaves': [
        {'name': 'Quantum Computing / Post-Quantum Cryptography', 'r5': 0.209, 'n': 8,
         'members': ['QNT', 'ARQQ', 'IONQ', 'LSCC']},
        {'name': 'AI / Data Center / Optics', 'r5': -0.012, 'n': 5,
         'members': ['O1', 'O2']},
    ],
}


class ThemeLeadersSectionTests(unittest.TestCase):
    def test_rows_follow_the_map_order_with_their_returns(self):
        text = generate_theme_leaders_section(MAP, {'QNT', 'IONQ'})
        rows = [r for r in text.splitlines() if r.startswith('| 1') or r.startswith('| 2')]
        self.assertIn('Post-Quantum Cryptography | +20.9% | 8 |', rows[0])
        self.assertIn('Optics | -1.2% | 5 |', rows[1])

    def test_leaders_are_the_top_three_and_unscreened_ones_are_starred(self):
        text = generate_theme_leaders_section(MAP, {'QNT', 'IONQ'})
        self.assertIn('| QNT, ARQQ*, IONQ |', text)
        self.assertNotIn('LSCC', text)

    def test_an_empty_map_says_so(self):
        self.assertIn('No sub-theme', generate_theme_leaders_section({'leaves': []}, set()))
        self.assertIn('No sub-theme', generate_theme_leaders_section(None, set()))


if __name__ == '__main__':
    unittest.main()
