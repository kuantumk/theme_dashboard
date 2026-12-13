"""Table tabs read only a stock's first theme path.

A stock's first path is its main narrative; the rest are cross-listings that
only the Themes, Themes Tickers and Theme Viz tabs read. On VARS, Momentum,
Volume, SI, Trending, the other zone-map clusters and the daily report a
cross-listed stock must appear once, under its first path.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import src.stock_utils as su
from src.reporting import export_dashboard_data as ex
from src.themes.theme_registry import primary_paths

MAIN = 'Software & Internet / BPO & IT Services'
CROSS = 'Quantum Computing / Processing Hardware'
TAGS = {
    'IBM': [MAIN, CROSS],
    'ACN': [MAIN], 'EPAM': [MAIN],
    'IONQ': [CROSS], 'RGTI': [CROSS],
    'NONE': [],
}


class PrimaryPathsTests(unittest.TestCase):
    def test_primary_paths_keeps_the_first_path_only(self):
        self.assertEqual(
            {'IBM': [MAIN], 'ACN': [MAIN], 'EPAM': [MAIN],
             'IONQ': [CROSS], 'RGTI': [CROSS], 'NONE': []},
            primary_paths(TAGS))

    def test_screener_buckets_place_a_cross_listed_stock_once(self):
        with patch('src.themes.theme_registry.load_ticker_themes', return_value=TAGS):
            tags, buckets = ex._screener_theme_buckets(['IBM', 'ACN', 'IONQ'])
        holding = [theme for theme, tickers in buckets.items() if 'IBM' in tickers]
        self.assertEqual([MAIN], holding)
        self.assertEqual([MAIN], tags['IBM'])

    def test_si_export_passes_first_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'master').mkdir()
            su.save_df_to_parquet(pd.DataFrame([{'date': '2026-11-30', 'ticker': 'IBM'}]),
                                  root / 'master' / 'master_2026-11-30.parquet')
            si_file = root / 'si.json'
            si_file.write_text(json.dumps({'date': '2026-11-30', 'rows': [{'ticker': 'IBM'}]}),
                               encoding='utf-8')
            with patch('src.themes.theme_registry.load_ticker_themes', return_value=TAGS), \
                    patch.object(ex, '_build_si_snapshot', return_value=None) as build:
                ex.export_si({}, root=root, out_dir=root, si_file=si_file)
        self.assertEqual([MAIN], build.call_args.args[3]['IBM'])

    def test_etf_viz_reads_the_underlying_first_path(self):
        self.assertEqual([MAIN], ex.etf_leaves({'underlying': 'IBM'}, primary_paths(TAGS)))
        with patch('src.themes.theme_registry.load_ticker_themes', return_value=TAGS), \
                patch.object(ex, 'build_etf_viz_snapshot', return_value=None) as build:
            ex.export_etf_viz([], {}, '2026-11-30')
        self.assertEqual([MAIN], build.call_args.args[3]['IBM'])

    def test_daily_report_themes_count_a_stock_once(self):
        from src.themes import analyze_theme_strength as ats
        seen = []
        with patch.object(ats, 'load_ticker_themes', return_value=TAGS), \
                patch.object(ats, '_get_fundamentals_data', return_value={}), \
                patch.object(ats, 'calculate_theme_metrics',
                             side_effect=lambda theme, tickers, *a, **k: seen.append(
                                 (theme, set(tickers)))):
            ats.analyze_theme_strength(pd.DataFrame())
        holding = [theme for theme, tickers in seen if 'IBM' in tickers]
        self.assertEqual([MAIN], holding)


if __name__ == '__main__':
    unittest.main()
