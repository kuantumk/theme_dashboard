"""Theme Viz: members of the top leaves, read UNCAPPED. With a theme map the
top leaves are the first by 5-session return (the Themes Tickers order);
without one (market_history's call) they are the radar's.

radar_history.json caps chips at `radar.tickers_per_leaf` (10). The map must
still see every member of a top leaf, or a back-dated session would show
fewer names than the newest one.
"""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

import src.stock_utils as su
from src.reporting import export_dashboard_data as ex

DATE = '2026-10-08'
OLDER = '2026-10-07'
CYBER = [f'T{i:02d}' for i in range(1, 13)]           # 12 members, one leaf
OPTICS = ['O1', 'O2', 'O3']
THEMES = {t: ['Cybersecurity / Network'] for t in CYBER}
THEMES.update({t: ['AI / Data Center / Optics'] for t in OPTICS})
THEMES['O1'] = ['AI / Data Center / Optics', 'Cybersecurity / Network']   # dual-tagged


def _master(date_str):
    rows = []
    for i, t in enumerate(CYBER + OPTICS):
        rows.append({
            'date': date_str, 'ticker': t, 'close': 100.0, 'high': 101.0, 'low': 98.0,
            'volume': 2_000_000, 'vol_sma50': 2_000_000,
            'ema10': 101.0, 'ema20': 99.0, 'ema20_w': 95.0, 'sma50_full': 90.0,
            'atr14': 2.0, 'avg_dollar_vol': 150e6, 'adr_pct': 0.05,
            'vars': 8.0 - 0.1 * i, 'vars_20ema': 7.0, 'rs_sts_pct': 95.0 - i,
            'rela_perf_1mo_rank': 50, 'tight_range': False, 'tight_len': 0,
            'tightness': 0.5, 'tight_pctile': 50.0, 'tight_gate': None,
        })
    return pd.DataFrame(rows)


class RadarZoneMapTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.root = Path(self._tmp.name)
        (self.root / 'master').mkdir()
        for d in (DATE, OLDER):
            su.save_df_to_parquet(_master(d), self.root / 'master' / f'master_{d}.parquet')
        self.master_file = self.root / 'master' / f'master_{DATE}.parquet'
        for p in (
            patch('src.themes.l1_score.load_ticker_themes', return_value=THEMES),
            patch('src.themes.theme_registry.load_ticker_themes', return_value=THEMES),
        ):
            p.start()
            self.addCleanup(p.stop)

    def _snap(self, cap=10):
        return ex._build_radar_snapshot(self.master_file, set(), {}, tickers_per_leaf=cap)

    def test_a_capped_snapshot_still_maps_every_member(self):
        snap = self._snap(cap=10)
        cyber = next(lf for l1 in snap['l1s'] for lf in l1['leaves']
                     if lf['name'] == 'Cybersecurity / Network')
        self.assertEqual(10, len(cyber['tickers']))
        mapped = {t['ticker'] for t in snap['zone_map']['tickers']}
        self.assertTrue(set(CYBER) <= mapped, set(CYBER) - mapped)

    def test_only_members_of_the_top_leaves_are_mapped(self):
        cfg = dict(ex.CONFIG.get('zone_map') or {}, top_leaves=1)
        with patch.dict(ex.CONFIG, {'zone_map': cfg}):
            snap = self._snap(cap=None)
        top = next(lf for l1 in snap['l1s'] for lf in l1['leaves'] if lf['global_rank'] == 1)
        self.assertEqual({t['ticker'] for t in top['tickers']},
                         {t['ticker'] for t in snap['zone_map']['tickers']})

    def test_theme_viz_counts_a_stock_in_every_top_sub_theme(self):
        # Theme Viz is a theme view: a cross-listed stock is one dot, counted
        # in the cluster row of every top sub-theme it belongs to.
        snap = self._snap(cap=None)
        o1 = [t for t in snap['zone_map']['tickers'] if t['ticker'] == 'O1']
        self.assertEqual(1, len(o1))
        self.assertEqual({'AI / Data Center / Optics', 'Cybersecurity / Network'},
                         set(o1[0]['leaves']))

    def test_theme_viz_leaves_out_sub_themes_below_the_top(self):
        cfg = dict(ex.CONFIG.get('zone_map') or {}, top_leaves=1)
        with patch.dict(ex.CONFIG, {'zone_map': cfg}):
            snap = self._snap(cap=None)
        top = next(lf['name'] for l1 in snap['l1s'] for lf in l1['leaves'] if lf['global_rank'] == 1)
        for t in snap['zone_map']['tickers']:
            self.assertEqual([top], t['leaves'], t['ticker'])

    def test_every_history_entry_carries_the_map(self):
        out = self.root / 'out'
        out.mkdir()
        with patch.object(ex, '_load_fundamentals_for_tickers', return_value={}):
            ex.export_radar({}, root=self.root, out_dir=out)
        history = json.loads((out / 'radar_history.json').read_text(encoding='utf-8'))
        self.assertEqual(2, len(history))
        for entry in history:
            self.assertIsNotNone(entry['zone_map'], entry['report_date'])
            self.assertEqual(15, len(entry['zone_map']['tickers']), entry['report_date'])


def _theme_map(date_str, leaf_order, l1_order):
    """A theme map snapshot listing leaves and L1s in the given order."""
    return {
        'report_date': date_str,
        'leaves': [{'name': n, 'r5': 0.1 - 0.01 * i} for i, n in enumerate(leaf_order)],
        'l1s': [{'name': n, 'r5': 0.1 - 0.01 * i} for i, n in enumerate(l1_order)],
    }


class ThemeMapRankTests(unittest.TestCase):
    """The 5-session rank every Themes Tickers consumer in this repo reads."""

    setUp = RadarZoneMapTests.setUp

    def _snap(self, theme_map, top_leaves=20):
        cfg = dict(ex.CONFIG.get('zone_map') or {}, top_leaves=top_leaves)
        with patch.dict(ex.CONFIG, {'zone_map': cfg}):
            return ex._build_radar_snapshot(self.master_file, set(), {}, theme_map=theme_map)

    def _leaf(self, snap, name):
        return next(lf for l1 in snap['l1s'] for lf in l1['leaves'] if lf['name'] == name)

    def test_leaves_and_l1s_carry_the_map_rank_and_return(self):
        snap = self._snap(_theme_map(DATE, ['AI / Data Center / Optics', 'Cybersecurity / Network'],
                                     ['AI', 'Cybersecurity']))
        optics = self._leaf(snap, 'AI / Data Center / Optics')
        self.assertEqual((1, 0.1), (optics['r5_rank'], optics['r5']))
        self.assertEqual(2, self._leaf(snap, 'Cybersecurity / Network')['r5_rank'])
        self.assertEqual({'AI': 1, 'Cybersecurity': 2},
                         {l1['name']: l1['r5_rank'] for l1 in snap['l1s']})

    def test_the_radar_scores_are_still_published(self):
        # market_history archives them and winner_research reads them.
        snap = self._snap(_theme_map(DATE, [], []))
        leaf = self._leaf(snap, 'Cybersecurity / Network')
        for key in ('global_rank', 'raw', 'boosted'):
            self.assertIsNotNone(leaf[key], key)
        for key in ('rank', 'raw', 'boosted', 'delta'):
            self.assertIsNotNone(snap['l1s'][0][key], key)

    def test_a_leaf_the_map_does_not_list_has_no_rank(self):
        snap = self._snap(_theme_map(DATE, ['Cybersecurity / Network'], ['Cybersecurity']))
        optics = self._leaf(snap, 'AI / Data Center / Optics')
        self.assertIsNone(optics['r5_rank'])
        self.assertIsNone(optics['r5'])

    def test_theme_viz_maps_the_top_leaf_by_return_not_by_radar(self):
        radar_top = self._leaf(self._snap(None, top_leaves=1), 'Cybersecurity / Network')['global_rank']
        self.assertEqual(1, radar_top, 'fixture: the radar must rank Cybersecurity first')
        snap = self._snap(_theme_map(DATE, ['AI / Data Center / Optics', 'Cybersecurity / Network'],
                                     ['AI', 'Cybersecurity']), top_leaves=1)
        self.assertEqual(set(OPTICS), {t['ticker'] for t in snap['zone_map']['tickers']})

    def test_history_keeps_every_l1_and_takes_each_sessions_own_ranks(self):
        out = self.root / 'out'
        out.mkdir()
        maps = [_theme_map(DATE, ['AI / Data Center / Optics'], ['AI']),
                _theme_map(OLDER, ['Cybersecurity / Network'], ['Cybersecurity'])]
        # The retired `history_l1_limit` key kept only the radar's top L1s,
        # which would drop a leaf the 5-session order lists near the top.
        with patch.object(ex, '_load_fundamentals_for_tickers', return_value={}), \
                patch.dict(ex.CONFIG, {'radar': dict(ex.CONFIG['radar'], history_l1_limit=1)}):
            ex.export_radar({}, root=self.root, out_dir=out, theme_maps=maps)
        history = {e['report_date']: e for e in
                   json.loads((out / 'radar_history.json').read_text(encoding='utf-8'))}
        for entry in history.values():
            self.assertEqual({'AI', 'Cybersecurity'}, {l1['name'] for l1 in entry['l1s']})
        ranks = {d: {lf['name']: lf['r5_rank'] for l1 in e['l1s'] for lf in l1['leaves']}
                 for d, e in history.items()}
        self.assertEqual(1, ranks[DATE]['AI / Data Center / Optics'])
        self.assertIsNone(ranks[DATE]['Cybersecurity / Network'])
        self.assertEqual(1, ranks[OLDER]['Cybersecurity / Network'])


if __name__ == '__main__':
    unittest.main()
