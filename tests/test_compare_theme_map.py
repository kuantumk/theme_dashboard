"""tools/compare_theme_map.py reads sizes and moves off one theme-map snapshot."""
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("compare_theme_map", ROOT / "tools" / "compare_theme_map.py")
compare = importlib.util.module_from_spec(spec)
spec.loader.exec_module(compare)


class MapStatsTests(unittest.TestCase):
    def test_map_stats_reads_sizes_and_moves(self):
        snap = {"leaves": [
            {"name": "A / X", "n": 3, "r5": 0.10, "vol21": 0.2},
            {"name": "A / Y", "n": 10, "r5": 0.30, "vol21": 0.6},
            {"name": "B / Z", "n": 5, "r5": 0.20, "vol21": 0.4},
        ]}
        stats = compare.map_stats(snap)
        self.assertEqual(stats["subthemes"], 3)
        self.assertEqual(stats["size_p10_p50_p90"][1], 5)
        self.assertAlmostEqual(stats["r5_p10_p50_p90"][1], 0.20)
        self.assertAlmostEqual(stats["vol_p10_p50_p90"][1], 0.40)
        self.assertEqual([row[0] for row in stats["top"]], ["A / Y", "B / Z", "A / X"])

    def test_the_reference_lists_eleven_rows(self):
        self.assertEqual(len(compare.REFERENCE["top"]), 11)


if __name__ == "__main__":
    unittest.main()
