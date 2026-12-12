import os
import tempfile
import unittest

from src.themes.theme_taxonomy import is_valid_tag, load_taxonomy, validate_path


class TaxonomyPathTests(unittest.TestCase):
    def test_the_taxonomy_loads_from_any_working_directory(self):
        # A relative config path read as {} from tests/, and lru_cache kept it.
        load_taxonomy.cache_clear()
        cwd = os.getcwd()
        # Return to cwd before the temp folder is deleted: Windows refuses to
        # delete the current working directory.
        with tempfile.TemporaryDirectory() as tmp:
            try:
                os.chdir(tmp)
                self.assertTrue(load_taxonomy())
                self.assertTrue(validate_path("AI / Data Center / Memory"))
            finally:
                os.chdir(cwd)
                load_taxonomy.cache_clear()


class StrictTagTests(unittest.TestCase):
    def test_a_bare_l1_is_a_tag_only_when_the_l1_has_no_children(self):
        self.assertTrue(validate_path("Space"))  # the lenient check accepts it
        self.assertFalse(is_valid_tag("Space"))
        self.assertFalse(is_valid_tag("Quantum Computing"))
        self.assertTrue(is_valid_tag("Singleton"))
        self.assertTrue(is_valid_tag("Quantum Computing / Post-Quantum Cryptography"))
        self.assertTrue(is_valid_tag("Space / Launch"))
        self.assertFalse(is_valid_tag("Space / No Such Leaf"))


class LegacyAliasTargetTests(unittest.TestCase):
    def test_every_legacy_alias_target_is_still_a_taxonomy_path(self):
        # market_history maps 2026-03 to 2026-05 tags through these aliases and
        # drops any whose target no longer validates; a leaf split that deletes
        # a target node would silently thin that era's archive.
        from src.themes.legacy_aliases import OLD_TO_NEW
        bad = sorted(v for v in set(OLD_TO_NEW.values()) if v and not validate_path(v))
        self.assertEqual(bad, [])


if __name__ == "__main__":
    unittest.main()
