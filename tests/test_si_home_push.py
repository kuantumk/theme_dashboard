"""The SI roster pushed from the user's machine, and the daily run's use of it.

Finviz can show a GitHub runner an interactive "Verify you are human" check
on the SI screen, so a scheduled task on the user's machine pushes the
session's roster and step 7b skips its own fetch when that roster is there.
"""

import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

import run_daily_workflow as wf
from scripts import push_short_interest as push
from src.data_collection import fetch_short_interest as si

NY = ZoneInfo("America/New_York")
LA = ZoneInfo("America/Los_Angeles")


class SessionWindowTests(unittest.TestCase):
    def test_the_task_time_names_that_session(self):
        # The task fires at 13:30-13:45 Pacific, 16:30-16:45 New York, in both
        # winter and summer.
        self.assertEqual(push.session_date(datetime(2026, 12, 3, 13, 37, tzinfo=LA)), "2026-12-03")
        self.assertEqual(push.session_date(datetime(2027, 6, 3, 13, 37, tzinfo=LA)), "2027-06-03")

    def test_before_the_close_is_refused(self):
        # Before the open the Current Volume leg leaves about one row.
        self.assertIsNone(push.session_date(datetime(2026, 12, 1, 2, 27, tzinfo=LA)))
        self.assertIsNone(push.session_date(datetime(2026, 12, 3, 15, 59, tzinfo=NY)))

    def test_the_window_ends_at_midnight_new_york(self):
        self.assertEqual(push.session_date(datetime(2026, 12, 3, 23, 59, tzinfo=NY)), "2026-12-03")
        # 21:30 Pacific is already the next day in New York.
        self.assertIsNone(push.session_date(datetime(2026, 12, 3, 21, 30, tzinfo=LA)))

    def test_a_weekend_is_refused(self):
        self.assertIsNone(push.session_date(datetime(2026, 12, 5, 17, 0, tzinfo=NY)))


class RosterDateTests(unittest.TestCase):
    def _write(self, payload):
        tmp = tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8")
        json.dump(payload, tmp)
        tmp.close()
        self.addCleanup(Path(tmp.name).unlink)
        return tmp.name

    def test_reads_the_date_of_a_roster_with_rows(self):
        path = self._write({"date": "2026-12-03", "rows": [{"ticker": "AEHR"}]})
        self.assertEqual(si.roster_date(path), "2026-12-03")

    def test_an_empty_roster_has_no_date(self):
        self.assertIsNone(si.roster_date(self._write({"date": "2026-12-03", "rows": []})))

    def test_a_missing_file_has_no_date(self):
        self.assertIsNone(si.roster_date(Path(tempfile.gettempdir()) / "no_such_roster.json"))


class DailyRunSkipTests(unittest.TestCase):
    def test_a_pushed_roster_for_the_session_skips_the_fetch(self):
        with mock.patch.object(wf, "roster_date", return_value="2026-12-03"), \
                mock.patch.object(wf, "fetch_short_interest") as fetch, \
                mock.patch.object(wf, "write_short_interest") as write, \
                self.assertLogs(wf.logger, "INFO"):
            wf.fetch_and_write_short_interest("2026-12-03")
        fetch.assert_not_called()
        write.assert_not_called()

    def test_an_older_roster_falls_back_to_the_fetch(self):
        payload = {"date": "", "rows": [{"ticker": "AEHR"}]}
        with mock.patch.object(wf, "roster_date", return_value="2026-12-02"), \
                mock.patch.object(wf, "fetch_short_interest", return_value=payload), \
                mock.patch.object(wf, "write_short_interest") as write, \
                self.assertLogs(wf.logger, "INFO"):
            wf.fetch_and_write_short_interest("2026-12-03")
        write.assert_called_once_with(payload, "2026-12-03")


class PushGuardTests(unittest.TestCase):
    def test_a_checkout_on_a_branch_is_never_reset(self):
        inside = datetime(2026, 12, 3, 16, 40, tzinfo=NY)
        with mock.patch.object(push, "datetime") as clock, \
                mock.patch.object(push, "head_is_detached", return_value=False), \
                mock.patch.object(push, "git") as git, \
                self.assertLogs(push.logger, "ERROR"):
            clock.now.return_value = inside
            self.assertEqual(push.run(dry_run=True), 1)
        git.assert_not_called()

    def test_outside_the_window_nothing_is_fetched(self):
        outside = datetime(2026, 12, 3, 9, 0, tzinfo=NY)
        with mock.patch.object(push, "datetime") as clock, \
                mock.patch.object(push, "fetch_short_interest") as fetch, \
                mock.patch.object(push, "git") as git, \
                self.assertLogs(push.logger, "ERROR"):
            clock.now.return_value = outside
            self.assertEqual(push.run(dry_run=True), 1)
        fetch.assert_not_called()
        git.assert_not_called()


if __name__ == "__main__":
    unittest.main()
