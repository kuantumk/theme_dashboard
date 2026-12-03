"""Fetch the SI screen on this machine and push the roster to main.

The Claude desktop scheduled task ``si-roster-push`` (weekdays 13:30
Pacific, Sonnet 5.5) runs this after the close and before the daily
workflow's 22:15 UTC dispatch. The daily run
finds this session's roster in ``data/short_interest.json`` and skips its own
fetch. Finviz can show a GitHub runner an interactive "Verify you are human"
check on this screen after step 7's quote pages (2026-12-02/03); from this
machine it did not appear.

The script resets its checkout to ``origin/main`` on every run, so it runs
only in a checkout whose HEAD is detached: the dedicated one the task uses,
never a checkout on a branch.

It runs only on weekdays from 16:00 to 23:59 New York time. Before the close
the screen's Current Volume leg is not the full session (before the open it
returns about one row), and after midnight the date would name the next
session. A holiday returns no rows, and an empty roster is never written.
"""

import argparse
import logging
import subprocess
import sys
from datetime import datetime, time
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config.settings import SHORT_INTEREST_FILE  # noqa: E402
from src.data_collection.fetch_short_interest import (  # noqa: E402
    fetch_short_interest,
    write_short_interest,
)

NEW_YORK = ZoneInfo("America/New_York")
LOG_FILE = ROOT / "scripts" / "local_runs" / "si_push.log"
PUSH_ATTEMPTS = 3

logger = logging.getLogger("push_short_interest")


def session_date(now: datetime) -> Optional[str]:
    """The session the screen describes at ``now``, or None outside the window."""
    local = now.astimezone(NEW_YORK)
    if local.weekday() >= 5 or local.time() < time(16, 0):
        return None
    return local.date().isoformat()


def git(*args: str) -> str:
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def head_is_detached() -> bool:
    return subprocess.run(["git", "symbolic-ref", "-q", "HEAD"], cwd=ROOT,
                          capture_output=True).returncode != 0


def push_with_rebase() -> None:
    for attempt in range(1, PUSH_ATTEMPTS + 1):
        try:
            git("push", "origin", "HEAD:main")
            return
        except RuntimeError as exc:
            if attempt == PUSH_ATTEMPTS:
                raise
            logger.warning("Push rejected (%s); rebasing on origin/main", exc)
            git("fetch", "origin", "main")
            try:
                git("rebase", "origin/main")
            except RuntimeError:
                git("rebase", "--abort")
                raise


def run(dry_run: bool) -> int:
    date = session_date(datetime.now(NEW_YORK))
    if date is None:
        logger.error("Outside the window (weekdays 16:00-23:59 New York); nothing fetched")
        return 1
    if not head_is_detached():
        logger.error("HEAD of %s is on a branch; this script resets its checkout, "
                     "so it runs only in a detached checkout", ROOT)
        return 1

    git("fetch", "origin", "main")
    git("reset", "--hard", "origin/main")

    payload = fetch_short_interest()
    write_short_interest(payload, date)

    git("add", SHORT_INTEREST_FILE.relative_to(ROOT).as_posix())
    if not git("diff", "--cached", "--name-only"):
        logger.info("The %s roster is already on main; nothing to push", date)
        return 0
    git("commit", "-m", f"SI roster {date}")
    if dry_run:
        logger.info("Committed the %s roster (%d rows); not pushed (--dry-run)",
                    date, len(payload["rows"]))
        return 0
    push_with_rebase()
    logger.info("Pushed the %s roster (%d rows) to main", date, len(payload["rows"]))
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true",
                        help="fetch and commit, but do not push")
    args = parser.parse_args(argv)

    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler()],
    )
    try:
        return run(args.dry_run)
    except Exception:
        logger.exception("SI roster push failed")
        return 1


if __name__ == "__main__":
    sys.exit(main())
