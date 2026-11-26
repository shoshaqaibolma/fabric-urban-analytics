"""Run the sync once (``--once``, e.g. from cron / Kubernetes CronJob / GitHub Actions) or as a
long-running scheduler (default; interval from ``SYNC_INTERVAL_SECONDS``, default 3600 s)."""

from __future__ import annotations

import argparse
import contextlib
import logging
import os
import sys

from .job import SyncSettings, run_once


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="ua-weather-sync", description=__doc__)
    ap.add_argument("--once", action="store_true", help="run a single sync and exit")
    ap.add_argument("--interval", type=int, default=int(os.environ.get("SYNC_INTERVAL_SECONDS", "3600")))
    ap.add_argument("--full", action="store_true", help="ignore the watermark and re-sync everything")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = SyncSettings()
    if args.full:
        settings.full_resync = True
    if args.once:
        run_once(settings)
        return 0

    from apscheduler.schedulers.blocking import BlockingScheduler

    def job():
        try:
            run_once(settings)
        except Exception:  # keep the scheduler alive; failure is recorded in sync_runs
            logging.getLogger(__name__).exception("sync run failed")

    sched = BlockingScheduler(timezone="UTC")
    sched.add_job(job, "interval", seconds=args.interval, max_instances=1, coalesce=True, next_run_time=None)
    job()  # run immediately on start
    logging.getLogger(__name__).info("scheduler started, interval=%ss", args.interval)
    with contextlib.suppress(KeyboardInterrupt, SystemExit):
        sched.start()
    return 0


if __name__ == "__main__":
    sys.exit(main())
