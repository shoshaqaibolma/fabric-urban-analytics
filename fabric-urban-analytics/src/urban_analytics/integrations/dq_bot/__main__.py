"""``python -m urban_analytics.integrations.dq_bot`` - start the Telegram bot (long polling).

``--once [targets]`` runs the checks without Telegram and prints the report (CI / smoke test).
"""

from __future__ import annotations

import argparse
import logging
import sys


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="ua-dq-bot", description=__doc__)
    ap.add_argument("--once", nargs="?", const="all", help="run checks once and print the report")
    ap.add_argument("--html", help="with --once: write the HTML report here")
    ap.add_argument("--backend", help="local | fabric (default $DQ_BACKEND or local)")
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    if args.once:
        from .backends import make_backend

        report = make_backend(args.backend).run(None if args.once == "all" else args.once, progress=print)
        print(report.to_telegram_html())
        if args.html:
            import os

            os.makedirs(os.path.dirname(os.path.abspath(args.html)), exist_ok=True)
            with open(args.html, "w", encoding="utf-8") as fh:
                fh.write(report.to_html())
        return 1 if report.has_critical_failures else 0

    from .bot import build_application

    build_application().run_polling(allowed_updates=["message", "callback_query"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
