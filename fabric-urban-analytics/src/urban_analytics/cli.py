"""Command line interface (local development, CI, and any non-Fabric Spark runtime).

Examples::

    ua validate                                   # validate all YAML metadata
    ua --env local run --layers bronze,silver,quality,gold
    ua run --sources weather_open_meteo --layers bronze,silver --start-date 2025-01-01
    ua dq --tables taxi_trips,weather_hourly
    ua sources                                    # list registered sources and connectors
    ua docs                                       # regenerate docs/data_dictionary.md + docs/lineage.md
"""

from __future__ import annotations

import argparse
import logging
import sys


def _ctx(args):
    from .context import build_context

    return build_context(env=args.env, run_date=args.run_date, start_date=getattr(args, "start_date", None),
                         end_date=getattr(args, "end_date", None), full_refresh=getattr(args, "full_refresh", False),
                         force=getattr(args, "force", False))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="ua", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--env", default=None, help="environment (conf/environments/<env>.yml), default $UA_ENV or local")
    p.add_argument("--run-date", default=None)
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("validate", help="validate configuration metadata")
    sub.add_parser("sources", help="list sources, connectors and gold models")
    sub.add_parser("docs", help="generate data dictionary + lineage docs from metadata")

    r = sub.add_parser("run", help="run pipeline layers")
    r.add_argument("--layers", default="bronze,silver,quality,gold")
    r.add_argument("--sources", default="all", help="names, tag:<tag>, domain:<domain> or all")
    r.add_argument("--models", default="all")
    r.add_argument("--start-date")
    r.add_argument("--end-date")
    r.add_argument("--full-refresh", action="store_true")
    r.add_argument("--force", action="store_true", help="re-download already loaded periods")
    r.add_argument("--no-fail", action="store_true")

    d = sub.add_parser("dq", help="run Great Expectations suites with Spark")
    d.add_argument("--tables", default="all")
    d.add_argument("--html", help="also write the HTML report to this path")

    args = p.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)

    if args.cmd == "validate":
        from .config import load_config, validate_config

        cfg = load_config(args.env, validate=False)
        errors = validate_config(cfg)
        for e in errors:
            print(f"ERROR: {e}")
        print(f"{len(cfg.sources)} sources, {len(cfg.gold_models)} gold models, env={cfg.env.name}: "
              + ("OK" if not errors else f"{len(errors)} error(s)"))
        return 1 if errors else 0

    if args.cmd == "sources":
        from .config import load_config
        from .connectors import registered_connectors

        cfg = load_config(args.env)
        print("connectors:", ", ".join(registered_connectors()))
        for s in cfg.sources.values():
            print(f"- {s.name:<22} domain={s.domain:<12} engine={s.engine:<9} connector={s.connector:<10} "
                  f"bronze={s.bronze_table:<26} silver={s.silver_table}")
        print("gold models:", ", ".join(m.name for m in cfg.gold_models))
        return 0

    if args.cmd == "docs":
        from .docs import write_docs

        for path in write_docs(args.env):
            print("wrote", path)
        return 0

    if args.cmd == "run":
        from .pipeline import run

        out = run(_ctx(args), layers=args.layers, sources=args.sources, models=args.models,
                  fail_on_error=not args.no_fail)
        print(out["summary"])
        return 0

    if args.cmd == "dq":
        from .quality import run_quality_spark

        report = run_quality_spark(_ctx(args), tables=args.tables)
        print(report.to_telegram_html())
        if args.html:
            import os

            os.makedirs(os.path.dirname(os.path.abspath(args.html)), exist_ok=True)
            with open(args.html, "w", encoding="utf-8") as fh:
                fh.write(report.to_html())
        return 1 if report.has_critical_failures else 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
