from __future__ import annotations

import argparse
import os
from pathlib import Path

from cabd_updates.config import load_config
from cabd_updates.db.connect import connect
from cabd_updates.ingest.validate import validate_updates_csv_basic
from cabd_updates.publish.check import (
    check_feature,
    print_check_report,
    record_check_results,
    write_check_csv,
)
from cabd_updates.publish.publish import publish_data_sources, publish_feature
from cabd_updates.reporting.report import report_feature
from cabd_updates.staging.stage_data_sources import stage_data_sources_csv_to_table
from cabd_updates.staging.stage_updates import stage_updates_csv_to_table


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="cabd-updates")
    p.add_argument("--dsn", default=os.getenv("CABD_DSN"), help="Postgres DSN (or set CABD_DSN)")
    sub = p.add_subparsers(dest="cmd", required=True)

    # validate
    pv = sub.add_parser("validate", help="Validate an updates CSV before staging (no database needed).")
    pv.add_argument("--feature", required=True, choices=["dams", "fishways", "waterfalls"])
    pv.add_argument("--updates", required=True, help="Path to updates CSV")

    # stage updates
    ps = sub.add_parser("stage", help="Stage updates CSV into configured staging table (COPY).")
    ps.add_argument("--feature", required=True, choices=["dams", "fishways", "waterfalls"])
    ps.add_argument("--updates", required=True, help="Path to updates CSV")
    ps.add_argument("--staging-table", default=None, help="Override staging table (schema.table)")

    # stage data sources
    pds = sub.add_parser("stage-data-sources", help="Stage data sources CSV into cabd.data_source_updates (COPY).")
    pds.add_argument("--sources", required=True, help="Path to data sources CSV")
    pds.add_argument("--staging-table", default=None, help="Override staging table (schema.table)")

    # check staged updates before publishing
    pc = sub.add_parser(
        "check",
        help="Check staged updates for problems that would block publishing. "
        "Writes results to the staging table; does not change processing_status.",
    )
    pc.add_argument("--feature", required=True, choices=["dams"])
    pc.add_argument("--staging-table", default=None, help="Override staging table (schema.table)")
    pc.add_argument("--output", default=None, help="Optional CSV path to write every issue")

    # publish
    pp = sub.add_parser("publish", help="Publish staged updates into live tables via DB functions.")
    pp.add_argument("--feature", required=True, choices=["dams", "fishways", "waterfalls"])
    pp.add_argument("--staging-table", default=None, help="Override staging table (schema.table)")

    # report
    pr = sub.add_parser("report", help="Report on staging table status counts.")
    pr.add_argument("--feature", required=True, choices=["dams", "fishways", "waterfalls"])
    pr.add_argument("--staging-table", default=None, help="Override staging table (schema.table)")

    return p


def main() -> None:
    p = build_parser()
    args = p.parse_args()

    if not args.dsn and args.cmd in ("stage", "stage-data-sources", "check", "publish", "report"):
        raise SystemExit("Missing DSN. Pass --dsn or set CABD_DSN.")

    if args.cmd == "validate":
        problems = validate_updates_csv_basic(Path(args.updates), feature=args.feature)
        if problems:
            print(f"validate: {len(problems)} problem(s) found in {args.updates}")
            for problem in problems:
                print(f"  {problem}")
            raise SystemExit(1)
        print("validate: OK")
        return

    with connect(args.dsn) as conn:
        if args.cmd == "stage":
            cfg = load_config(args.feature)
            staging_table = args.staging_table or cfg["staging_table"]
            column_types = cfg.get("column_types") or {}
            coded_values = cfg.get("coded_values") or {}
            result = stage_updates_csv_to_table(
                conn,
                Path(args.updates),
                staging_table=staging_table,
                column_types=column_types,
                coded_values=coded_values,
            )
            print(f"stage: loaded {args.feature} updates into {staging_table}")
            if result["duplicate_rows"]:
                print(f"stage: skipped {result['duplicate_rows']} repeated new-feature row(s)")
            if result["skipped_blank_rows"]:
                print(f"stage: skipped {result['skipped_blank_rows']} blank CSV row(s)")
            if result["dropped_sharepoint_status_rows"]:
                print(
                    "stage: skipped "
                    f"{result['dropped_sharepoint_status_rows']} row(s) with nonblank "
                    "SharePoint status"
                )
            return

        if args.cmd == "stage-data-sources":
            cfg = load_config("data_sources")
            staging_table = args.staging_table or cfg["staging_table"]
            result = stage_data_sources_csv_to_table(
                conn, Path(args.sources), staging_table=staging_table
            )
            print(f"stage-data-sources: loaded data sources into {staging_table}")
            if result["skipped_blank_rows"]:
                print(
                    f"stage-data-sources: skipped "
                    f"{result['skipped_blank_rows']} blank CSV row(s)"
                )
            if result["dropped_sharepoint_status_rows"]:
                print(
                    "stage-data-sources: skipped "
                    f"{result['dropped_sharepoint_status_rows']} row(s) with nonblank "
                    "SharePoint status"
                )
            return

        if args.cmd == "check":
            cfg = load_config(args.feature)
            staging_table = args.staging_table or cfg["staging_table"]
            record_check_results(conn, args.feature, staging_table)
            issues = check_feature(conn, args.feature, staging_table)
            print_check_report(staging_table, issues)
            if args.output:
                write_check_csv(Path(args.output), issues)
                print(f"check: wrote {len(issues)} issue(s) to {args.output}")
            return

        if args.cmd == "publish":
            cfg = load_config(args.feature)
            staging_table = args.staging_table or cfg["staging_table"]

            publish_data_sources(conn)
            publish_feature(conn, feature=args.feature, staging_table=staging_table)
            print("publish: OK")
            return

        if args.cmd == "report":
            cfg = load_config(args.feature)
            staging_table = args.staging_table or cfg["staging_table"]
            report_feature(conn, feature=args.feature, staging_table=staging_table)
            return


if __name__ == "__main__":
    main()
