from __future__ import annotations

import csv
from collections import Counter
from pathlib import Path

# Read-only SQL check function per feature. The dam publisher currently uses
# its check function to block rows; fishway and waterfall publisher integration
# remains a follow-up.
_CHECK_FUNCTIONS = {
    "dams": "cabd.check_dam_updates",
    "fishways": "cabd.check_fishway_updates",
    "waterfalls": "cabd.check_waterfall_updates",
}

_COLUMNS = (
    "id",
    "cabd_id",
    "entry_classification",
    "processing_status",
    "severity",
    "issue_code",
    "issue",
)

# Columns on the staging table that hold the latest check results. These are
# separate from processing_status / blocked_reason, which only publish sets.
_RESULT_COLUMNS = {
    "check_severity": "text",       # 'block', 'info' or NULL (no issues)
    "check_codes": "text",          # comma-separated issue codes
    "check_issues": "text",         # semicolon-separated issue messages
    "checked_at": "timestamptz",    # when check last ran
}


def _check_function(feature: str) -> str:
    check_fn = _CHECK_FUNCTIONS.get(feature)
    if check_fn is None:
        raise ValueError(f"check is not implemented for feature: {feature}")
    return check_fn


def check_feature(conn, feature: str, staging_table: str) -> list[dict]:
    """
    Run the feature's check function against its staging table and return one
    dict per issue. This helper itself is read-only.

    Data sources that are staged but not yet published count as available,
    because publish inserts them before publishing features.
    """
    check_fn = _check_function(feature)
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT {', '.join(_COLUMNS)} FROM {check_fn}(%s::regclass, true)",
            (staging_table,),
        )
        return [dict(zip(_COLUMNS, row)) for row in cur.fetchall()]


def record_check_results(conn, feature: str, staging_table: str) -> None:
    """
    Write the latest check results onto every row of the staging table.

    Rows with issues get check_severity / check_codes / check_issues; rows with
    no issues have those columns cleared, so results from an earlier run never
    linger. processing_status is not changed.
    """
    check_fn = _check_function(feature)
    with conn.cursor() as cur:
        for column, col_type in _RESULT_COLUMNS.items():
            cur.execute(
                f"ALTER TABLE {staging_table} ADD COLUMN IF NOT EXISTS {column} {col_type}"
            )
        cur.execute(
            f"""
            UPDATE {staging_table} u
            SET check_severity = c.severity,
                check_codes    = c.codes,
                check_issues   = c.issues,
                checked_at     = now()
            FROM {staging_table} t
            LEFT JOIN (
                SELECT
                    id,
                    CASE WHEN bool_or(severity = 'block') THEN 'block' ELSE 'info' END AS severity,
                    string_agg(issue_code, ',' ORDER BY issue_code) AS codes,
                    string_agg(issue, '; ' ORDER BY issue_code)     AS issues
                FROM {check_fn}(%s::regclass, true)
                GROUP BY id
            ) c ON c.id = t.id
            WHERE u.id = t.id
            """,
            (staging_table,),
        )
    conn.commit()


def print_check_report(staging_table: str, issues: list[dict]) -> None:
    """Print a summary of issue counts. Row details are on the staging table."""
    if not issues:
        print(f"check: no issues found in {staging_table}")
        return

    blocked_rows = {i["id"] for i in issues if i["severity"] == "block"}
    deferred_rows = {i["id"] for i in issues if i["severity"] == "info"}
    print(
        f"check: {staging_table}: {len(blocked_rows)} row(s) would be blocked, "
        f"{len(deferred_rows)} row(s) deferred to a later publish run"
    )

    counts = Counter((i["severity"], i["issue_code"]) for i in issues)
    for (severity, code), count in sorted(counts.items()):
        print(f"  {severity:<5} {code}: {count}")

    print(
        f"check: details written to the check_severity, check_codes and "
        f"check_issues columns of {staging_table}"
    )


def write_check_csv(path: Path, issues: list[dict]) -> None:
    """Write every issue (blocking and informational) to a CSV file."""
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(_COLUMNS))
        writer.writeheader()
        writer.writerows(issues)
