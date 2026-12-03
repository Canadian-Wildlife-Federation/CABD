import csv
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cabd_updates.staging.csv_utils import (
    has_sharepoint_status,
    is_blank_csv_row,
)
from cabd_updates.ingest.validate import validate_updates_csv_basic
from cabd_updates.staging.stage_data_sources import stage_data_sources_csv_to_table
from cabd_updates.staging.stage_updates import (
    _build_promotion_insert_sql,
    _promote_raw_rows_to_staging,
    _truncate_staging_tables,
)
from cabd_updates.publish.check import check_feature
from cabd_updates.publish.publish import _derive_publish_columns
from cabd_updates.cli import build_parser


class BlankCsvRowTests(unittest.TestCase):
    def test_blank_rows_include_empty_and_whitespace_cells(self):
        self.assertTrue(is_blank_csv_row([]))
        self.assertTrue(is_blank_csv_row(["", "  ", "\t"]))
        self.assertFalse(is_blank_csv_row(["", " dam "]))


class SharePointStatusTests(unittest.TestCase):
    def test_any_nonblank_status_is_skipped(self):
        for value in ("complete", "on_hold", "anything", "in progress"):
            with self.subTest(value=value):
                self.assertTrue(has_sharepoint_status(value))

        for value in (None, "", "  ", "\t "):
            with self.subTest(value=value):
                self.assertFalse(has_sharepoint_status(value))

    def test_data_source_csv_retains_nonblank_status_rows(self):
        class CopyCursor:
            def __init__(self, connection):
                self.connection = connection

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, query, params=None):
                self.connection.executed.append((query, params))
                return None

            def copy_expert(self, sql, buffer):
                self.connection.copy_sql = sql
                self.connection.copy_csv = buffer.getvalue()

        class CopyConnection:
            def __init__(self):
                self.copy_sql = ""
                self.copy_csv = ""
                self.executed = []

            def cursor(self):
                return CopyCursor(self)

        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "sources.csv"
            csv_path.write_text(
                "data_source_short_name,status,source\n"
                "source-a,active,https://example.test/a\n"
                "source-b,on_hold,https://example.test/b\n"
                "source-c,completed,https://example.test/c\n"
                "source-c,,https://example.test/c-duplicate\n"
                "source-d,,https://example.test/d\n"
                "source-e,   ,https://example.test/e\n",
                encoding="utf-8",
            )
            connection = CopyConnection()
            with patch(
                "cabd_updates.staging.stage_data_sources.call_scalar",
                side_effect=[0, 1],
            ):
                result = stage_data_sources_csv_to_table(connection, csv_path)

        copied_rows = list(csv.DictReader(io.StringIO(connection.copy_csv)))
        self.assertIn('"sharepoint_status"', connection.copy_sql)
        self.assertIn('"processing_status"', connection.copy_sql)
        self.assertEqual(len(copied_rows), 5)
        self.assertEqual(
            [row["sharepoint_status"] for row in copied_rows],
            ["active", "on_hold", "completed", "", "   "],
        )
        self.assertEqual(
            [row["name"] for row in copied_rows].count("source-c"),
            1,
        )
        self.assertEqual(
            {row["processing_status"] for row in copied_rows},
            {"ready"},
        )
        self.assertTrue(
            any(
                "TRUNCATE TABLE cabd.data_source_updates" in query
                for query, _ in connection.executed
            )
        )

    def test_status_columns_are_not_published_as_feature_attributes(self):
        attributes, provenance = _derive_publish_columns(
            {
                "dam_name_en": "varchar",
                "sharepoint_status": "varchar",
                "processing_status": "varchar",
            },
            {"dam_name_en", "sharepoint_status", "processing_status"},
        )
        self.assertEqual(attributes, ["dam_name_en"])
        self.assertEqual(provenance, ["dam_name_en"])


class CsvValidationTests(unittest.TestCase):
    def test_validation_matches_staging_entry_classification_exactly(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "updates.csv"
            path.write_text(
                "CABD_ID,Entry_Classification,data_source_short_name,submitted_on\n"
                "id,New Feature,source,2026-01-01\n",
                encoding="utf-8",
            )
            problems = validate_updates_csv_basic(path, "dams")
        self.assertTrue(any("invalid entry_classification" in p for p in problems))

    def test_validation_skips_blank_rows_and_completed_status_rows(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "updates.csv"
            path.write_text(
                "cabd_id,entry_classification,data_source_short_name,submitted_on,status\n"
                "id,modify feature,source,2026-01-01,complete\n"
                ",,,,\n",
                encoding="utf-8",
            )
            problems = validate_updates_csv_basic(path, "dams")
        self.assertEqual(problems, [])


class FeatureCheckDispatchTests(unittest.TestCase):
    def test_check_function_dispatches_for_all_features(self):
        class CheckCursor:
            def __init__(self):
                self.query = None
                self.params = None

            def __enter__(self):
                return self

            def __exit__(self, *_):
                return False

            def execute(self, query, params=None):
                self.query = query
                self.params = params

            def fetchall(self):
                return []

        class CheckConnection:
            def __init__(self):
                self.test_cursor = CheckCursor()

            def cursor(self):
                return self.test_cursor

        expected = {
            "dams": "cabd.check_dam_updates",
            "fishways": "cabd.check_fishway_updates",
            "waterfalls": "cabd.check_waterfall_updates",
        }
        for feature, function_name in expected.items():
            with self.subTest(feature=feature):
                connection = CheckConnection()
                self.assertEqual(
                    check_feature(connection, feature, "cabd.feature_updates"),
                    [],
                )
                self.assertIn(function_name, connection.test_cursor.query)
                self.assertEqual(
                    connection.test_cursor.params,
                    ("cabd.feature_updates",),
                )

    def test_cli_accepts_check_for_fishways_and_waterfalls(self):
        parser = build_parser()
        for feature in ("fishways", "waterfalls"):
            with self.subTest(feature=feature):
                args = parser.parse_args(["check", "--feature", feature])
                self.assertEqual(args.feature, feature)


class SameCycleNewFeatureChecksTests(unittest.TestCase):
    def test_feature_checkers_defer_updates_for_staged_new_features(self):
        sql_dir = Path(__file__).resolve().parents[1] / "sql" / "functions"
        for feature, table in (
            ("fishway", "fishways.fishways"),
            ("waterfall", "waterfalls.waterfalls"),
        ):
            with self.subTest(feature=feature):
                sql = (sql_dir / f"check_{feature}_updates.sql").read_text(
                    encoding="utf-8"
                )
                self.assertIn("staged_new AS", sql)
                self.assertIn("u.entry_classification = 'new feature'", sql)
                self.assertIn("NOT EXISTS (\n              SELECT 1 FROM staged_new", sql)
                self.assertIn("'info', 'waiting_on_new_feature'", sql)
                self.assertIn(f"FROM {table}", sql)


class NewFeatureDeduplicationSqlTests(unittest.TestCase):
    def test_new_feature_deduplication_uses_coordinates_and_submitted_fields(self):
        columns = [
            "cabd_id",
            "entry_classification",
            "latitude",
            "longitude",
            "data_source_short_name",
            "dam_name_en",
            "reviewer_comments",
            "sharepoint_status",
            "processing_status",
            "submitted_on",
        ]
        sql = _build_promotion_insert_sql(
            "cabd.dam_updates_raw",
            "cabd.dam_updates",
            columns,
            {column.lower(): column for column in columns},
            None,
        )

        self.assertIn("NOT EXISTS", sql)
        self.assertIn(
            'existing."latitude" IS NOT DISTINCT FROM incoming."latitude"',
            sql,
        )
        self.assertIn(
            'existing."longitude" IS NOT DISTINCT FROM incoming."longitude"',
            sql,
        )
        self.assertIn(
            'existing."reviewer_comments" IS NOT DISTINCT FROM incoming."reviewer_comments"',
            sql,
        )
        self.assertNotIn('existing."cabd_id"', sql)
        self.assertIn('existing."sharepoint_status"', sql)
        self.assertNotIn('existing."processing_status"', sql)

    def test_new_feature_deduplication_requires_coordinates(self):
        columns = ["entry_classification", "latitude"]
        with self.assertRaisesRegex(ValueError, "latitude and longitude"):
            _build_promotion_insert_sql(
                "cabd.dam_updates_raw",
                "cabd.dam_updates",
                columns,
                {column: column for column in columns},
                None,
            )


class _PromotionCursor:
    def __init__(self):
        self.rowcount = 0
        self.queries = []
        self._ledger_inserts = 0

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, query, params=None):
        del params
        self.queries.append(query)
        normalized_query = query.lstrip()
        if normalized_query.startswith("SELECT raw_id"):
            self.rowcount = -1
        elif normalized_query.startswith("WITH incoming AS"):
            self.rowcount = 1
        else:
            self.rowcount = 1

    def fetchall(self):
        return [(1,), (2,)]

    def fetchone(self):
        return (True,)


class _PromotionConnection:
    def __init__(self):
        self.test_cursor = _PromotionCursor()

    def cursor(self):
        return self.test_cursor


class PersistentNewFeatureDeduplicationTests(unittest.TestCase):
    def test_staging_tables_are_truncated_in_order(self):
        connection = _PromotionConnection()
        _truncate_staging_tables(
            connection,
            "cabd.dam_updates",
            "cabd.dam_updates_raw",
        )
        self.assertEqual(
            connection.test_cursor.queries,
            [
                "TRUNCATE TABLE cabd.dam_updates;",
                "TRUNCATE TABLE cabd.dam_updates_raw;",
            ],
        )


if __name__ == "__main__":
    unittest.main()
