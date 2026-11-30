"""Tests for the v2 example DAG (bq_and_s3_dag_v2.py).

v2 has NO separate mapped upload tasks: GCS/BigQuery/S3 uploads all happen inside
the single ``process_date`` @task. An empty day therefore yields ``process_date``
returning ``None`` with no uploads at all — and, unlike v1/multi-account, never a
``skipped`` state.

The google/amazon provider packages are not installed, so the DAG is imported
with the shared provider stubs (see tests/example_stubs.py).
"""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

import pytest
from airflow.hooks.base import BaseHook
from airflow.models import Connection
from airflow.models.baseoperator import DEFAULT_OWNER

from airflow_provider_cian.operators import builder_reports
from airflow_provider_cian.operators.builder_reports import _CSV_FIELDS
from tests.example_stubs import get_dag_obj, import_dag_module

_MOD_NAME = "examples.bq_and_s3_dag_v2"


def _import_dag_module():
    return import_dag_module(_MOD_NAME)


def _get_dag_obj(mod):
    """Return the actual DAG object from the @dag-decorated callable."""
    return get_dag_obj(mod, "cian_to_bq_and_s3_v2")


def _get_callable(mod, task_id):
    """Return the python_callable of a nested @task by its task_id.

    Nested @task functions (process_date, cleanup) are not module-level; they
    are only reachable through the assembled DAG object.
    """
    dag_obj = _get_dag_obj(mod)
    return dag_obj.get_task(task_id).python_callable


class TestV2DagImport:
    """Smoke tests: the v2 DAG imports without errors."""

    def test_dag_imports(self):
        mod = _import_dag_module()
        assert hasattr(mod, "cian_to_bq_and_s3_v2")

    def test_dag_has_process_date_and_cleanup_tasks(self):
        mod = _import_dag_module()
        dag_obj = _get_dag_obj(mod)
        task_ids = set(dag_obj.task_dict.keys())
        assert "process_date" in task_ids
        assert "cleanup" in task_ids


class TestV2BqSchema:
    """BQ_SCHEMA must stay in lockstep with the operator's _CSV_FIELDS.

    The BigQuery load job uses ignore_unknown_values=False, so any field the
    operator writes but the schema omits would break the load for everyone
    using the example as-is.
    """

    def test_bq_schema_matches_csv_fields(self):
        mod = _import_dag_module()
        schema_names = [f["name"] for f in mod.BQ_SCHEMA]
        assert schema_names == list(_CSV_FIELDS)

    def test_account_id_full_dict_right_after_id(self):
        mod = _import_dag_module()
        schema = mod.BQ_SCHEMA
        names = [f["name"] for f in schema]
        assert names.index("account_id") == names.index("id") + 1
        assert schema[names.index("account_id")] == {
            "name": "account_id",
            "type": "STRING",
            "mode": "NULLABLE",
        }


class TestV2Cleanup:
    """cleanup removes the folders of the paths ``process_date`` returned."""

    @staticmethod
    def _make_run_dir(root, *segments):
        run_dir = root.joinpath(*segments)
        run_dir.mkdir(parents=True)
        (run_dir / "2024-01-01.json").write_text("{}")
        return run_dir

    @pytest.mark.parametrize("paths", [None, []])
    def test_cleanup_empty_input_removes_nothing(self, paths):
        mod = _import_dag_module()
        cleanup = _get_callable(mod, "cleanup")
        with patch.object(mod.shutil, "rmtree") as rmtree:
            assert cleanup(paths) is None
        rmtree.assert_not_called()

    def test_cleanup_removes_every_dir_from_paths(self, tmp_path):
        mod = _import_dag_module()
        cleanup = _get_callable(mod, "cleanup")
        first = self._make_run_dir(tmp_path, "run1")
        second = self._make_run_dir(tmp_path, "dag_a", "run1")
        foreign = self._make_run_dir(tmp_path, "dag_b", "run1")

        cleanup([str(first / "2024-01-01.json"), str(second / "2024-01-01.json")])

        assert not first.exists()
        assert not second.exists()
        assert (foreign / "2024-01-01.json").exists()

    def test_cleanup_missing_dir_does_not_raise(self, tmp_path):
        mod = _import_dag_module()
        cleanup = _get_callable(mod, "cleanup")
        sibling = self._make_run_dir(tmp_path, "dag_b", "run1")

        cleanup([str(tmp_path / "dag_a" / "run1" / "2024-01-01.json")])

        assert (sibling / "2024-01-01.json").exists()


class TestV2CleanupWiring:
    """cleanup runs after process_date, in any outcome, on its returned paths."""

    def test_cleanup_runs_after_process_date(self):
        cleanup = _get_dag_obj(_import_dag_module()).get_task("cleanup")
        assert cleanup.upstream_task_ids == {"process_date"}
        assert cleanup.trigger_rule == "all_done"

    def test_cleanup_receives_process_date_output(self):
        cleanup = _get_dag_obj(_import_dag_module()).get_task("cleanup")
        (paths,) = cleanup.op_args
        assert paths.operator.task_id == "process_date"


class TestV2ProcessDate:
    """process_date behaviour for empty vs non-empty days."""

    def test_real_operator_writes_under_dag_id_and_adhoc_segment(self, tmp_path):
        """The operator is not mocked: only the API, connection and uploads are."""
        mod = _import_dag_module()
        process_date = _get_callable(mod, "process_date")

        hook = MagicMock(name="CianHook")
        hook.return_value.get_builder_reports.return_value = [
            {"id": 1, "newbuildingId": 10, "date": "2024-01-01T10:00:00"}
        ]
        hook.return_value.get_newbuilding_name.return_value = "name"
        connection = Connection(conn_id=mod.CIAN_CONN_ID, conn_type="http", login="123")

        with patch.object(mod, "BASE_DIR", str(tmp_path)), \
             patch.object(builder_reports, "CianHook", hook), \
             patch.object(BaseHook, "get_connection", return_value=connection), \
             patch.object(mod, "GCSHook"), \
             patch.object(mod, "BigQueryHook"), \
             patch.object(mod, "S3Hook"):
            result = process_date(date="2024-01-01", run_id="run1")

        # The configured owner may hold characters the operator replaces.
        owner_segment = builder_reports._DAG_ID_UNSAFE_RE.sub("_", f"adhoc_{DEFAULT_OWNER}")
        assert os.path.relpath(result, tmp_path).split(os.sep) == [
            mod.DAG_ID,
            owner_segment,
            "123",
            "run1",
            "2024-01-01.json",
        ]
        assert os.path.isfile(result)

    def test_empty_day_skips_all_uploads(self):
        """When execute() returns None, no GCS/BigQuery/S3 upload happens."""
        mod = _import_dag_module()
        process_date = _get_callable(mod, "process_date")

        op_cls = MagicMock(name="CianBuilderReportsOperator")
        op_cls.return_value.execute.return_value = None

        gcs_hook = MagicMock(name="GCSHook")
        bq_hook = MagicMock(name="BigQueryHook")
        s3_hook = MagicMock(name="S3Hook")

        with patch.object(mod, "CianBuilderReportsOperator", op_cls), \
             patch.object(mod, "GCSHook", gcs_hook), \
             patch.object(mod, "BigQueryHook", bq_hook), \
             patch.object(mod, "S3Hook", s3_hook):
            result = process_date(date="2024-01-01", run_id="run1")

        assert result is None
        # No uploads whatsoever for an empty day.
        gcs_hook.assert_not_called()
        bq_hook.assert_not_called()
        s3_hook.assert_not_called()

    def test_non_empty_day_uploads_and_uses_result_path(self):
        """When execute() returns a dict, all three uploads run using result['path']."""
        mod = _import_dag_module()
        process_date = _get_callable(mod, "process_date")

        local_path = "/tmp/cian/run1/2024-01-01.json"
        op_cls = MagicMock(name="CianBuilderReportsOperator")
        op_cls.return_value.execute.return_value = {
            "date": "2024-01-01",
            "path": local_path,
        }

        gcs_hook = MagicMock(name="GCSHook")
        bq_hook = MagicMock(name="BigQueryHook")
        s3_hook = MagicMock(name="S3Hook")

        with patch.object(mod, "CianBuilderReportsOperator", op_cls), \
             patch.object(mod, "GCSHook", gcs_hook), \
             patch.object(mod, "BigQueryHook", bq_hook), \
             patch.object(mod, "S3Hook", s3_hook):
            result = process_date(date="2024-01-01", run_id="run1")

        assert result == local_path

        # The operator has no DAG here, so the DAG name goes in through base_dir.
        assert op_cls.call_args.kwargs["base_dir"] == os.path.join(mod.BASE_DIR, mod.DAG_ID)
        assert _get_dag_obj(mod).dag_id == mod.DAG_ID

        # All three uploads happened.
        gcs_hook.assert_called_once()
        bq_hook.assert_called_once()
        s3_hook.assert_called_once()

        # GCS upload uses the path returned by execute()["path"].
        _, gcs_kwargs = gcs_hook.return_value.upload.call_args
        assert gcs_kwargs["filename"] == local_path

        # BQ load reads from the gs:// staging URI and targets the day partition.
        bq_call = bq_hook.return_value.get_client.return_value.load_table_from_uri.call_args
        gs_uri, table = bq_call.args[0], bq_call.args[1]
        assert gs_uri.startswith("gs://")
        assert gs_uri.endswith("2024-01-01.json")
        assert "/run1/" in gs_uri  # safe_id(run_id) interpolated into the staging path
        assert table.endswith("$20240101")  # ${date_compact} partition decorator
        assert "job_config" in bq_call.kwargs

        # S3 upload uses the path returned by execute()["path"].
        _, s3_kwargs = s3_hook.return_value.load_file.call_args
        assert s3_kwargs["filename"] == local_path
