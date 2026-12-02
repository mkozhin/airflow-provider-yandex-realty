"""Smoke tests: multi-account example DAG imports without errors."""

from __future__ import annotations

import importlib
import sys
import types
from unittest.mock import MagicMock, patch

from airflow.models.baseoperator import BaseOperator

from airflow_provider_yandex_realty.accounts import Account

_MOD_NAME = "examples.bq_and_s3_multi_account_dag"
# The DAG module calls list_accounts at import time (module-level code inside the @dag body runs
# when the trailing `yandex_realty_to_bq_and_s3_multi_account()` call executes the decorated
# function). Patching the source function ensures the mock is bound before import.
_PATCH_TARGET = "airflow_provider_yandex_realty.accounts.list_accounts"

# Provider sub-packages not installed in the test environment.
# NOTE: do NOT include "airflow.providers" — it is a real namespace package.
_MISSING_PROVIDERS = [
    "airflow.providers.amazon",
    "airflow.providers.amazon.aws",
    "airflow.providers.amazon.aws.transfers",
    "airflow.providers.amazon.aws.transfers.local_to_s3",
    "airflow.providers.google",
    "airflow.providers.google.cloud",
    "airflow.providers.google.cloud.hooks",
    "airflow.providers.google.cloud.hooks.gcs",
    "airflow.providers.google.cloud.transfers",
    "airflow.providers.google.cloud.transfers.gcs_to_bigquery",
    "airflow.providers.google.cloud.transfers.local_to_gcs",
]


class _StubPartial:
    """Mimics `Operator.partial(...)` and returns a real task on `expand_kwargs`."""

    def __init__(self, task_id: str):
        self.task_id = task_id

    def expand_kwargs(self, _kwargs):
        return _StubOperator(task_id=self.task_id)


class _StubOperator(BaseOperator):
    """Real BaseOperator so that the DAG graph (upstream ids) can be inspected."""

    @classmethod
    def partial(cls, task_id: str, **_kwargs):
        return _StubPartial(task_id)


def _make_provider_stubs() -> dict[str, types.ModuleType]:
    """Build a dict of stub modules to inject into sys.modules."""
    stubs: dict[str, types.ModuleType] = {}

    for name in _MISSING_PROVIDERS:
        if name in sys.modules:
            continue
        mod = types.ModuleType(name)
        stubs[name] = mod

    def _get(name: str) -> types.ModuleType:
        return stubs.get(name, sys.modules.get(name, types.ModuleType(name)))

    gcs_mod = _get("airflow.providers.google.cloud.hooks.gcs")
    gcs_mod.GCSHook = MagicMock(name="GCSHook")

    gcs_to_bq_mod = _get("airflow.providers.google.cloud.transfers.gcs_to_bigquery")
    gcs_to_bq_mod.GCSToBigQueryOperator = type("GCSToBigQueryOperator", (_StubOperator,), {})

    local_to_gcs_mod = _get("airflow.providers.google.cloud.transfers.local_to_gcs")
    local_to_gcs_mod.LocalFilesystemToGCSOperator = type(
        "LocalFilesystemToGCSOperator", (_StubOperator,), {}
    )

    s3_mod = _get("airflow.providers.amazon.aws.transfers.local_to_s3")
    s3_mod.LocalFilesystemToS3Operator = type("LocalFilesystemToS3Operator", (_StubOperator,), {})

    return stubs


def _import_dag_module(mock_accounts: list[Account]):
    """Import (or re-import) the multi-account DAG module with mocked providers
    and a mocked list_accounts function.

    Removes the cached module so that module-level code re-runs each time.
    """
    sys.modules.pop(_MOD_NAME, None)

    stubs = _make_provider_stubs()
    previously_absent = [k for k in stubs if k not in sys.modules]
    sys.modules.update(stubs)

    try:
        with patch(_PATCH_TARGET, return_value=mock_accounts):
            mod = importlib.import_module(_MOD_NAME)
    finally:
        for k in previously_absent:
            sys.modules.pop(k, None)

    return mod


def _get_dag_obj(mod):
    """Return the actual DAG object from a @dag-decorated callable."""
    decorated = mod.yandex_realty_to_bq_and_s3_multi_account
    if hasattr(decorated, "dag"):
        return decorated.dag
    return decorated()


class TestMultiAccountDagImport:
    """Smoke tests: DAG imports without errors."""

    def test_dag_imports_with_empty_accounts(self):
        """DAG imports successfully when list_accounts returns []."""
        mod = _import_dag_module([])
        assert hasattr(mod, "yandex_realty_to_bq_and_s3_multi_account")

    def test_dag_imports_with_two_accounts(self):
        """DAG imports successfully when list_accounts returns two accounts."""
        accounts = [Account(id="aa"), Account(id="bb")]
        mod = _import_dag_module(accounts)
        assert hasattr(mod, "yandex_realty_to_bq_and_s3_multi_account")

    def test_dag_imports_does_not_raise_on_empty_connection(self):
        """DAG import must not raise when list_accounts returns [] (empty/missing connection)."""
        mod = _import_dag_module([])
        assert mod.yandex_realty_to_bq_and_s3_multi_account is not None

    def test_bq_schema_has_16_fields(self):
        """BQ_SCHEMA must contain exactly 16 fields (15 CALL_FIELDS + snapshot_ts)."""
        from airflow_provider_yandex_realty.hooks.yandex_realty import CALL_FIELDS

        mod = _import_dag_module([])
        assert len(mod.BQ_SCHEMA) == 16
        # Names and order pinned: verifies account_id presence/position too.
        assert [f["name"] for f in mod.BQ_SCHEMA] == list(CALL_FIELDS) + ["snapshot_ts"]
        # Public column name pinned independently of CALL_FIELDS: the export
        # column is account_id (position 3, right after date), not client_id.
        bq_names = [f["name"] for f in mod.BQ_SCHEMA]
        assert bq_names[2] == "account_id"
        assert "client_id" not in set(bq_names)

    def test_bq_schema_complaint_column_types(self):
        """Complaint columns: status is STRING, refund amount is FLOAT (rubles, like revenue).

        Both are NULLABLE so rows of calls without a complaint load.
        """
        mod = _import_dag_module([])
        by_name = {f["name"]: f for f in mod.BQ_SCHEMA}
        assert by_name["complaint_status"]["type"] == "STRING"
        assert by_name["complaint_refund_amount"]["type"] == "FLOAT"
        assert by_name["complaint_status"]["mode"] == "NULLABLE"
        assert by_name["complaint_refund_amount"]["mode"] == "NULLABLE"

    def test_bq_schema_includes_snapshot_ts(self):
        """BQ_SCHEMA must include the snapshot_ts column for historical accumulation."""
        mod = _import_dag_module([])
        names = {f["name"] for f in mod.BQ_SCHEMA}
        assert "snapshot_ts" in names


class TestMultiAccountDagTaskGroups:
    """Verify that TaskGroups are created for each account."""

    def test_no_task_groups_when_accounts_empty(self):
        """When accounts is [], the DAG body has no cabinet_* TaskGroups."""
        mod = _import_dag_module([])
        dag_obj = _get_dag_obj(mod)
        task_group_ids = set(dag_obj.task_group_dict.keys())
        cabinet_groups = [tgid for tgid in task_group_ids if tgid.startswith("cabinet_")]
        assert cabinet_groups == []

    def test_two_task_groups_for_two_accounts(self):
        """When two accounts are present, two TaskGroups are created."""
        accounts = [Account(id="aa"), Account(id="bb")]
        mod = _import_dag_module(accounts)
        dag_obj = _get_dag_obj(mod)

        task_group_ids = set(dag_obj.task_group_dict.keys())
        assert "cabinet_aa" in task_group_ids
        assert "cabinet_bb" in task_group_ids

    def test_task_group_ids_match_sanitized_account_ids(self):
        """TaskGroup ids use sanitized account ids."""
        accounts = [Account(id="a.b"), Account(id="c/d")]
        mod = _import_dag_module(accounts)
        dag_obj = _get_dag_obj(mod)

        task_group_ids = set(dag_obj.task_group_dict.keys())
        assert "cabinet_a_b" in task_group_ids
        assert "cabinet_c_d" in task_group_ids


def _cleanup_callable(mod, account_id: str = "aa"):
    dag_obj = _get_dag_obj(mod)
    return dag_obj.get_task(f"cabinet_{account_id}.cleanup").python_callable


class TestMultiAccountDagCleanup:
    """cleanup removes the run folders taken from the `path` values of collect."""

    def test_removes_all_folders_from_paths_and_keeps_neighbour(self, tmp_path):
        mod = _import_dag_module([Account(id="aa")])
        cleanup = _cleanup_callable(mod)

        dir_1 = tmp_path / "dag_a" / "aa" / "run_1"
        dir_2 = tmp_path / "dag_a" / "bb" / "run_1"
        neighbour = tmp_path / "dag_b" / "aa" / "run_1"
        sibling_run = tmp_path / "dag_a" / "aa" / "run_2"
        for d in (dir_1, dir_2, neighbour, sibling_run):
            d.mkdir(parents=True)
            (d / "2026-01-01.json").write_text("{}")

        cleanup([
            {"path": str(dir_1 / "2026-01-01.json"), "date": "2026-01-01"},
            {"path": str(dir_1 / "2026-01-02.json"), "date": "2026-01-02"},
            {"path": str(dir_2 / "2026-01-01.json"), "date": "2026-01-01"},
        ])

        assert not dir_1.exists()
        assert not dir_2.exists()
        assert (neighbour / "2026-01-01.json").exists()
        assert (sibling_run / "2026-01-01.json").exists()

    def test_none_and_empty_results_do_not_call_rmtree(self):
        mod = _import_dag_module([Account(id="aa")])
        cleanup = _cleanup_callable(mod)

        with patch.object(mod.shutil, "rmtree") as rmtree:
            cleanup(None)
            cleanup([])

        rmtree.assert_not_called()

    def test_missing_folder_is_ignored_and_neighbour_stays(self, tmp_path):
        mod = _import_dag_module([Account(id="aa")])
        cleanup = _cleanup_callable(mod)

        neighbour = tmp_path / "dag_b" / "aa" / "run_1"
        neighbour.mkdir(parents=True)
        sibling_run = tmp_path / "dag_a" / "aa" / "run_2"
        sibling_run.mkdir(parents=True)
        missing = tmp_path / "dag_a" / "aa" / "run_1"

        cleanup([{"path": str(missing / "2026-01-01.json"), "date": "2026-01-01"}])

        assert neighbour.exists()
        assert sibling_run.exists()
        assert (tmp_path / "dag_a" / "aa").exists()

    def test_cleanup_trigger_rule_and_upstreams(self):
        mod = _import_dag_module([Account(id="aa")])
        dag_obj = _get_dag_obj(mod)
        task = dag_obj.get_task("cabinet_aa.cleanup")

        assert task.trigger_rule == "all_done"
        assert {
            "cabinet_aa.upload_gcs",
            "cabinet_aa.load_bq",
            "cabinet_aa.upload_s3",
        } <= task.upstream_task_ids
