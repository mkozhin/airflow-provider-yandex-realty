from __future__ import annotations

import csv
import json
import os
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import PropertyMock, patch

import pytest
from airflow.models import DAG

from airflow_provider_yandex_realty.hooks.yandex_realty import CALL_FIELDS, YandexRealtyHook
from airflow_provider_yandex_realty.operators.calls import (
    YandexRealtyCallsOperator,
    _CSV_FIELDS,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_operator(**kwargs) -> YandexRealtyCallsOperator:
    defaults = dict(
        conn_id="yandex_realty_test",
        date_from="2026-06-01",
        date_to="2026-06-03",
        task_id="test_task",
    )
    defaults.update(kwargs)
    return YandexRealtyCallsOperator(**defaults)


def _make_context(run_id: str = "manual__2026-06-01T00:00:00+00:00") -> dict:
    return {
        "run_id": run_id,
        "dag_run": SimpleNamespace(start_date=datetime(2026, 6, 1, 12, 0, 0)),
    }


def _make_record(date: str, revenue: int = 100) -> dict:
    return {
        "call_datetime": f"{date}T10:00:00",
        "date": date,
        "account_id": "client-xyz",
        "object_name": "Object A",
        "incoming_phone": "+70000000001",
        "internal_phone": "+70000000002",
        "wait_duration": 5,
        "call_duration": 60,
        "revenue": revenue,
        "object_type": "SELL",
        "campaign_tariff": "MAXIMUM",
        "client_tariff": "EXTENDED",
        "complaint_status": None,
        "complaint_refund_amount": None,
        "is_targeted": revenue > 0,
    }


def _raw_call(**overrides) -> dict:
    """A raw API call item, as returned by the Yandex Realty calls endpoint."""
    call = {
        "timestamp": "2026-06-01T10:00:00",
        "objectName": "Object A",
        "incomingPhone": "+70000000001",
        "internalPhone": "+70000000002",
        "waitDuration": 5,
        "callDuration": 60,
        "revenue": 100,
        "objectType": "SELL",
        "campaignTariff": "MAXIMUM",
        "clientTariff": "EXTENDED",
    }
    call.update(overrides)
    return call


def _read_complaint_cells(path: str, output_format: str) -> list[tuple[object, object]]:
    """(complaint_status, complaint_refund_amount) per written row."""
    with open(path, encoding="utf-8", newline="") as f:
        if output_format == "json":
            rows = [json.loads(line) for line in f.read().splitlines()]
        else:
            rows = list(csv.DictReader(f))
    return [(r["complaint_status"], r["complaint_refund_amount"]) for r in rows]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_make_record_keys_match_call_fields():
    assert list(_make_record("2026-06-01").keys()) == list(CALL_FIELDS)


def test_operator_execute_multi_day(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    # Reverse date order to exercise sorted() in execute()
    records = [
        _make_record("2026-06-03"),
        _make_record("2026-06-01"),
        _make_record("2026-06-02"),
    ]

    with patch.object(YandexRealtyHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 3
    assert [r["date"] for r in result] == ["2026-06-01", "2026-06-02", "2026-06-03"]
    for entry in result:
        assert os.path.exists(entry["path"])
        assert entry["snapshot_ts"] is None


def test_operator_execute_empty(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    with patch.object(YandexRealtyHook, "get_calls", return_value=[]):
        result = op.execute(_make_context())
    assert result == []


def test_operator_file_contents_json(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="json")
    records = [_make_record("2026-06-01", revenue=0), _make_record("2026-06-01", revenue=500)]

    with patch.object(YandexRealtyHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    path = result[0]["path"]
    lines = open(path, encoding="utf-8").read().splitlines()
    assert len(lines) == 2
    first = json.loads(lines[0])
    assert first["date"] == "2026-06-01"
    assert first["revenue"] == 0
    assert first["is_targeted"] is False
    # account_id is present and positioned right after date.
    assert first["account_id"] == "client-xyz"
    assert "client_id" not in first
    keys = list(first.keys())
    assert keys[keys.index("date") + 1] == "account_id"
    second = json.loads(lines[1])
    assert second["is_targeted"] is True


def test_operator_csv_output(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="csv")
    record = _make_record("2026-06-01", revenue=42)

    with patch.object(YandexRealtyHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    assert path.endswith(".csv")
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    assert len(rows) == 1
    assert rows[0]["date"] == "2026-06-01"
    assert rows[0]["revenue"] == "42"
    assert rows[0]["account_id"] == "client-xyz"
    assert "client_id" not in reader.fieldnames
    assert reader.fieldnames == _CSV_FIELDS
    # account_id column sits immediately after date.
    assert reader.fieldnames[reader.fieldnames.index("date") + 1] == "account_id"


def test_operator_invalid_format():
    with pytest.raises(ValueError, match="output_format"):
        _make_operator(output_format="xlsx")


def test_operator_path_with_account_id(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), account_id="103575674")
    record = _make_record("2026-06-01")

    with patch.object(YandexRealtyHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    assert "103575674" in result[0]["path"]


def test_operator_path_without_account_id(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), account_id=None)
    record = _make_record("2026-06-01")

    with patch.object(YandexRealtyHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    relative = os.path.relpath(result[0]["path"], str(tmp_path))
    parts = relative.split(os.sep)
    # Expect: dag_id / safe_run_id / date.json — 3 parts (no account_id segment)
    assert len(parts) == 3


def test_operator_passes_account_id_to_hook(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), account_id="my_acc")
    with patch(
        "airflow_provider_yandex_realty.operators.calls.YandexRealtyHook"
    ) as MockHook:
        MockHook.return_value.get_calls.return_value = []
        op.execute(_make_context())
    MockHook.assert_called_once_with(conn_id="yandex_realty_test", account_id="my_acc")
    # execute must pass the operator's date_from/date_to straight through.
    MockHook.return_value.get_calls.assert_called_once_with("2026-06-01", "2026-06-03")


def test_operator_drops_records_with_date_none(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    records = [{**_make_record("2026-06-01"), "date": None}, _make_record("2026-06-02")]

    with patch.object(YandexRealtyHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 1
    assert result[0]["date"] == "2026-06-02"


def test_malicious_date_cannot_escape_base_dir(tmp_path):
    # A separator-containing date (upstream API timestamp[:10]) must be
    # sanitized so the written file stays under base_dir.
    op = _make_operator(base_dir=str(tmp_path))
    record = {**_make_record("2026-06-01"), "date": "../../etc/passwd"}

    with patch.object(YandexRealtyHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    assert os.path.commonpath([str(tmp_path), os.path.abspath(path)]) == str(tmp_path)
    assert ".." not in os.path.relpath(path, str(tmp_path)).split(os.sep)


def test_snapshot_ts_added_to_json(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="json", add_snapshot_ts=True)
    records = [_make_record("2026-06-01"), _make_record("2026-06-01")]

    with patch.object(YandexRealtyHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    path = result[0]["path"]
    lines = open(path, encoding="utf-8").read().splitlines()
    assert len(lines) == 2
    for line in lines:
        parsed = json.loads(line)
        assert parsed["snapshot_ts"] == "2026-06-01T12:00:00"
        # account_id sits at position 3 (right after date); snapshot_ts is last.
        keys = list(parsed.keys())
        assert keys[keys.index("date") + 1] == "account_id"
        assert keys[-1] == "snapshot_ts"
    assert result[0]["snapshot_ts"] == "2026-06-01T12:00:00"


def test_snapshot_ts_not_added_by_default(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="json")
    record = _make_record("2026-06-01")

    with patch.object(YandexRealtyHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    parsed = json.loads(open(result[0]["path"], encoding="utf-8").readline())
    assert "snapshot_ts" not in parsed
    assert result[0]["snapshot_ts"] is None


def test_snapshot_ts_not_added_to_csv(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="csv", add_snapshot_ts=True)
    record = _make_record("2026-06-01")

    with patch.object(YandexRealtyHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    assert "snapshot_ts" not in reader.fieldnames
    # account_id IS carried in CSV even though snapshot_ts is not.
    assert "account_id" in reader.fieldnames
    assert rows[0]["account_id"] == "client-xyz"
    assert reader.fieldnames == _CSV_FIELDS
    assert len(rows) == 1
    # result still reports snapshot_ts even though the CSV does not carry it
    assert result[0]["snapshot_ts"] == "2026-06-01T12:00:00"


def test_csv_header_matches_mapped_record_keys(tmp_path):
    # The written CSV header must match the keys produced by the hook's
    # _map_record (the actual mapped-record schema), not just a self-reference.
    mapped = YandexRealtyHook(conn_id="x")._map_record(_raw_call(), client_id="client-xyz")

    op = _make_operator(base_dir=str(tmp_path), output_format="csv")
    with patch.object(YandexRealtyHook, "get_calls", return_value=[mapped]):
        result = op.execute(_make_context())

    with open(result[0]["path"], encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        list(reader)
    assert reader.fieldnames == list(mapped.keys())
    assert "snapshot_ts" not in reader.fieldnames


@pytest.mark.parametrize(
    ("output_format", "expected"),
    [
        # JSON keeps the API value and writes null for a call without a complaint.
        ("json", [("accepted", 350), (None, None)]),
        # CSV writes values as text and empty cells for a call without a complaint.
        ("csv", [("accepted", "350"), ("", "")]),
    ],
)
def test_operator_complaint_fields_from_mapped_records(tmp_path, output_format, expected):
    hook = YandexRealtyHook(conn_id="x")
    mapped = [
        hook._map_record(
            _raw_call(complaint={"status": "accepted", "refundAmount": 350}),
            client_id="client-xyz",
        ),
        hook._map_record(_raw_call(), client_id="client-xyz"),
    ]

    op = _make_operator(base_dir=str(tmp_path), output_format=output_format)
    with patch.object(YandexRealtyHook, "get_calls", return_value=mapped):
        result = op.execute(_make_context())

    assert _read_complaint_cells(result[0]["path"], output_format) == expected


# ---------------------------------------------------------------------------
# dag_id in the output path
# ---------------------------------------------------------------------------


def _run_path(op, run_id: str) -> str:
    with patch.object(YandexRealtyHook, "get_calls", return_value=[_make_record("2026-06-01")]):
        return op.execute(_make_context(run_id))[0]["path"]


def test_path_segments_with_and_without_account_id(tmp_path):
    run_id = "manual__2026-01-01T05:40:00.123+00:00"
    with DAG("dag_a", start_date=datetime(2026, 1, 1), schedule=None):
        op_acc = _make_operator(base_dir=str(tmp_path), account_id="acc1", task_id="t1")
        op_no = _make_operator(base_dir=str(tmp_path), task_id="t2")

    safe_run = "manual__2026-01-01T05_40_00_123_00_00"
    rel = os.path.relpath(_run_path(op_acc, run_id), str(tmp_path)).split(os.sep)
    assert rel == ["dag_a", "acc1", safe_run, "2026-06-01.json"]
    rel = os.path.relpath(_run_path(op_no, run_id), str(tmp_path)).split(os.sep)
    assert rel == ["dag_a", safe_run, "2026-06-01.json"]


def test_dag_ids_differing_by_dot_get_different_folders(tmp_path):
    with DAG("a.b", start_date=datetime(2026, 1, 1), schedule=None):
        op_dot = _make_operator(base_dir=str(tmp_path))
    with DAG("a_b", start_date=datetime(2026, 1, 1), schedule=None):
        op_us = _make_operator(base_dir=str(tmp_path))

    path_dot = _run_path(op_dot, "run1")
    path_us = _run_path(op_us, "run1")
    assert os.path.relpath(path_dot, str(tmp_path)).split(os.sep)[0] == "a.b"
    assert os.path.relpath(path_us, str(tmp_path)).split(os.sep)[0] == "a_b"
    assert os.path.dirname(path_dot) != os.path.dirname(path_us)


@pytest.mark.parametrize("bad_dag_id", [".", "..", "dag_a\n"])
def test_invalid_dag_id_raises_before_hook_creation(tmp_path, bad_dag_id):
    op = _make_operator(base_dir=str(tmp_path))
    with patch.object(
        type(op), "dag_id", new_callable=PropertyMock, return_value=bad_dag_id
    ), patch("airflow_provider_yandex_realty.operators.calls.YandexRealtyHook") as MockHook:
        with pytest.raises(ValueError, match="dag_id"):
            op.execute(_make_context())
    MockHook.assert_not_called()


@pytest.mark.parametrize("bad_dag_id", [".", ".."])
def test_build_path_rejects_dot_dag_ids(tmp_path, bad_dag_id):
    op = _make_operator(base_dir=str(tmp_path))
    with patch.object(type(op), "dag_id", new_callable=PropertyMock, return_value=bad_dag_id):
        with pytest.raises(ValueError, match="dag_id"):
            op._build_path("run1", "2026-06-01")


def test_unsafe_dag_id_characters_are_replaced(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    with patch.object(type(op), "dag_id", new_callable=PropertyMock, return_value="a b/c"):
        path = _run_path(op, "run1")
    assert os.path.relpath(path, str(tmp_path)).split(os.sep)[0] == "a_b_c"


def test_operator_without_dag_uses_adhoc_owner_segment(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), owner="a b/c")
    path = _run_path(op, "run1")
    assert os.path.relpath(path, str(tmp_path)).split(os.sep)[0] == "adhoc_a_b_c"


def test_different_dags_do_not_share_run_folder(tmp_path):
    with DAG("dag_a", start_date=datetime(2026, 1, 1), schedule=None):
        op_a = _make_operator(base_dir=str(tmp_path), account_id="acc1")
    with DAG("dag_b", start_date=datetime(2026, 1, 1), schedule=None):
        op_b = _make_operator(base_dir=str(tmp_path), account_id="acc1")

    path_a = _run_path(op_a, "scheduled__2026-01-01")
    path_b = _run_path(op_b, "scheduled__2026-01-01")
    assert os.path.dirname(path_a) != os.path.dirname(path_b)
    assert os.path.exists(path_a) and os.path.exists(path_b)
