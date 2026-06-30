from __future__ import annotations

import csv
import json
import os
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest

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
        "object_name": "Object A",
        "incoming_phone": "+70000000001",
        "internal_phone": "+70000000002",
        "wait_duration": 5,
        "call_duration": 60,
        "revenue": revenue,
        "object_type": "SELL",
        "campaign_tariff": "MAXIMUM",
        "client_tariff": "EXTENDED",
        "is_targeted": revenue > 0,
    }


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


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
    assert reader.fieldnames == _CSV_FIELDS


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
    # Expect: safe_run_id / date.json — 2 parts, not 3
    assert len(parts) == 2


def test_operator_passes_account_id_to_hook(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), account_id="my_acc")
    with patch(
        "airflow_provider_yandex_realty.operators.calls.YandexRealtyHook"
    ) as MockHook:
        MockHook.return_value.get_calls.return_value = []
        op.execute(_make_context())
    MockHook.assert_called_once_with(conn_id="yandex_realty_test", account_id="my_acc")


def test_operator_drops_records_with_date_none(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    records = [{**_make_record("2026-06-01"), "date": None}, _make_record("2026-06-02")]

    with patch.object(YandexRealtyHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 1
    assert result[0]["date"] == "2026-06-02"


def test_snapshot_ts_added_to_json(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="json", add_snapshot_ts=True)
    records = [_make_record("2026-06-01"), _make_record("2026-06-01")]

    with patch.object(YandexRealtyHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    path = result[0]["path"]
    lines = open(path, encoding="utf-8").read().splitlines()
    assert len(lines) == 2
    for line in lines:
        assert json.loads(line)["snapshot_ts"] == "2026-06-01T12:00:00"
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
    assert reader.fieldnames == _CSV_FIELDS
    assert len(rows) == 1
    # result still reports snapshot_ts even though the CSV does not carry it
    assert result[0]["snapshot_ts"] == "2026-06-01T12:00:00"


def test_csv_fields_match_call_fields():
    assert _CSV_FIELDS == list(CALL_FIELDS)
    assert "snapshot_ts" not in _CSV_FIELDS
