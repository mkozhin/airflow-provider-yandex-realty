from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException
from airflow.models import Connection

from airflow_provider_yandex_realty.accounts import AccountAuth
from airflow_provider_yandex_realty.hooks.yandex_realty import (
    CALL_FIELDS,
    YandexRealtyHook,
    _BACKOFF_DELAYS,
    _PAGE_SLEEP,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


_AUTH = AccountAuth(
    x_authorization="partner-key",
    token="y0__tok",
    client_id="103575674",
    agency_id="417938",
)


def _make_hook(account_id: str | None = None) -> YandexRealtyHook:
    """Hook whose auth cache is pre-populated (no get_connection needed)."""
    hook = YandexRealtyHook(conn_id="yr_test", account_id=account_id)
    hook._auth = _AUTH
    return hook


def _mock_response(status_code: int, json_data: dict | None = None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data if json_data is not None else {}
    resp.text = str(json_data)
    return resp


_UNSET = object()


def _sample_call(
    timestamp: str | None = "2026-06-09T10:00:00+03:00",
    revenue: float | None = 1500.0,
    complaint: object = _UNSET,
) -> dict:
    """Raw API call dict; the ``complaint`` key is included only when passed."""
    call = {
        "timestamp": timestamp,
        "objectName": "ЖК Пример",
        "incomingPhone": "+79001234567",
        "internalPhone": "+74951234567",
        "waitDuration": 5,
        "callDuration": 120,
        "revenue": revenue,
        "objectType": "FLAT",
        "campaignTariff": "MAXIMUM",
        "clientTariff": "PREMIUM",
    }
    if complaint is not _UNSET:
        call["complaint"] = complaint
    return call


# ---------------------------------------------------------------------------
# _map_record
# ---------------------------------------------------------------------------


class TestMapRecord:
    def test_call_fields_literal_order(self):
        # Pins the public column order: complaint columns sit between
        # client_tariff and is_targeted; is_targeted is last.
        assert CALL_FIELDS == (
            "call_datetime",
            "date",
            "account_id",
            "object_name",
            "incoming_phone",
            "internal_phone",
            "wait_duration",
            "call_duration",
            "revenue",
            "object_type",
            "campaign_tariff",
            "client_tariff",
            "complaint_status",
            "complaint_refund_amount",
            "is_targeted",
        )

    def test_full_record_15_fields(self):
        hook = _make_hook()
        record = hook._map_record(
            _sample_call(complaint={"status": "accepted", "refundAmount": 1500}),
            client_id="103575674",
        )
        assert len(record) == 15
        assert list(record.keys()) == list(CALL_FIELDS)
        assert record["call_datetime"] == "2026-06-09T10:00:00+03:00"
        assert record["date"] == "2026-06-09"
        # account_id sits right after date (order already pinned by CALL_FIELDS).
        assert record["account_id"] == "103575674"
        # Old export column name must be gone (belt & suspenders — key order is
        # already pinned by ``list(record.keys()) == list(CALL_FIELDS)`` above).
        assert "client_id" not in record
        assert record["object_name"] == "ЖК Пример"
        assert record["incoming_phone"] == "+79001234567"
        assert record["internal_phone"] == "+74951234567"
        assert record["wait_duration"] == 5
        assert record["call_duration"] == 120
        assert record["revenue"] == 1500.0
        assert record["object_type"] == "FLAT"
        assert record["campaign_tariff"] == "MAXIMUM"
        assert record["client_tariff"] == "PREMIUM"
        assert record["complaint_status"] == "accepted"
        assert record["complaint_refund_amount"] == 1500
        assert record["is_targeted"] is True

    def test_is_targeted_true_when_revenue_positive(self):
        hook = _make_hook()
        assert (
            hook._map_record(_sample_call(revenue=0.01), client_id="c")["is_targeted"]
            is True
        )

    def test_is_targeted_false_when_revenue_zero(self):
        hook = _make_hook()
        assert (
            hook._map_record(_sample_call(revenue=0), client_id="c")["is_targeted"]
            is False
        )

    def test_is_targeted_false_when_revenue_none(self):
        hook = _make_hook()
        assert (
            hook._map_record(_sample_call(revenue=None), client_id="c")["is_targeted"]
            is False
        )

    def test_date_none_when_timestamp_none(self):
        hook = _make_hook()
        record = hook._map_record(_sample_call(timestamp=None), client_id="c")
        assert record["call_datetime"] is None
        assert record["date"] is None

    def test_missing_fields_no_exception(self):
        hook = _make_hook()
        record = hook._map_record({}, client_id="c")
        assert record["call_datetime"] is None
        assert record["date"] is None
        assert record["object_name"] is None
        assert record["is_targeted"] is False

    def test_non_numeric_revenue_no_exception(self):
        # A malformed (string) revenue must not raise; is_targeted falls to False.
        hook = _make_hook()
        record = hook._map_record(_sample_call(revenue="lots"), client_id="c")
        assert record["revenue"] == "lots"
        assert record["is_targeted"] is False

    def test_non_str_timestamp_no_exception(self):
        # A malformed (non-str) timestamp must not raise; date falls to None.
        hook = _make_hook()
        record = hook._map_record(_sample_call(timestamp=1234567890), client_id="c")
        assert record["call_datetime"] == 1234567890
        assert record["date"] is None

    @pytest.mark.parametrize("status", ["rejected", "in_review"])
    def test_complaint_without_refund(self, status):
        hook = _make_hook()
        record = hook._map_record(
            _sample_call(complaint={"status": status}), client_id="c"
        )
        assert record["complaint_status"] == status
        assert record["complaint_refund_amount"] is None

    def test_complaint_refund_without_status(self):
        hook = _make_hook()
        record = hook._map_record(
            _sample_call(complaint={"refundAmount": 500}), client_id="c"
        )
        assert record["complaint_status"] is None
        assert record["complaint_refund_amount"] == 500

    @pytest.mark.parametrize(
        "complaint",
        [
            {"status": "cancelled", "refundAmount": 700},
            {"status": 1, "refundAmount": "700"},
            {"status": "accepted", "refundAmount": 700.5},
        ],
    )
    def test_complaint_values_passed_as_is(self, complaint):
        # No type coercion: values reach the record exactly as the API sent them.
        hook = _make_hook()
        record = hook._map_record(_sample_call(complaint=complaint), client_id="c")
        assert record["complaint_status"] == complaint["status"]
        assert record["complaint_refund_amount"] == complaint["refundAmount"]

    def test_complaint_extra_keys_dropped(self):
        hook = _make_hook()
        record = hook._map_record(
            _sample_call(
                complaint={"status": "accepted", "refundAmount": 1, "comment": "late"}
            ),
            client_id="c",
        )
        assert list(record.keys()) == list(CALL_FIELDS)
        assert record["complaint_status"] == "accepted"
        assert record["complaint_refund_amount"] == 1

    def test_complaint_key_absent(self):
        hook = _make_hook()
        record = hook._map_record(_sample_call(), client_id="c")
        assert record["complaint_status"] is None
        assert record["complaint_refund_amount"] is None

    @pytest.mark.parametrize("complaint", [None, "x", [], 42, {}])
    def test_complaint_null_malformed_or_empty(self, complaint):
        # A null, non-dict or empty complaint must not raise; both columns fall to None.
        hook = _make_hook()
        record = hook._map_record(_sample_call(complaint=complaint), client_id="c")
        assert list(record.keys()) == list(CALL_FIELDS)
        assert record["complaint_status"] is None
        assert record["complaint_refund_amount"] is None

    @pytest.mark.parametrize(
        ("revenue", "complaint", "expected"),
        [
            (1500.0, {"status": "accepted", "refundAmount": 1500}, True),
            (0, {"status": "accepted", "refundAmount": 1500}, False),
            (0, {"status": "rejected"}, False),
        ],
    )
    def test_is_targeted_independent_of_complaint(self, revenue, complaint, expected):
        # is_targeted follows revenue > 0 only; the complaint does not affect it.
        hook = _make_hook()
        record = hook._map_record(
            _sample_call(revenue=revenue, complaint=complaint), client_id="c"
        )
        assert record["is_targeted"] is expected


# ---------------------------------------------------------------------------
# _make_request
# ---------------------------------------------------------------------------


class TestMakeRequest:
    def test_request_headers_and_params(self):
        hook = _make_hook()
        ok = _mock_response(200, {"totalPages": 1, "calls": []})
        with patch("requests.get", return_value=ok) as mock_get:
            hook._make_request(_AUTH, 2, "2026-06-01", "2026-06-09", page_size=50)
        kwargs = mock_get.call_args.kwargs
        assert kwargs["headers"]["X-Authorization"] == "partner-key"
        assert kwargs["headers"]["Authorization"] == "OAuth y0__tok"
        assert kwargs["timeout"] == 30
        assert kwargs["params"] == {
            "clientId": "103575674",
            "agencyId": "417938",
            "fromDate": "2026-06-01",
            "toDate": "2026-06-09",
            "pageNum": 2,
            "pageSize": 50,
        }

    def test_401_raises(self):
        hook = _make_hook()
        resp = _mock_response(401)
        with patch("requests.get", return_value=resp):
            with pytest.raises(AirflowException, match="401"):
                hook._make_request(_AUTH, 0, "2026-06-09", "2026-06-09")

    def test_network_error_raises(self):
        import requests

        hook = _make_hook()
        with patch("requests.get", side_effect=requests.RequestException("boom")):
            with pytest.raises(AirflowException, match="failed"):
                hook._make_request(_AUTH, 0, "2026-06-09", "2026-06-09")

    def test_invalid_json_raises(self):
        hook = _make_hook()
        resp = _mock_response(200)
        resp.json.side_effect = ValueError("no json")
        with patch("requests.get", return_value=resp):
            with pytest.raises(AirflowException, match="invalid JSON"):
                hook._make_request(_AUTH, 0, "2026-06-09", "2026-06-09")

    def test_retries_on_429_then_succeeds(self):
        hook = _make_hook()
        fail = _mock_response(429)
        ok = _mock_response(200, {"totalPages": 1, "calls": []})
        with patch("requests.get", side_effect=[fail, ok]):
            with patch("time.sleep") as mock_sleep:
                result = hook._make_request(_AUTH, 0, "2026-06-09", "2026-06-09")
        assert result == {"totalPages": 1, "calls": []}
        mock_sleep.assert_called_once_with(_BACKOFF_DELAYS[0])

    def test_500_backoff_schedule(self):
        hook = _make_hook()
        fails = [_mock_response(500)] * len(_BACKOFF_DELAYS)
        ok = _mock_response(200, {"totalPages": 1, "calls": []})
        with patch("requests.get", side_effect=fails + [ok]):
            with patch("time.sleep") as mock_sleep:
                hook._make_request(_AUTH, 0, "2026-06-09", "2026-06-09")
        sleep_calls = [c.args[0] for c in mock_sleep.call_args_list]
        assert sleep_calls == _BACKOFF_DELAYS

    def test_retries_exhausted_raises(self):
        hook = _make_hook()
        fail = _mock_response(503)
        with patch("requests.get", side_effect=[fail] * (len(_BACKOFF_DELAYS) + 1)):
            with patch("time.sleep"):
                with pytest.raises(AirflowException, match="503"):
                    hook._make_request(_AUTH, 0, "2026-06-09", "2026-06-09")


# ---------------------------------------------------------------------------
# get_calls pagination
# ---------------------------------------------------------------------------


class TestGetCalls:
    def test_single_page(self):
        hook = _make_hook()
        page0 = {"totalPages": 1, "calls": [_sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0]) as mock_req:
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert len(result) == 1
        assert result[0]["object_name"] == "ЖК Пример"
        assert mock_req.call_count == 1
        mock_sleep.assert_not_called()

    def test_multiple_pages(self):
        hook = _make_hook()
        complaint = {"status": "accepted", "refundAmount": 500}
        page0 = {"totalPages": 3, "calls": [_sample_call(complaint=complaint), _sample_call()]}
        page1 = {"totalPages": 3, "calls": [_sample_call(complaint=complaint)]}
        page2 = {"totalPages": 3, "calls": [_sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0, page1, page2]) as mock_req:
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert len(result) == 4
        # Complaint data survives mapping on the first page and on later pages.
        assert [(r["complaint_status"], r["complaint_refund_amount"]) for r in result] == [
            ("accepted", 500),
            (None, None),
            ("accepted", 500),
            (None, None),
        ]
        assert mock_req.call_count == 3
        # sleep only between pages: 3 pages -> 2 sleeps, each the inter-page delay
        assert mock_sleep.call_count == 2
        assert [c.args[0] for c in mock_sleep.call_args_list] == [_PAGE_SLEEP, _PAGE_SLEEP]
        # page numbers requested
        pages = [c.args[1] for c in mock_req.call_args_list]
        assert pages == [0, 1, 2]

    def test_total_pages_zero_returns_empty(self):
        hook = _make_hook()
        page0 = {"totalPages": 0, "calls": []}
        with patch.object(hook, "_make_request", side_effect=[page0]) as mock_req:
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert result == []
        assert mock_req.call_count == 1
        mock_sleep.assert_not_called()

    def test_client_id_from_auth_multi_mode(self):
        # Multi-account mode, end-to-end: account_id selects one of two
        # accounts; resolve_account picks its client_id, which must land in
        # every record. No pre-populated _auth — the whole
        # account_id -> resolution -> record chain runs for real.
        hook = YandexRealtyHook(conn_id="yr_test", account_id="333444")
        conn = Connection(
            conn_id="yr_test",
            conn_type="http",
            password="y0__tok",
            extra=json.dumps(
                {
                    "x_authorization": "partner-key",
                    "agency_id": "417938",
                    "accounts": [
                        {"client_id": "111222"},
                        {"client_id": "333444"},
                    ],
                }
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)

        page0 = {"totalPages": 2, "calls": [_sample_call()]}
        page1 = {"totalPages": 2, "calls": [_sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0, page1]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert len(result) == 2
        # The SELECTED account's client_id (distinct from the other entry),
        # exported under the ``account_id`` column.
        assert all(r["account_id"] == "333444" for r in result)

    def test_account_id_export_value_is_raw_unsanitized(self):
        # Guards against exporting ``self.account_id`` (the sanitized selector)
        # instead of the raw ``AccountAuth.client_id``. The selector "a_b_c"
        # matches the account whose raw client_id "a.b/c" sanitizes to "a_b_c"
        # (accounts.py replaces [^\w-] with "_"); the exported value must stay
        # the raw "a.b/c", not the sanitized selector.
        hook = YandexRealtyHook(conn_id="yr_test", account_id="a_b_c")
        conn = Connection(
            conn_id="yr_test",
            conn_type="http",
            password="y0__tok",
            extra=json.dumps(
                {
                    "x_authorization": "partner-key",
                    "agency_id": "417938",
                    "accounts": [
                        {"client_id": "a.b/c"},
                    ],
                }
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)

        page0 = {"totalPages": 2, "calls": [_sample_call()]}
        page1 = {"totalPages": 2, "calls": [_sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0, page1]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert len(result) == 2
        # Raw client_id, NOT the sanitized selector "a_b_c".
        assert all(r["account_id"] == "a.b/c" for r in result)

    def test_client_id_from_auth_single_mode(self):
        # Single-account mode: account_id is None; the top-level client_id
        # carried by auth is still used for every record.
        hook = YandexRealtyHook(conn_id="yr_test")
        hook._auth = AccountAuth(
            x_authorization="partner-key",
            token="y0__tok",
            client_id="999888",
            agency_id="417938",
        )
        page0 = {"totalPages": 1, "calls": [_sample_call(), _sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert len(result) == 2
        assert all(r["account_id"] == "999888" for r in result)

    def test_total_pages_missing_returns_empty(self):
        # Documents behaviour: `totalPages` absent (or None) is treated as 0,
        # so the first page's calls are NOT emitted.
        hook = _make_hook()
        page0 = {"calls": [_sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0]) as mock_req:
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")
        assert result == []
        assert mock_req.call_count == 1
        mock_sleep.assert_not_called()


# ---------------------------------------------------------------------------
# Auth cache: get_connection called exactly once
# ---------------------------------------------------------------------------


class TestAuthCache:
    def test_get_connection_called_once_across_pages(self):
        hook = YandexRealtyHook(conn_id="yr_test", account_id="103575674")
        conn = Connection(
            conn_id="yr_test",
            conn_type="http",
            password="y0__tok",
            extra=json.dumps(
                {
                    "x_authorization": "partner-key",
                    "agency_id": "417938",
                    "accounts": [{"client_id": "103575674"}],
                }
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)

        page0 = {"totalPages": 2, "calls": [_sample_call()]}
        page1 = {"totalPages": 2, "calls": [_sample_call()]}
        with patch.object(hook, "_make_request", side_effect=[page0, page1]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 2
        hook.get_connection.assert_called_once()

    def test_get_auth_caches(self):
        hook = YandexRealtyHook(conn_id="yr_test")
        conn = Connection(
            conn_id="yr_test",
            conn_type="http",
            password="y0__tok",
            extra=json.dumps(
                {
                    "x_authorization": "partner-key",
                    "agency_id": "417938",
                    "client_id": "103575674",
                }
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)
        auth1 = hook._get_auth()
        auth2 = hook._get_auth()
        assert auth1 is auth2
        hook.get_connection.assert_called_once()
        assert auth1.client_id == "103575674"
        assert auth1.token == "y0__tok"


# ---------------------------------------------------------------------------
# test_connection
# ---------------------------------------------------------------------------


class TestTestConnection:
    def test_success(self):
        hook = _make_hook()
        with patch.object(hook, "_make_request", return_value={"totalPages": 0, "calls": []}) as m:
            ok, msg = hook.test_connection()
        assert ok is True
        assert "connected" in msg.lower()
        # page_size=1 used for the probe
        assert m.call_args.kwargs.get("page_size") == 1

    def test_failure(self):
        hook = _make_hook()
        with patch.object(hook, "_make_request", side_effect=AirflowException("401 boom")):
            ok, msg = hook.test_connection()
        assert ok is False
        assert "401 boom" in msg
