from __future__ import annotations

import json
from unittest.mock import patch

import pytest
from airflow.exceptions import AirflowException
from airflow.models import Connection

from airflow_provider_yandex_realty.accounts import (
    Account,
    AccountAuth,
    _AccountEntry,
    _YandexRealtyConnectionConfig,
    list_accounts,
    parse_connection,
    resolve_account,
)


def _make_conn(
    conn_id: str = "yandex_realty_test",
    password: str | None = "y0__oauth-token",
    extra: dict | None = None,
) -> Connection:
    return Connection(
        conn_id=conn_id,
        conn_type="http",
        host="https://api.realty.yandex.net",
        password=password,
        extra=json.dumps(extra) if extra is not None else None,
    )


# ---------------------------------------------------------------------------
# Account dataclass
# ---------------------------------------------------------------------------


class TestAccount:
    def test_sanitizes_disallowed_chars(self):
        assert Account(id="a.b/c").id == "a_b_c"

    def test_keeps_digits_and_dash(self):
        assert Account(id="103575674-x").id == "103575674-x"


# ---------------------------------------------------------------------------
# parse_connection
# ---------------------------------------------------------------------------


class TestParseConnection:
    def test_empty_extra(self):
        config = parse_connection({})
        assert isinstance(config, _YandexRealtyConnectionConfig)
        assert config.accounts == []
        assert config.single_client_id is None
        assert config.x_authorization is None
        assert config.agency_id is None

    def test_multiple_accounts(self):
        config = parse_connection(
            {"accounts": [{"client_id": "103575674"}, {"client_id": "67890"}]}
        )
        assert config.accounts == [
            _AccountEntry(client_id="103575674"),
            _AccountEntry(client_id="67890"),
        ]

    def test_skips_non_dict_entry(self):
        config = parse_connection(
            {"accounts": ["nope", 42, {"client_id": "103575674"}]}
        )
        assert config.accounts == [_AccountEntry(client_id="103575674")]

    def test_skips_entry_missing_client_id(self):
        config = parse_connection(
            {"accounts": [{"foo": "bar"}, {"client_id": None}, {"client_id": "103575674"}]}
        )
        assert config.accounts == [_AccountEntry(client_id="103575674")]

    def test_accounts_not_a_list_is_ignored(self):
        config = parse_connection({"accounts": {"client_id": "1"}})
        assert config.accounts == []

    def test_connection_level_fields(self):
        config = parse_connection(
            {
                "x_authorization": "Vertis public-partner-key",
                "agency_id": "417938",
                "client_id": "103575674",
            }
        )
        assert config.x_authorization == "Vertis public-partner-key"
        assert config.agency_id == "417938"
        assert config.single_client_id == "103575674"

    def test_never_raises_on_garbage(self):
        # Should not raise even with odd shapes.
        assert parse_connection({"accounts": [None]}).accounts == []


# ---------------------------------------------------------------------------
# list_accounts
# ---------------------------------------------------------------------------


class TestListAccounts:
    def test_returns_accounts(self):
        conn = _make_conn(extra={"accounts": [{"client_id": "103575674"}, {"client_id": "67890"}]})
        with patch.object(Connection, "get_connection_from_secrets", return_value=conn):
            accounts = list_accounts("yandex_realty_test")
        assert [a.id for a in accounts] == ["103575674", "67890"]

    def test_dedup_by_client_id(self):
        conn = _make_conn(
            extra={"accounts": [{"client_id": "103575674"}, {"client_id": "103575674"}]}
        )
        with patch.object(Connection, "get_connection_from_secrets", return_value=conn):
            accounts = list_accounts("yandex_realty_test")
        assert [a.id for a in accounts] == ["103575674"]

    def test_dedup_by_sanitized_client_id(self):
        # Two distinct RAW client_ids that sanitize to the same id must collapse
        # to a single Account, or downstream would hit DuplicateGroupId / path
        # collisions and resolve_account would only match the first.
        conn = _make_conn(
            extra={"accounts": [{"client_id": "a.b"}, {"client_id": "a/b"}]}
        )
        with patch.object(Connection, "get_connection_from_secrets", return_value=conn):
            accounts = list_accounts("yandex_realty_test")
        assert [a.id for a in accounts] == ["a_b"]

    def test_excludes_single_form_client_id(self):
        conn = _make_conn(extra={"client_id": "103575674"})
        with patch.object(Connection, "get_connection_from_secrets", return_value=conn):
            accounts = list_accounts("yandex_realty_test")
        assert accounts == []

    def test_catch_all_returns_empty(self):
        with patch.object(
            Connection,
            "get_connection_from_secrets",
            side_effect=Exception("boom"),
        ):
            assert list_accounts("missing") == []


# ---------------------------------------------------------------------------
# resolve_account
# ---------------------------------------------------------------------------


class TestResolveAccount:
    def _extra(self, **over):
        base = {
            "x_authorization": "Vertis public-partner-key",
            "agency_id": "417938",
        }
        base.update(over)
        return base

    def test_multi_mode(self):
        conn = _make_conn(
            extra=self._extra(accounts=[{"client_id": "103575674"}, {"client_id": "67890"}])
        )
        auth = resolve_account(conn, "67890")
        assert auth == AccountAuth(
            x_authorization="Vertis public-partner-key",
            token="y0__oauth-token",
            client_id="67890",
            agency_id="417938",
        )

    def test_multi_mode_matches_sanitized_form(self):
        # account_id arrives already sanitized (matches Account.id of "a.b").
        conn = _make_conn(extra=self._extra(accounts=[{"client_id": "a.b/c"}]))
        sanitized = Account(id="a.b/c").id
        assert sanitized == "a_b_c"
        auth = resolve_account(conn, sanitized)
        assert auth.client_id == "a.b/c"  # raw client_id preserved

    def test_single_mode(self):
        conn = _make_conn(extra=self._extra(client_id="103575674"))
        auth = resolve_account(conn, None)
        assert auth.client_id == "103575674"
        assert auth.token == "y0__oauth-token"
        assert auth.agency_id == "417938"

    def test_account_not_found(self):
        conn = _make_conn(extra=self._extra(accounts=[{"client_id": "103575674"}]))
        with pytest.raises(AirflowException, match="not found"):
            resolve_account(conn, "does-not-exist")

    def test_missing_token(self):
        conn = _make_conn(password=None, extra=self._extra(client_id="103575674"))
        with pytest.raises(AirflowException, match="OAuth token"):
            resolve_account(conn, None)

    def test_missing_x_authorization(self):
        conn = _make_conn(extra={"agency_id": "417938", "client_id": "103575674"})
        with pytest.raises(AirflowException, match="x_authorization"):
            resolve_account(conn, None)

    def test_missing_agency_id(self):
        conn = _make_conn(
            extra={"x_authorization": "Vertis public-partner-key", "client_id": "103575674"}
        )
        with pytest.raises(AirflowException, match="agency_id"):
            resolve_account(conn, None)

    def test_missing_single_client_id(self):
        conn = _make_conn(extra=self._extra())
        with pytest.raises(AirflowException, match="client_id"):
            resolve_account(conn, None)
