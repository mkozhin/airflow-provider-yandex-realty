from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field

from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.models import Connection

log = logging.getLogger(__name__)

_SANITIZE_RE = re.compile(r"[^\w-]")


def _sanitize(raw_id: str) -> str:
    """Replace any character outside ``[A-Za-z0-9_-]`` with ``_``.

    Single source of the id-normalisation rule used by both :class:`Account`
    and the multi-mode matching in :func:`resolve_account`.
    """
    return _SANITIZE_RE.sub("_", raw_id)


@dataclass
class Account:
    """Public identity of a Yandex Realty account (cabinet). No secrets.

    ``id`` is the cabinet's ``client_id`` from the connection, sanitized on
    creation: any character outside ``[\\w-]`` is replaced with ``_``.
    """

    id: str

    def __post_init__(self) -> None:
        self.id = _sanitize(self.id)


@dataclass
class _AccountEntry:
    """Internal per-account entry from ``extra.accounts`` (multi-form).

    Currently holds the single ``client_id`` field; all other parameters
    (``token``, ``x_authorization``, ``agency_id``) live at the connection
    level.  Kept as a dataclass intentionally as an extension seam for an
    expected Yandex Realty Partner API change (see ADR-0002) — do not collapse
    to a plain ``str``.
    """

    client_id: str


@dataclass
class _YandexRealtyConnectionConfig:
    """Parsed representation of a Yandex Realty connection's ``extra`` field.

    ``accounts``         — multi-form entries (from the ``accounts`` array).
    ``single_client_id`` — top-level ``client_id`` (single-form); ``None`` when
                           the key is absent.
    ``x_authorization``  — partner key (both modes); ``None`` when absent.
    ``agency_id``        — agency id (both modes); ``None`` when absent.
    """

    accounts: list[_AccountEntry] = field(default_factory=list)
    single_client_id: str | None = None
    x_authorization: str | None = None
    agency_id: str | None = None


@dataclass
class AccountAuth:
    """Resolved credentials for a single request. Contains secrets.

    Returned by :func:`resolve_account`, consumed only by the hook — never
    handed to the operator.  ``agency_id`` is required because ``agencyId`` is
    always sent with the request.
    """

    x_authorization: str
    token: str
    client_id: str
    agency_id: str


def parse_connection(extra: dict) -> _YandexRealtyConnectionConfig:
    """Parse ``connection.extra`` into :class:`_YandexRealtyConnectionConfig`.

    Best-effort: **never raises**.  Skips non-dict entries in ``accounts`` and
    entries without a ``client_id`` (each emits a WARNING).  Does not
    deduplicate (that is :func:`list_accounts`' policy).  Captures the
    connection-level ``x_authorization``, ``agency_id`` and the single-form
    top-level ``client_id``.

    WARNINGs log only the fact/index/reason of a skip — never field values, so
    that no secret leaks regardless of how ``_AccountEntry`` grows.
    """
    raw_accounts = extra.get("accounts")
    if not isinstance(raw_accounts, list):
        if raw_accounts is not None:
            log.warning(
                "'accounts' field is not a list (got %s). Ignoring.",
                type(raw_accounts).__name__,
            )
        raw_accounts = []

    accounts: list[_AccountEntry] = []
    for index, entry in enumerate(raw_accounts):
        if not isinstance(entry, dict):
            log.warning(
                "Skipping account entry at index %d: expected dict, got %s",
                index,
                type(entry).__name__,
            )
            continue
        client_id = entry.get("client_id")
        if not client_id:
            log.warning(
                "Skipping account entry at index %d: 'client_id' is missing or empty",
                index,
            )
            continue
        accounts.append(_AccountEntry(client_id=str(client_id)))

    single_client_id = extra.get("client_id")
    return _YandexRealtyConnectionConfig(
        accounts=accounts,
        single_client_id=str(single_client_id) if single_client_id else None,
        x_authorization=extra.get("x_authorization"),
        agency_id=extra.get("agency_id"),
    )


def list_accounts(conn_id: str) -> list[Account]:
    """Read accounts from the Airflow connection extra field.

    Returns a list of :class:`Account` objects (sanitized ids).  Returns ``[]``
    on any error (missing connection, missing key, etc.) — this function does
    not raise.

    Duplicate ``client_id`` values are deduplicated: only the first is kept and
    a WARNING is logged.  The single-form top-level ``client_id`` is **not**
    included.
    """
    try:
        conn = BaseHook.get_connection(conn_id)
        config = parse_connection(conn.extra_dejson)
        accounts: list[Account] = []
        seen: set[str] = set()
        for entry in config.accounts:
            # Deduplicate on the SANITIZED id, since that is the downstream
            # identity (Account.id and resolve_account both normalise with
            # _sanitize). Two raw client_ids that sanitize to the same value
            # would otherwise produce two Account objects sharing one .id.
            sanitized = _sanitize(entry.client_id)
            if sanitized in seen:
                log.warning(
                    "Duplicate account client_id; keeping the first, skipping the second.",
                )
                continue
            seen.add(sanitized)
            accounts.append(Account(id=entry.client_id))
        return accounts
    except Exception:
        log.warning(
            "Could not load accounts from connection %r. Returning empty list.",
            conn_id,
            exc_info=True,
        )
        return []


def resolve_account(conn: Connection, account_id: str | None) -> AccountAuth:
    """Resolve full credentials for a request. Raises on missing data.

    ``token`` is always ``conn.password``.  ``x_authorization`` and
    ``agency_id`` come from the connection ``extra`` and are both required.

    - multi-mode (``account_id`` is not None): finds the ``_AccountEntry`` whose
      **sanitized** ``client_id`` equals ``account_id`` (same normalisation as
      :class:`Account.id`); raises if not found.
    - single-mode (``account_id`` is None): uses ``config.single_client_id``;
      raises if absent.
    """
    config = parse_connection(conn.extra_dejson)

    token = conn.password
    if not token:
        raise AirflowException(
            f"Connection {conn.conn_id!r} has no password (OAuth token) set."
        )

    if not config.x_authorization:
        raise AirflowException(
            f"Connection {conn.conn_id!r} extra is missing required 'x_authorization'."
        )
    if not config.agency_id:
        raise AirflowException(
            f"Connection {conn.conn_id!r} extra is missing required 'agency_id'."
        )

    if account_id is not None:
        for entry in config.accounts:
            if _sanitize(entry.client_id) == account_id:
                return AccountAuth(
                    x_authorization=config.x_authorization,
                    token=token,
                    client_id=entry.client_id,
                    agency_id=config.agency_id,
                )
        raise AirflowException(
            f"Account id={account_id!r} not found in connection "
            f"{conn.conn_id!r} extra.accounts"
        )

    if not config.single_client_id:
        raise AirflowException(
            f"Connection {conn.conn_id!r} extra is missing 'client_id' "
            "and no account_id was provided."
        )
    return AccountAuth(
        x_authorization=config.x_authorization,
        token=token,
        client_id=config.single_client_id,
        agency_id=config.agency_id,
    )
