from __future__ import annotations

import logging
import time
from datetime import date

import requests
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook

from airflow_provider_yandex_realty.accounts import AccountAuth, resolve_account

log = logging.getLogger(__name__)

_CALLS_URL = "https://api.realty.yandex.net/2.0/publicPartner/calls"
_RETRY_STATUSES = (429, 500, 502, 503, 504)
_BACKOFF_DELAYS = [1, 2, 4]
_PAGE_SLEEP = 0.2
_PAGE_SIZE = 100

#: Canonical ordered tuple of call record field names.
#: Single source of truth for field names and their order:
#: ``YandexRealtyHook._map_record`` returns a dict whose keys follow this
#: order, and ``YandexRealtyCallsOperator._CSV_FIELDS`` is derived from it so
#: CSV column order matches exactly.  ``snapshot_ts`` is NOT part of this tuple
#: — it is a JSON-only operator extension added when ``add_snapshot_ts=True``.
CALL_FIELDS: tuple[str, ...] = (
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


class YandexRealtyHook(BaseHook):
    """Hook for the Yandex Realty Partner calls API.

    Encapsulates credential resolution (via :func:`resolve_account`), the
    ``X-Authorization`` / ``Authorization: OAuth`` header scheme, page-based
    pagination and retry/backoff.
    """

    conn_name_attr = "yandex_realty_conn_id"
    default_conn_name = "yandex_realty_default"
    conn_type = "http"
    hook_name = "Yandex Realty Partner API"

    def __init__(
        self,
        conn_id: str = default_conn_name,
        account_id: str | None = None,
    ) -> None:
        super().__init__()
        self.conn_id = conn_id
        # Mirror the value under the conn_name_attr name so the Airflow UI and
        # ``get_connection`` defaults resolve correctly.
        self.yandex_realty_conn_id = conn_id
        self.account_id = account_id
        self._auth: AccountAuth | None = None

    # ------------------------------------------------------------------
    # Auth lifecycle
    # ------------------------------------------------------------------

    def _get_auth(self) -> AccountAuth:
        """Return resolved credentials, caching after the first call.

        ``get_connection`` is invoked **exactly once** over the hook lifecycle
        regardless of how many pages are fetched.
        """
        if self._auth is None:
            conn = self.get_connection(self.conn_id)
            self._auth = resolve_account(conn, self.account_id)
        return self._auth

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _make_request(
        self,
        auth: AccountAuth,
        page: int,
        date_from: str,
        date_to: str,
        page_size: int = _PAGE_SIZE,
    ) -> dict:
        """GET one page of calls.

        Pure HTTP function: receives ``auth`` explicitly, reads no connection
        and knows nothing about the cache.  Retries on 429/5xx with the
        ``_BACKOFF_DELAYS`` schedule; raises :class:`AirflowException` on network
        errors, JSON-decode errors and all other non-2xx responses.
        """
        headers = {
            "X-Authorization": auth.x_authorization,
            "Authorization": f"OAuth {auth.token}",
        }
        params = {
            "clientId": auth.client_id,
            "agencyId": auth.agency_id,
            "fromDate": date_from,
            "toDate": date_to,
            "pageNum": page,
            "pageSize": page_size,
        }

        for attempt in range(len(_BACKOFF_DELAYS) + 1):
            try:
                resp = requests.get(_CALLS_URL, headers=headers, params=params, timeout=30)
            except requests.RequestException as e:
                raise AirflowException(f"Request to {_CALLS_URL} failed: {e}") from e

            if resp.status_code == 200:
                try:
                    return resp.json()
                except ValueError as e:
                    raise AirflowException(
                        f"Yandex Realty API returned invalid JSON: {e}"
                    ) from e

            if resp.status_code in _RETRY_STATUSES:
                if attempt < len(_BACKOFF_DELAYS):
                    time.sleep(_BACKOFF_DELAYS[attempt])
                    continue
                raise AirflowException(
                    f"Yandex Realty API returned {resp.status_code} for "
                    f"{_CALLS_URL} (attempt {attempt + 1})"
                )

            raise AirflowException(
                f"Yandex Realty API error {resp.status_code} for "
                f"{_CALLS_URL}: {resp.text[:200]}"
            )

    # ------------------------------------------------------------------
    # Mapping
    # ------------------------------------------------------------------

    def _map_record(self, raw: dict, client_id: str) -> dict:
        """Map a raw API call dict to the canonical 15-field output dict.

        ``client_id`` is the resolved account's client id
        (:attr:`AccountAuth.client_id`); it is exported under the ``account_id``
        column (placed right after ``date``) and is the same raw value sent to
        the API as ``clientId``.
        """
        call_datetime = raw.get("timestamp")
        # Only slice when the timestamp is actually a string; a malformed
        # (non-str) value must not abort the whole get_calls run.
        date_: str | None = (
            call_datetime[:10] if isinstance(call_datetime, str) else None
        )
        revenue = raw.get("revenue")
        # Guard against non-numeric revenue (e.g. a string): comparing with > 0
        # would raise TypeError and abort the run.
        is_number = isinstance(revenue, (int, float)) and not isinstance(revenue, bool)
        is_targeted = is_number and revenue > 0
        # ``complaint`` is present only for calls with a complaint; a missing,
        # null or non-dict value yields None in both complaint columns.
        complaint = raw.get("complaint")
        if isinstance(complaint, dict):
            complaint_status = complaint.get("status")
            complaint_refund_amount = complaint.get("refundAmount")
        else:
            complaint_status = None
            complaint_refund_amount = None
        return {
            "call_datetime": call_datetime,
            "date": date_,
            "account_id": client_id,
            "object_name": raw.get("objectName"),
            "incoming_phone": raw.get("incomingPhone"),
            "internal_phone": raw.get("internalPhone"),
            "wait_duration": raw.get("waitDuration"),
            "call_duration": raw.get("callDuration"),
            "revenue": revenue,
            "object_type": raw.get("objectType"),
            "campaign_tariff": raw.get("campaignTariff"),
            "client_tariff": raw.get("clientTariff"),
            "complaint_status": complaint_status,
            "complaint_refund_amount": complaint_refund_amount,
            "is_targeted": is_targeted,
        }

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_calls(self, date_from: str, date_to: str) -> list[dict]:
        """Fetch all calls in ``[date_from, date_to]`` with page pagination.

        ``date_from`` / ``date_to`` are ``YYYY-MM-DD`` strings.  Resolves auth
        once and reuses it for every page.  Pages are walked ``0..totalPages-1``;
        ``totalPages == 0`` yields an empty list.  A ``time.sleep`` is inserted
        only *between* pages, never after the last.
        """
        auth = self._get_auth()
        result: list[dict] = []

        first = self._make_request(auth, 0, date_from, date_to)
        total_pages = first.get("totalPages") or 0
        if total_pages == 0:
            return result

        for raw in first.get("calls") or []:
            result.append(self._map_record(raw, auth.client_id))

        for page in range(1, total_pages):
            time.sleep(_PAGE_SLEEP)
            data = self._make_request(auth, page, date_from, date_to)
            for raw in data.get("calls") or []:
                result.append(self._map_record(raw, auth.client_id))

        log.info("Collected %d calls for %s — %s", len(result), date_from, date_to)
        return result

    def test_connection(self) -> tuple[bool, str]:
        """Verify the connection with a single minimal request for today."""
        try:
            auth = self._get_auth()
            today = date.today().strftime("%Y-%m-%d")
            self._make_request(auth, 0, today, today, page_size=1)
            return True, "Successfully connected to Yandex Realty Partner API"
        except Exception as exc:
            return False, str(exc)
