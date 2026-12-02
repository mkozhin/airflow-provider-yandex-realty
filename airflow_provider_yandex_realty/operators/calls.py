from __future__ import annotations

import csv
import json
import os
import re
from collections import defaultdict
from typing import TypedDict

from airflow.models import BaseOperator

from airflow_provider_yandex_realty.hooks.yandex_realty import CALL_FIELDS, YandexRealtyHook

_OUTPUT_FORMATS = ("json", "csv")

#: ``dag_id`` characters replaced with ``_`` in the path segment.  Dots are kept on
#: purpose (unlike ``_safe``) so ``a.b`` and ``a_b`` never share a folder.
_DAG_ID_UNSAFE = re.compile(r"[^\w.-]")


class CallRecord(TypedDict):
    date: str
    path: str
    snapshot_ts: str | None


#: CSV column order, derived from the canonical ``CALL_FIELDS`` tuple so the
#: columns match the mapped record exactly.  ``snapshot_ts`` is deliberately
#: absent — it is a JSON-only extension added when ``add_snapshot_ts=True``.
_CSV_FIELDS = list(CALL_FIELDS)


class YandexRealtyCallsOperator(BaseOperator):
    """Collect Yandex Realty calls for a period and write one file per day.

    Calls are fetched once for ``[date_from, date_to]``, grouped by their
    ``date`` field in memory, and written to ``{base_dir}/{dag_id}/{account_id}/
    {safe_run_id}/{date}.{ext}`` (the ``account_id`` segment is omitted when
    ``account_id`` is None).  ``dag_id`` keeps dots and replaces other unsafe
    characters with ``_``; ``.``, ``..`` and a ``dag_id`` containing a newline
    raise ``ValueError``.  An operator outside a DAG uses the
    ``adhoc_{owner}`` segment instead of ``dag_id``.
    When ``add_snapshot_ts=True`` the DAG-run start timestamp is injected into
    each record — JSON output only; the CSV schema never gains a
    ``snapshot_ts`` column.
    """

    template_fields = ("date_from", "date_to", "conn_id")
    ui_color = "#ffdb4d"

    def __init__(
        self,
        *,
        conn_id: str = "yandex_realty_default",
        date_from: str,
        date_to: str,
        base_dir: str = "/tmp/yandex_realty",
        output_format: str = "json",
        account_id: str | None = None,
        add_snapshot_ts: bool = False,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        if output_format not in _OUTPUT_FORMATS:
            raise ValueError(
                f"output_format must be one of {_OUTPUT_FORMATS}, got {output_format!r}"
            )
        self.conn_id = conn_id
        self.date_from = date_from
        self.date_to = date_to
        self.base_dir = base_dir
        self.output_format = output_format
        self.account_id = account_id
        self.add_snapshot_ts = add_snapshot_ts

    @staticmethod
    def _safe(component: str) -> str:
        """Sanitize a path component so it cannot escape ``base_dir``.

        ``date`` derives from an upstream API timestamp and ``account_id`` from
        connection config; an absolute or separator-containing value could
        otherwise escape ``base_dir`` via :func:`os.path.join`.
        """
        return re.sub(r"[^\w-]", "_", component)

    def _safe_dag_id(self) -> str:
        """Return the ``dag_id`` path segment or raise ``ValueError``.

        ``..`` would leave ``base_dir`` for its parent; ``.`` would stay inside
        ``base_dir`` but drop the DAG segment, so DAGs would share one folder.
        A newline (Airflow accepts it at the end of a ``dag_id``) would be
        replaced by ``_`` and merge two DAGs into one folder.
        """
        dag_id = self.dag_id
        if dag_id in (".", "..") or "\n" in dag_id:
            raise ValueError(f"dag_id {dag_id!r} cannot be used as a path segment")
        return _DAG_ID_UNSAFE.sub("_", dag_id)

    def _build_path(self, run_id: str, date: str, account_id: str | None = None) -> str:
        safe_dag_id = self._safe_dag_id()
        safe_run_id = self._safe(run_id)
        safe_date = self._safe(date)
        ext = "json" if self.output_format == "json" else "csv"
        if account_id is not None:
            return os.path.join(
                self.base_dir,
                safe_dag_id,
                self._safe(account_id),
                safe_run_id,
                f"{safe_date}.{ext}",
            )
        return os.path.join(self.base_dir, safe_dag_id, safe_run_id, f"{safe_date}.{ext}")

    def _write(self, records: list[dict], path: str) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if self.output_format == "json":
            with open(path, "w", encoding="utf-8") as f:
                for row in records:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
        else:
            with open(path, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=_CSV_FIELDS, quoting=csv.QUOTE_ALL)
                writer.writeheader()
                writer.writerows(records)

    def execute(self, context) -> list[CallRecord]:
        # Fail before any API call: a bad dag_id would otherwise surface only
        # after the export, and never for an empty period.
        self._safe_dag_id()
        hook = YandexRealtyHook(conn_id=self.conn_id, account_id=self.account_id)
        calls = hook.get_calls(self.date_from, self.date_to)

        snapshot_ts = (
            context["dag_run"].start_date.strftime("%Y-%m-%dT%H:%M:%S")
            if self.add_snapshot_ts
            else None
        )

        by_date: dict[str, list[dict]] = defaultdict(list)
        for record in calls:
            date = record.get("date")
            if date:
                by_date[date].append(record)

        run_id = context["run_id"]
        result: list[CallRecord] = []

        for date, records in sorted(by_date.items()):
            path = self._build_path(run_id, date, self.account_id)
            if snapshot_ts and self.output_format == "json":
                records = [{**row, "snapshot_ts": snapshot_ts} for row in records]
            self._write(records, path)
            result.append(CallRecord(date=date, path=path, snapshot_ts=snapshot_ts))

        return result
