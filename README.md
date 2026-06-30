# airflow-provider-yandex-realty

Apache Airflow provider for the Yandex Realty Partner API — collect call statistics from
Яндекс Недвижимость.

---

*Powered by [Claude Code](https://claude.ai/code)*

---

## Installation

```bash
pip install airflow-provider-yandex-realty
```

Requires Python 3.10+ and `apache-airflow>=2.9.1`.

## Connection

Create an Airflow connection of type **HTTP** (`conn_id = yandex_realty_default` by default).

- **Password** — the OAuth token, stored **without** the `OAuth ` prefix (the code adds it when
  building the `Authorization: OAuth {token}` header).
- **Extra** — partner key, agency id, and account(s).

### Multiple accounts

```json
{
  "x_authorization": "Vertis public-partner-...",
  "agency_id": "417938",
  "accounts": [
    {"client_id": "103575674"},
    {"client_id": "67890"}
  ]
}
```

### Single account

```json
{
  "x_authorization": "Vertis public-partner-...",
  "agency_id": "417938",
  "client_id": "103575674"
}
```

Use the `account_id` parameter on the operator to select which account to use
(in multi-account mode it equals the sanitized `client_id`).

## Usage

`YandexRealtyCallsOperator` collects calls for a date range, groups them by day,
and writes one file per day.

```python
from airflow_provider_yandex_realty.operators.calls import YandexRealtyCallsOperator

collect = YandexRealtyCallsOperator(
    task_id="collect_calls",
    conn_id="yandex_realty_default",
    date_from="{{ ds }}",
    date_to="{{ ds }}",
    base_dir="/tmp/yandex_realty",
    output_format="json",      # "json" (NDJSON) or "csv"
    account_id="103575674",    # multi-account: sanitized client_id; omit/None for single-account
    add_snapshot_ts=True,      # inject the DAG-run start timestamp (JSON only)
)
```

`date_from`, `date_to` and `conn_id` are templated. `execute` returns a list of
`{date, path, snapshot_ts}` entries (one per day written).

For a full multi-account example (collect → GCS → BigQuery + S3), see
`examples/bq_and_s3_multi_account_dag.py`.

## Output

- **Layout** — `{base_dir}/{account_id}/{safe_run_id}/{date}.{ext}`. The
  `account_id` segment is omitted when `account_id` is `None` (single-account).
  Each path component is sanitized (`[^\w-]` → `_`) so untrusted values cannot
  escape `base_dir`. `ext` is `json` or `csv`.
- **JSON** — newline-delimited JSON (NDJSON): one JSON object per line.
- **CSV** — a header row plus one row per call, all fields quoted.
- **Columns** — the 12 canonical `CALL_FIELDS`: `call_datetime`, `date`,
  `object_name`, `incoming_phone`, `internal_phone`, `wait_duration`,
  `call_duration`, `revenue`, `object_type`, `campaign_tariff`, `client_tariff`,
  `is_targeted`.
- **`snapshot_ts`** — added to each record only when `add_snapshot_ts=True`, and
  **only in JSON output**; the CSV schema never gains a `snapshot_ts` column.

## License

MIT
