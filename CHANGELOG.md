# Changelog

## [0.4.0] - 2026-12-02

### Fixed
- `YandexRealtyCallsOperator` files of different DAGs no longer share a folder
  when they use the same `base_dir`, `account_id` and `run_id`: one DAG could
  overwrite the other's files, or lose them when the folder was removed.

### Changed
- **Breaking:** the local file layout is now
  `{base_dir}/{dag_id}/[{account_id}/]{safe_run_id}/{date}.{ext}`. The
  `dag_id` segment keeps dots and replaces other unsafe characters with `_`.
  The `path` value in the task result changes accordingly; file contents are
  unchanged.
- `YandexRealtyCallsOperator` raises `ValueError` at the start of `execute`
  when `dag_id` is `.`, `..` or contains a newline.

### Compatibility
- Code that builds or parses the local path itself must use the `path` from the
  task result instead.

## [0.3.0] - 2026-09-24

### Added
- `complaint_status` and `complaint_refund_amount` columns in the call export
  (both JSON and CSV), sourced from the API's optional `complaint` object
  (`complaint.status`, `complaint.refundAmount`) and passed through as
  returned. When `complaint` is absent or is not an object, both columns are
  `null` in JSON and empty in CSV.
- Example BigQuery + S3 DAG: `BQ_SCHEMA` includes both new columns
  (`complaint_status` `STRING`, `complaint_refund_amount` `FLOAT`, both
  `NULLABLE`).

### Compatibility
- The new columns sit right before `is_targeted`, so `is_targeted` moves from
  position 13 to 15. If you load the export into external storage (e.g.
  BigQuery), update the target table schema, otherwise loading may break.

## [0.2.1] - 2026-07-22

### Changed
- Renamed the call-export column `client_id` → `account_id` (both JSON and CSV),
  correcting the column name introduced in 0.2.0 for field-name uniformity
  across providers (avito and others). Only the column name changes — the value
  is unchanged (still the resolved `AccountAuth.client_id`), at position 3 right
  after `date`.

### Compatibility
- If you already deployed 0.2.0: rename the column in your target-table schema
  (e.g. BigQuery) from `client_id` to `account_id`, otherwise loading new files
  will not match the old schema. Files written by 0.2.0 retain the old column
  name `client_id`.

## [0.2.0] - 2026-07-21

### Added
- `client_id` column in the call export (both JSON and CSV), positioned right
  after `date`. Sourced from the resolved account's `AccountAuth.client_id`,
  so it works in both single- and multi-account modes.

### Fixed
- Example BigQuery + S3 DAG: `wait_duration` / `call_duration` BQ schema types
  changed from `FLOAT` to `STRING`. The Yandex Realty API returns call durations
  as `HH:MM:SS` strings (e.g. `"00:00:05"`), which a `FLOAT` column cannot load.

## [0.1.0] - 2026-06-30

### Added
- Initial release.
- `YandexRealtyHook` — Yandex Realty Partner API client with pagination, retry
  and response field mapping; registers `hook_name` and `test_connection()` for
  the Airflow UI.
- `YandexRealtyCallsOperator` — collects call statistics with per-day file
  writing; `template_fields` for `date_from`/`date_to`/`conn_id`.
- Multi-account support via `_AccountEntry`, with an example BigQuery + S3
  multi-account DAG.
