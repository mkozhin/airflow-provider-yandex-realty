# Changelog

## [Unreleased]

### Added
- `client_id` column in the call export (both JSON and CSV), positioned right
  after `date`. Sourced from the resolved account's `AccountAuth.client_id`,
  so it works in both single- and multi-account modes.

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
