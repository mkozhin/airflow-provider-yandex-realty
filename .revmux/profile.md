# Project profile — airflow-provider-yandex-realty

## What it is
- Small Apache Airflow 2.x provider (Python ≥3.10, `apache-airflow>=2.9.1,<3.0`), published to PyPI by git tag (setuptools-scm, `.github/workflows/publish.yml` runs `pytest` on 3.10–3.12).
- One maintainer; used in the maintainer's own data pipelines (call statistics → local files → S3 / BigQuery).
- Surface: `YandexRealtyHook` (auth, page pagination, retry, record mapping), `YandexRealtyCallsOperator` (one file per day, JSON/NDJSON or CSV), `accounts.py` (connection-extra parsing, single/multi-account), an example multi-account BQ+S3 DAG.
- Upstream: Yandex Realty Partner API `GET /2.0/publicPartner/calls`.

## What a real failure looks like
- Export schema drift: `_map_record` keys, `CALL_FIELDS`, CSV header and the example `BQ_SCHEMA` disagree in names or order → BigQuery load fails or loads columns into the wrong place.
- A single malformed API value (wrong type, missing key) aborts the whole `get_calls` run instead of degrading to `None` for that field.
- Calls silently lost: pagination off-by-one, records without `date` dropped unnoticed, a new API field dropped.
- Secrets reaching the operator, logs or output files (`token`, `x_authorization`).
- Path escape from `base_dir` via unsanitized `account_id` / `date` / `run_id`.
- Credential resolution picking the wrong account in multi-account mode.
- A schema change shipped without a CHANGELOG Compatibility note that tells downstream what to migrate.

## Blast radius
- The maintainer's own DAGs and BQ tables; a PyPI release reaches anyone who installed it. A bad schema change breaks daily loads until the target table is migrated.

## Reporting bar
- Report what would make a run fail, lose or misplace data, leak a secret, or mislead whoever executes a plan/doc.
- Noise here: style nits, "add type hints/docstrings", generic hardening (rate-limit headers, connection pooling), Airflow 3 compatibility, suggestions to add abstraction layers.
- For plans in `docs/plans/`: a missed file/place, a step that would produce a wrong result, a test that cannot fail, or an internal contradiction is material; wording preferences are not.

## Where the rules live
- `CONTEXT.md` — domain terms, seams, error policies (authoritative).
- `docs/adr/0001-*.md`, `docs/adr/0002-*.md` — accepted decisions.
- `README.md` / `README_RU.md` — user-facing contract (Output section = export schema). Both must stay in sync.
- `CHANGELOG.md` — `## [Unreleased]` during development, renamed to `[x.y.z] - date` at release; schema changes carry a `### Compatibility` section.
- Plans follow the `planning:make` template (tasks with Files block, tests as separate checkboxes, final docs task).

## Deliberate conventions — do not file as defects
- Mirrors the sibling `airflow-provider-avito` shape (ADR-0001): `CALL_FIELDS` + `_map_record` live in the hook; the operator imports `CALL_FIELDS` on purpose. Do not propose a separate `Call` module or snapshot-writer.
- `_AccountEntry` holds a single field on purpose — extension seam for the expected API change (ADR-0002). Do not propose removing it.
- `is_targeted` = `revenue > 0`, computed in `_map_record`, always the last export column.
- `agency_id` is required and always sent as `agencyId`, even though the API docs mark it optional — without it requests fail in practice.
- OAuth token stored without the `OAuth ` prefix; the code adds it.
- `snapshot_ts` is JSON-only; CSV never gets it.
- Values from the API are passed through without type coercion; non-conforming values become `None` only where the code needs the type (`timestamp` slicing, `revenue` comparison, nested objects).
- Comments, docstrings and docs describe the present state only — never history ("was", "removed", "now instead of"). A comment narrating history IS a defect.
- Project docs and plans are written in Russian; code identifiers and code comments in English.

## Languages
- Python (package, tests, example DAG), Markdown (docs, plans), YAML (CI).
