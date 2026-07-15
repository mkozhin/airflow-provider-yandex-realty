# Add `client_id` field to call export (after `date`)

## Overview
- Добавить в выгрузку звонков новое поле `client_id`, располагающееся **сразу после поля `date`**.
- Значение берётся из connection — это `client_id` резолвленного аккаунта
  (`AccountAuth.client_id`), который уже вычисляется в хуке через `self._get_auth()`.
  Работает единообразно в обоих режимах:
  - multi-режим (`account_id` задан) — `client_id` выбранного `_AccountEntry`;
  - single-режим (`account_id is None`) — top-level `extra.client_id`.
- Поле попадает **и в JSON, и в CSV** (в отличие от `snapshot_ts`, который остаётся
  JSON-only): `client_id` входит в каноническую константу `CALL_FIELDS`, из которой
  выводится порядок ключей записи и порядок колонок CSV (`_CSV_FIELDS`).
- Записи ранее были 12-польными; после правки — 13-польные.

## Context (from discovery)
- Файлы/компоненты:
  - `airflow_provider_yandex_realty/hooks/yandex_realty.py` — `CALL_FIELDS` (единый
    источник порядка полей), `_map_record`, `get_calls` (здесь доступен `auth.client_id`).
  - `airflow_provider_yandex_realty/operators/calls.py` — `_CSV_FIELDS = list(CALL_FIELDS)`,
    запись JSON/CSV. **Код оператора менять не требуется** — он строит запись из хука,
    а `_CSV_FIELDS` авто-выводится из `CALL_FIELDS`.
  - `airflow_provider_yandex_realty/accounts.py` — `AccountAuth.client_id` уже несёт нужное
    значение; `resolve_account` гарантирует непустой `client_id`. Изменений не требует.
- Связанные паттерны:
  - `CALL_FIELDS` — единственный источник имён и порядка полей; `_map_record` возвращает
    dict в этом порядке, `_CSV_FIELDS` из него выводится → достаточно вставить поле в
    одном месте, чтобы порядок совпал везде.
  - `snapshot_ts` — прецедент JSON-only расширения, добавляемого в операторе. `client_id`
    моделируется иначе (как штатное каноническое поле), это осознанное отличие.
- Зависимости в доках/примерах, завязанные на «12 полей» (требуют синхронизации):
  - `README.md:118-121` — перечень колонок «the 12 canonical CALL_FIELDS».
  - `CONTEXT.md` — раздел про `CALL_FIELDS` / `_CSV_FIELDS`.
  - `examples/bq_and_s3_multi_account_dag.py:73-91` — `BQ_SCHEMA` (комментарий «12 …» +
    список колонок; новую колонку добавить после `date`).
- Тесты, завязанные на схему (требуют обновления):
  - `tests/test_hook.py` — `TestMapRecord` (`_map_record` без `client_id`, проверка «12 fields»),
    `_sample_call`.
  - `tests/test_operator.py` — `_make_record` (12 ключей), `test_csv_header_matches_mapped_record_keys`,
    проверки содержимого JSON/CSV.

## Development Approach
- **testing approach**: Regular (сначала код, затем тесты) — по выбору пользователя.
- complete each task fully before moving to the next
- make small, focused changes
- **CRITICAL: every task MUST include new/updated tests** for code changes in that task
- **CRITICAL: all tests must pass before starting next task**
- run tests after each change
- maintain backward compatibility: значение всегда присутствует (resolve_account требует
  непустой `client_id`), новых обязательных параметров у оператора не появляется.

## Testing Strategy
- **unit tests**: обязательны в каждой задаче с изменением кода.
- **e2e tests**: в проекте отсутствуют UI/e2e-тесты — не применимо.
- Тестовый прогон: `pytest` (см. `pyproject.toml`).

## Progress Tracking
- mark completed items with `[x]` immediately when done
- add newly discovered tasks with ➕ prefix
- document issues/blockers with ⚠️ prefix
- keep plan in sync with actual work done

## Solution Overview
- Вставить `"client_id"` в `CALL_FIELDS` между `"date"` и `"object_name"`.
- Изменить сигнатуру `_map_record(self, raw, client_id)` и вставить `"client_id": client_id`
  в возвращаемый dict сразу после `date_`.
- В `get_calls` резолвить `auth = self._get_auth()` (уже есть) и передавать `auth.client_id`
  во все вызовы `_map_record` (первая страница + последующие).
- Оператор и `_CSV_FIELDS` — без изменений кода: порядок колонок и JSON-ключей протянется
  автоматически. `snapshot_ts` по-прежнему добавляется в конце (JSON-only), теперь после
  `is_targeted`, а `client_id` стоит на позиции 3.

## Technical Details
- Итоговый порядок полей записи (13):
  `call_datetime, date, client_id, object_name, incoming_phone, internal_phone,
  wait_duration, call_duration, revenue, object_type, campaign_tariff, client_tariff, is_targeted`.
- JSON-строка при `add_snapshot_ts=True`: те же 13 полей + `snapshot_ts` в конце (14).
- CSV: заголовок и колонки = 13 полей (`snapshot_ts` в CSV не попадает — без изменений в этой логике).
- Значение `client_id` — сырое (несанитизированное) значение из `AccountAuth.client_id`
  (то же, что уходит в API как `clientId`). Санитизация применяется только к path-компонентам,
  не к содержимому записи.

## What Goes Where
- **Implementation Steps** (`[ ]`): правки хука, тестов, README, CONTEXT.md, примера DAG.
- **Post-Completion** (no checkboxes): загрузка в S3/BQ в реальном DAG у потребителя — при
  добавлении колонки в целевую таблицу BQ может потребоваться миграция схемы (внешнее действие).

## Implementation Steps

### Task 1: Add `client_id` to `CALL_FIELDS` and `_map_record` (hook)

**Files:**
- Modify: `airflow_provider_yandex_realty/hooks/yandex_realty.py`
- Modify: `tests/test_hook.py`

- [x] вставить `"client_id",` в `CALL_FIELDS` между `"date"` и `"object_name"`
- [x] обновить docstring/комментарий у `CALL_FIELDS` и `_map_record` («12-field» → «13-field»)
- [x] изменить сигнатуру на `_map_record(self, raw: dict, client_id: str) -> dict`
      (новый параметр без значения по умолчанию → все места вызова обязаны его передавать)
- [x] в возвращаемом dict вставить `"client_id": client_id` сразу после `"date": date_`
- [x] в `get_calls` передать `auth.client_id` в **оба** вызова `_map_record`
      (первая страница — стр. 197, последующие — стр. 203)
- [x] обновить ВСЕ 8 мест вызова `_map_record` в `tests/test_hook.py`
      (строки 73, 91, 95, 99, 103, 109, 118, 125) — добавить `client_id=...`, иначе `TypeError`
- [x] переименовать `test_full_record_12_fields` → `test_full_record_13_fields`, проверка «13 fields»,
      порядок ключей = `CALL_FIELDS`, `record["client_id"]` на позиции после `date`
- [x] добавить тест: значение `client_id` в записях `get_calls` берётся из `auth.client_id`
      (multi- и single-режим через pre-populated `_auth`)
- [x] run tests — must pass before task 2

### Task 2: Propagate to operator JSON/CSV output (tests only)

**Files:**
- Modify: `tests/test_operator.py`

- [x] обновить хелпер `_make_record` в `tests/test_operator.py`: добавить `"client_id"` после `"date"`
- [x] обновить `test_csv_header_matches_mapped_record_keys` (стр. 251): вызов `_map_record` теперь
      требует `client_id=...`; заголовок CSV должен содержать `client_id` на позиции после `date`
- [x] добавить проверку JSON-вывода: `client_id` присутствует и стоит после `date`
      (порядок ключей в записи)
- [x] добавить проверку CSV-вывода: колонка `client_id` присутствует в `reader.fieldnames`
      сразу после `date`
- [x] проверить взаимодействие с `snapshot_ts`: при `add_snapshot_ts=True` в JSON есть и
      `client_id` (поз. 3), и `snapshot_ts` (в конце); в CSV — только `client_id`
- [x] run tests — must pass before task 3

### Task 3: Sync docs and example DAG schema

**Files:**
- Modify: `README.md`
- Modify: `CONTEXT.md`
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [x] README.md: обновить перечень колонок (12 → 13), добавить `client_id` после `date`
- [x] CONTEXT.md: обновить описание `CALL_FIELDS` / `_CSV_FIELDS` и добавить строку про `client_id`
- [x] `examples/bq_and_s3_multi_account_dag.py`: добавить в `BQ_SCHEMA` колонку
      `{"name": "client_id", "type": "STRING", "mode": "NULLABLE"}` после `date`;
      поправить комментарий «12 …» → «13 …»
- [x] `tests/test_example_dag_multi_account.py` (ОБЯЗАТЕЛЬНО, не условно): `BQ_SCHEMA` станет
      14 записей — изменить `assert len(mod.BQ_SCHEMA) == 13` → `== 14` (стр. 121) и поправить
      docstring/комментарий «12 CALL_FIELDS + snapshot_ts» → «13 CALL_FIELDS + snapshot_ts» (стр. 119)
- [x] run tests — must pass before next task

### Task 4: Verify acceptance criteria
- [x] `client_id` присутствует в JSON и CSV на позиции сразу после `date`
- [x] значение берётся из connection (`AccountAuth.client_id`) в multi- и single-режиме
- [x] `snapshot_ts` по-прежнему JSON-only и стоит в конце записи
- [x] запись содержит 13 полей; `list(record.keys()) == list(CALL_FIELDS)`
- [x] run full test suite: `pytest`
- [x] проект не имеет e2e-тестов — шаг пропущен осознанно (skipped - no e2e in project)

### Task 5: [Final] Update documentation
- [x] финальная вычитка README.md / CONTEXT.md на согласованность (13 полей, `client_id` после `date` — подтверждено; leftover «12» не найдено)
- [x] обновить CLAUDE.md, если появились новые паттерны (skipped — новых паттернов не введено)
- [x] move this plan to `docs/plans/completed/` (harness moves plan after finalize)

## Post-Completion
*Items requiring manual intervention or external systems — no checkboxes, informational only*

**External system updates** (if applicable):
- В реальных DAG-потребителях, льющих данные в BigQuery/другую целевую таблицу, при
  добавлении колонки `client_id` может потребоваться миграция схемы целевой таблицы
  (ALTER/добавление NULLABLE-колонки) до первой загрузки новых файлов.
- Ранее выгруженные исторические файлы `client_id` не содержат — при накоплении учитывать
  разнородность схемы (NULLABLE-колонка это покрывает).
