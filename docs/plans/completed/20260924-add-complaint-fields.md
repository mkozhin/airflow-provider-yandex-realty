# Выгрузка полей жалобы (complaint) по звонку

## Overview
- Партнёрское API (`/2.0/publicPartner/calls`) отдаёт в записи звонка новый
  необязательный объект `complaint` — он передаётся, только если по звонку есть
  жалоба:
  - `complaint.status` — string, `accepted` / `rejected` / `in_review`;
  - `complaint.refundAmount` — integer, сумма возврата в рублях (только для
    `accepted`).
- Сейчас `_map_record` выбирает поля по явному списку, и `complaint` молча
  отбрасывается — данные о жалобах и возвратах теряются.
- Добавляем две плоские колонки `complaint_status` и `complaint_refund_amount`
  в каноническую схему выгрузки (JSON и CSV). Схема: 13 → 15 полей.
- Определение `is_targeted` (`revenue > 0`) **не меняется**. Работа с
  `agencyId` **не меняется**.

## Context (from discovery)
- `airflow_provider_yandex_realty/hooks/yandex_realty.py` — `CALL_FIELDS`
  (единственный источник правды по именам и порядку полей) и
  `YandexRealtyHook._map_record` (докстринг упоминает «13-field»).
- `airflow_provider_yandex_realty/operators/calls.py` — `_CSV_FIELDS =
  list(CALL_FIELDS)`, подхватывает новые поля автоматически; кода не меняем.
- `examples/bq_and_s3_multi_account_dag.py` — `BQ_SCHEMA` ведётся вручную,
  тест требует `CALL_FIELDS + ["snapshot_ts"]`.
- Тесты с зашитым числом полей: `tests/test_hook.py::test_full_record_13_fields`,
  `tests/test_example_dag_multi_account.py::test_bq_schema_has_14_fields`.
- Документация: `README.md` / `README_RU.md` (раздел Output, «13 canonical
  `CALL_FIELDS`»), `CONTEXT.md` (термин Call и seam `CALL_FIELDS`),
  `CHANGELOG.md`.
- `tests/test_operator.py::_make_record` — ручная 13-ключевая запись,
  нужно расширить.
- Комментарий над `BQ_SCHEMA` (`examples/bq_and_s3_multi_account_dag.py:73`)
  упоминает «13 CALL_FIELDS».
- Версия — через setuptools-scm по git-тегу; в коде версию не правим.
- Неисполненный план `docs/plans/20260702-reliability-hardening.md` тоже
  правит `hooks/yandex_realty.py`, `tests/test_hook.py` и секцию
  `[Unreleased]` в `CHANGELOG.md`. Логически не конфликтуют; план, который
  выполняется вторым, дописывает свои пункты в уже существующую секцию
  `[Unreleased]`, а не создаёт вторую.

## Development Approach
- **testing approach**: Regular (сначала код, затем тесты)
- complete each task fully before moving to the next
- make small, focused changes
- **CRITICAL: every task MUST include new/updated tests** for code changes in that task
- **CRITICAL: all tests must pass before starting next task** - no exceptions
- **CRITICAL: update this plan file when scope changes during implementation**
- run tests after each change: `pytest`
- maintain backward compatibility (первые 12 колонок остаются на своих местах)

## Testing Strategy
- **unit tests**: required for every task
- **e2e tests**: в проекте нет UI/e2e-тестов

## Progress Tracking
- mark completed items with `[x]` immediately when done
- add newly discovered tasks with ➕ prefix
- document issues/blockers with ⚠️ prefix
- update plan if implementation deviates from original scope
- keep plan in sync with actual work done

## Solution Overview
- Плоские колонки, а не вложенный объект: CSV плоский, а BQ-схема примера
  остаётся простой.
- Порядок — как в ответе API: новые поля сразу после `client_tariff`
  (у API `complaint` идёт после `clientTariff`). Вычисляемый `is_targeted`
  остаётся **последним** полем.
- Итоговый `CALL_FIELDS` (15 полей):
  `call_datetime, date, account_id, object_name, incoming_phone,
  internal_phone, wait_duration, call_duration, revenue, object_type,
  campaign_tariff, client_tariff, complaint_status, complaint_refund_amount,
  is_targeted`.

## Technical Details
- В `_map_record`:
  - `complaint = raw.get("complaint")`;
  - если `complaint` — `dict`: `complaint_status = complaint.get("status")`,
    `complaint_refund_amount = complaint.get("refundAmount")`;
  - иначе (нет ключа, `None`, не-dict) — обе колонки `None`. Битое значение не
    должно ронять весь прогон `get_calls` (та же политика, что для
    `timestamp`/`revenue`).
  - значения передаются как есть, без приведения типов (как остальные поля).
- `is_targeted` не зависит от `complaint`: звонок с `revenue > 0` и
  `accepted`-жалобой остаётся `is_targeted=True`.
- `BQ_SCHEMA` в примере: `complaint_status` — `STRING`,
  `complaint_refund_amount` — `FLOAT` (так же, как `revenue`: оба — рубли),
  оба `NULLABLE`, в том же порядке, что `CALL_FIELDS`, перед `is_targeted`.
- Звонок без жалобы: в JSON — `null` в обеих колонках, в CSV — пустая строка
  (`csv.DictWriter` пишет `None` как `""`, с `QUOTE_ALL` — `""`).

## What Goes Where
- **Implementation Steps** (`[ ]` checkboxes): изменения кода, тестов и
  документации в этом репозитории.
- **Post-Completion** (без чекбоксов): ручная сверка на реальном кабинете,
  релиз-тег. Загрузка выгрузки в хранилища (BQ и т.п.) — зона DAG
  потребителя, не провайдера; от провайдера — только запись Compatibility в
  `CHANGELOG.md`.

## Implementation Steps

### Task 1: Добавить complaint-поля в схему: CALL_FIELDS, _map_record, BQ_SCHEMA

Смена схемы атомарна: `tests/test_example_dag_multi_account.py` сверяет
`BQ_SCHEMA` с `CALL_FIELDS`, поэтому обе константы меняются в одной задаче —
иначе `pytest` (весь `tests/`) не зелёный на её гейте.

**Files:**
- Modify: `airflow_provider_yandex_realty/hooks/yandex_realty.py`
- Modify: `tests/test_hook.py`
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [x] добавить `complaint_status`, `complaint_refund_amount` в `CALL_FIELDS`
      после `client_tariff`, перед `is_targeted`
- [x] добавить в `BQ_SCHEMA` `complaint_status` (STRING) и
      `complaint_refund_amount` (FLOAT) после `client_tariff`, перед
      `is_targeted`; обновить комментарий над `BQ_SCHEMA` (строка 73):
      15 `CALL_FIELDS` + `snapshot_ts`
- [x] в `_map_record` извлечь `complaint.status` / `complaint.refundAmount`
      с защитой от не-dict значения; ключи dict — в порядке `CALL_FIELDS`
- [x] обновить докстринг `_map_record` (15-field)
- [x] расширить `_sample_call` в `tests/test_hook.py` параметром `complaint`
      через sentinel: ключ `"complaint"` попадает в запись, только если
      аргумент передан (по умолчанию ключа нет); случай явного `None` —
      `{**_sample_call(), "complaint": None}`; переименовать `test_full_record_13_fields` →
      `test_full_record_15_fields` (`len == 15`, порядок по `CALL_FIELDS`)
- [x] тесты успеха: `accepted` с `refundAmount` → оба значения; `rejected` /
      `in_review` без `refundAmount` → статус есть, сумма `None`
- [x] тесты краёв: нет ключа `complaint`, `complaint: None`, не-dict
      (`"x"`, `[]`) → обе колонки `None`, запись не падает; пустой `{}` → обе
      колонки `None`
- [x] тест: `revenue > 0` + `accepted`-жалоба → `is_targeted is True`
      (определение целевого не зависит от жалобы)
- [x] переименовать `test_bq_schema_has_14_fields` →
      `test_bq_schema_has_16_fields` (15 `CALL_FIELDS` + `snapshot_ts`),
      обновить докстринг и `len == 16`
- [x] тест: типы новых колонок `BQ_SCHEMA` — `STRING` и `FLOAT`
- [x] run tests (`pytest`, весь `tests/`) - must pass before next task

### Task 2: Проверить complaint-поля в выгрузке оператора (CSV/JSON)

**Files:**
- Modify: `tests/test_operator.py`

- [x] добавить в `_make_record` ключи `complaint_status` /
      `complaint_refund_amount` со значением `None` (после `client_tariff`,
      перед `is_targeted`); сигнатура хелпера не меняется — записи с жалобой
      строятся через `_map_record`
- [x] тест: `list(_make_record(...).keys()) == list(CALL_FIELDS)` — хелпер
      синхронен со схемой
- [x] хелпер `_raw_call(**overrides)` — сырой звонок API; хелпер
      `_read_complaint_cells` — пары (`complaint_status`,
      `complaint_refund_amount`) по строкам записанного JSON/CSV
- [x] тест `test_operator_complaint_fields_from_mapped_records`,
      параметризованный по `output_format`: записи строятся реальным
      `_map_record` из `_raw_call` (с `accepted`-жалобой и без жалобы); JSON —
      значения из API и `null` для звонка без жалобы, CSV — значения текстом и
      пустые ячейки для звонка без жалобы
- [x] `test_csv_header_matches_mapped_record_keys` берёт сырой звонок из
      `_raw_call()`, проверки не меняются: CSV-заголовок равен ключам
      `_map_record` (схема выводится из `CALL_FIELDS`, порядок колонок
      закреплён `test_call_fields_literal_order`)
- [x] run tests - must pass before next task

### Task 3: Verify acceptance criteria
- [x] verify all requirements from Overview are implemented
- [x] verify edge cases are handled (нет жалобы / битый `complaint`)
- [x] verify `is_targeted` и работа с `agencyId` не изменены
- [x] run full test suite: `pytest`

### Task 4: [Final] Update documentation
- [x] `README.md` / `README_RU.md`: раздел Output — 15 колонок, новые поля в
      списке между `client_tariff` и `is_targeted`; кратко описать
      `complaint_status` / `complaint_refund_amount` (при отсутствии жалобы —
      `null` в JSON, пустое значение в CSV)
- [x] `CONTEXT.md`: 15-польный dict в термине Call; seam `CALL_FIELDS` —
      15 полей; строка-термин про complaint-поля
- [x] `CHANGELOG.md`: секция `## [Unreleased]` (если уже есть — дописать в
      неё) — `### Added` (две колонки, JSON и CSV) и `### Compatibility`:
      колонки стоят перед `is_targeted`, `is_targeted` сдвигается с позиции 13
      на 15; тем, кто грузит выгрузку во внешние хранилища (например,
      BigQuery), нужно обновить схему целевой таблицы, иначе загрузка может
      сломаться. Способ миграции не расписывать
- [x] grep на устаревшие «13»/«14» как число полей только по
      `airflow_provider_yandex_realty/`, `tests/`, `examples/`, `README.md`,
      `README_RU.md`, `CONTEXT.md` — ожидаемо пусто. `CHANGELOG.md` и
      `docs/plans/` в поиск не входят: запись Compatibility законно говорит
      «с позиции 13 на 15», и её не переписывать
- [x] move this plan to `docs/plans/completed/` (skipped - the harness moves the plan after all phases finish)

## Post-Completion
*Items requiring manual intervention or external systems - no checkboxes, informational only*

**Manual verification**:
- прогнать выгрузку на реальном кабинете за период, где есть звонки с жалобой,
  и сверить `complaint_status` / `complaint_refund_amount` с кабинетом.

**Release**:
- релиз: переименовать `[Unreleased]` → `[0.3.0] - <дата>` в `CHANGELOG.md`,
  затем тег `v0.3.0` (setuptools-scm).
