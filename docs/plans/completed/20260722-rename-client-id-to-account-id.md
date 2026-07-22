# Rename export column `client_id` → `account_id`

## Overview
- Переименовать **выходную** колонку выгрузки звонков `client_id` → `account_id`
  ради единообразия имён полей во всех провайдерах (avito и др.).
- Меняется **только имя колонки** в экспорте (JSON + CSV). Значение колонки и вся
  логика остаются прежними: значение по-прежнему сырой `AccountAuth.client_id`.
- Колонка стоит на позиции 3 (сразу после `date`) — позиция не меняется.

## Context (from discovery)
- `client_id` в кодовой базе живёт в **двух независимых ролях**:
  - **Вход (connection / API)** — идентификатор кабинета из `extra`:
    `_AccountEntry.client_id`, `AccountAuth.client_id`, `single_client_id`,
    `parse_connection`, `resolve_account`, и уход в запрос как
    `"clientId": auth.client_id` (`hooks/yandex_realty.py:109`). **НЕ трогаем** —
    имя завязано на протокол Яндекса и формат коннекшена.
  - **Выход (выгрузка)** — колонка в `CALL_FIELDS` / `_map_record` (JSON + CSV).
    **Это и переименовываем.**
- Колонка уже зарелизена как `client_id` в **0.2.0** (2026-07-21) — переименование
  фиксируем новой секцией `## [Unreleased]` в CHANGELOG, запись 0.2.0 не переписываем.
- Значение остаётся прежним (решение пользователя: «меняется только имя колонки и всё»).
- `CALL_FIELDS` — единственный источник правды для порядка/имён колонок; и
  `_map_record` (JSON), и `_CSV_FIELDS = list(CALL_FIELDS)` (CSV) следуют ему.

## Development Approach
- **Testing approach**: Regular (правка мелкая и механическая; тесты обновляются
  в той же задаче, что и код/данные, и должны быть зелёными перед следующей задачей).
- Правка чисто механическая — не раздувать лишними задачами.
- Все тесты должны проходить перед переходом к следующей задаче.

## Testing Strategy
- **Unit tests**: обновить ассерты по **выходной** записи в `tests/test_hook.py` и
  `tests/test_operator.py`. Вызовы `_map_record(..., client_id="...")` — это имя
  **параметра**, оно остаётся `client_id`, менять его не нужно.
- **Негативный контракт** переименования: явно проверить, что старого экспортного
  ключа `client_id` больше нет в JSON-записи, CSV-заголовке и BQ-схеме.
- **Сырое значение**: отдельный тест с санитизированным селектором `account_id`
  (`a_b_c`) и несанитизированным connection `client_id` (`a.b/c`) — экспортное
  значение должно остаться сырым (`a.b/c`), а не подмениться селектором. Это ловит
  ошибочную реализацию через `self.account_id` вместо `auth.client_id`.
- Отдельных e2e-тестов в проекте нет; `tests/test_example_dag_multi_account.py`
  проверяет BQ-схему динамически через `CALL_FIELDS` — добавляется независимый
  ассерт публичного имени колонки `account_id`.

## Progress Tracking
- Отмечать выполненное `[x]` сразу.
- Новые задачи — с префиксом ➕, блокеры — с префиксом ⚠️.

## Solution Overview
- Единственная содержательная правка — заменить строку `"client_id"` на
  `"account_id"` в `CALL_FIELDS` и ключ `"client_id"` на `"account_id"` в dict,
  который возвращает `_map_record`. Всё остальное (тесты, доки, пример BQ-схемы,
  CHANGELOG) — синхронизация с этим переименованием.
- Внутренний параметр `_map_record(..., client_id: str)` и источник значения
  `auth.client_id` **остаются** — это вход. В docstring уточняется, что выходная
  колонка теперь называется `account_id`.

## Technical Details
- `CALL_FIELDS` порядок не меняется — `account_id` встаёт ровно на место `client_id`
  (позиция 3, после `date`). Длина списка остаётся 13.
- `test_bq_schema_has_14_fields` строит ожидаемые имена из `CALL_FIELDS` —
  обновится автоматически, нужен только правильный комментарий.

## What Goes Where
- **Implementation Steps**: код хука, тесты, документация, пример DAG, CHANGELOG.
- **Post-Completion**: миграция схемы целевой таблицы у потребителей (BQ-колонка
  переименовывается) и учёт того, что ранее выгруженные файлы 0.2.0 содержат
  колонку `client_id` — это на стороне потребителя, вне репозитория.

## Implementation Steps

### Task 1: Переименовать выходную колонку в хуке

**Files:**
- Modify: `airflow_provider_yandex_realty/hooks/yandex_realty.py`
- Modify: `tests/test_hook.py`

- [x] `hooks/yandex_realty.py:30` — в `CALL_FIELDS` заменить `"client_id"` → `"account_id"`
- [x] `hooks/yandex_realty.py:170` — в возвращаемом dict `_map_record` заменить ключ
      `"client_id": client_id` → `"account_id": client_id`
- [x] `hooks/yandex_realty.py:149-154` — параметр `_map_record(..., client_id: str)` и
      источник `auth.client_id` (строки ~204, ~210) **оставить как есть**; поправить
      только формулировку docstring: выходная колонка теперь `account_id`
      (значение — тот же сырой `AccountAuth.client_id`)
- [x] `tests/test_hook.py` — обновить ассерты по **выходной** записи:
      `record["client_id"]` → `record["account_id"]` (~стр. 79);
      `r["client_id"]` → `r["account_id"]` в `test_client_id_from_auth_multi_mode`
      (~291) и `..._single_mode` (~308); комментарии «client_id sits right after date»
      → `account_id`. Вызовы `_map_record(..., client_id="...")` (имя параметра) **не трогать**
- [x] **негативный контракт**: добавить `assert "client_id" not in record` (напр. в
      `test_full_record_13_fields`). Примечание: там уже есть
      `list(record.keys()) == list(CALL_FIELDS)`, так что проверка избыточна («belt &
      suspenders»); несущие негативные проверки — в JSON/CSV/BQ (Task 2, Task 3)
- [x] **тест сырого значения** (защита от подмены санитизированным `account_id`):
      добавить в `TestGetCalls` случай, где селектор санитизирован, а сырой client_id
      несанитизирован. Multi-режим: `account_id="a_b_c"`, connection
      `accounts=[{"client_id": "a.b/c"}]` → сначала `assert len(result) == <N>` (защита
      от ложного зелёного на пустом списке, как в `test_client_id_from_auth_multi_mode`
      ~стр. 289), затем `all(r["account_id"] == "a.b/c" for r in result)` — сырое
      значение, **не** `a_b_c`. Так тест ловит ошибочную реализацию через
      `self.account_id` вместо `auth.client_id`
- [x] прогнать `pytest tests/test_hook.py` — должно быть зелёным перед следующей задачей

### Task 2: Обновить тесты оператора

**Files:**
- Modify: `tests/test_operator.py`

- [x] хелпер `_make_record` (стр. 46): `"client_id": "client-xyz"` → `"account_id": "client-xyz"`
- [x] ассерты JSON-вывода: `first["client_id"]` → `first["account_id"]`; проверки позиции
      после `date` (~стр. 105-108) — ключ `"client_id"` → `"account_id"`
- [x] ассерты CSV-вывода: `reader.fieldnames` проверки (~стр. 128, 131) и блоки
      ~212-214, ~243-245 — `"client_id"` → `"account_id"`
- [x] в тех же блоках обновить поясняющие комментарии, описывающие **выходную**
      колонку (~стр. 105, 130, 212, 243: «client_id is present…», «client_id column
      sits immediately after date») → `account_id`
- [x] вызов `_map_record(raw_call, client_id="client-xyz")` (стр. 267) — имя параметра,
      **оставить** `client_id`
- [x] **негативный контракт**: добавить `assert "client_id" not in first` (JSON) и
      `assert "client_id" not in reader.fieldnames` (CSV) — старой колонки быть не должно
- [x] прогнать `pytest tests/test_operator.py` — зелёное перед следующей задачей

### Task 3: Обновить документацию, пример DAG и CHANGELOG

**Files:**
- Modify: `README.md`
- Modify: `CONTEXT.md`
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`
- Modify: `CHANGELOG.md`

- [x] `README.md:119` — в списке колонок выгрузки `client_id` → `account_id`
- [x] `CONTEXT.md:58` — «Поле `client_id` стоит сразу после `date`» → `account_id`;
      пояснение «значение — резолвленный `AccountAuth.client_id`» сохранить
- [x] `examples/bq_and_s3_multi_account_dag.py:78` — BQ-схема:
      `{"name": "client_id", "type": "STRING", "mode": "NULLABLE"}` → `{"name": "account_id", ...}`
- [x] `tests/test_example_dag_multi_account.py:124` — поправить комментарий; ассерт
      `== list(CALL_FIELDS) + ["snapshot_ts"]` остаётся (обновится сам)
- [x] **независимый ассерт имени колонки** в `test_bq_schema_has_14_fields` (или новый
      тест): `[f["name"] for f in mod.BQ_SCHEMA][2] == "account_id"` (позиция 3, после
      `date`) и `"client_id" not in {f["name"] for f in mod.BQ_SCHEMA}` — фиксирует
      публичное имя независимо от `CALL_FIELDS`
- [x] `CHANGELOG.md` — добавить секцию `## [Unreleased]` с `### Changed`, пометить
      **BREAKING**: renamed export column `client_id` → `account_id` (единообразие имён
      полей во всех провайдерах). Указать миграционные последствия: потребителям нужно
      переименовать колонку в схеме целевой таблицы (напр. BigQuery); исторические файлы
      0.2.0 содержат старое имя `client_id`. Запись 0.2.0 **не трогать**
- [x] прогнать `pytest tests/test_example_dag_multi_account.py` — зелёное

### Task 4: Verify acceptance criteria
- [x] прогнать полный набор: `pytest`
- [x] аудит остаточных вхождений (ограничить область — не заходить в `.venv`/`build`/`dist`):
      `rg -n 'client_id' airflow_provider_yandex_realty tests examples` и отдельно по докам
      `rg -n 'client_id' README.md CONTEXT.md CHANGELOG.md docs/plans`.
      Убедиться, что оставшиеся вхождения только input-side и намеренно сохранённые;
      выходной колонки `client_id` не осталось. Легитимный whitelist оставшихся вхождений:
      - `accounts.py` (весь разбор connection: `_AccountEntry.client_id`,
        `AccountAuth.client_id`, `single_client_id`, `parse_connection`, `resolve_account`)
      - `hooks/yandex_realty.py`: `"clientId": auth.client_id`, имя параметра
        `_map_record(..., client_id)`, источники `auth.client_id`
      - имена тест-функций `test_client_id_from_auth_multi_mode` / `..._single_mode`
        (`test_hook.py:261, 293`) и их комментарии про источник значения (~263, 290) —
        описывают `client_id`-источник, втекающий в выходную колонку; **оставляем**
      - вызовы `_map_record(..., client_id="...")` в тестах (имя параметра)
      - `docs/plans/completed/*` и запись 0.2.0 в CHANGELOG
- [x] проверить, что `account_id` присутствует в JSON и CSV на позиции сразу после `date`
- [x] проверить, что значение колонки не изменилось (сырой `AccountAuth.client_id`)

### Task 5: [Final] Финализация
- [x] финальная вычитка README.md / CONTEXT.md / CHANGELOG.md на согласованность
- [x] переместить этот план в `docs/plans/completed/` (skipped mid-run — harness moves plan after all phases)

## Post-Completion
*Требует ручного вмешательства / внешних систем — без чекбоксов, информационно*

**External system updates:**
- Потребители выгрузки (напр. целевая таблица BigQuery) должны переименовать
  колонку `client_id` → `account_id` в схеме таблицы — иначе загрузка новых файлов
  не сойдётся со старой схемой.
- Ранее выгруженные исторические файлы версии 0.2.0 содержат колонку `client_id`;
  при накоплении данных учитывать смену имени колонки между 0.2.0 и текущей версией.
