# Airflow Provider: Яндекс Недвижимость — сбор звонков

## Overview

Создать Airflow-провайдер `airflow-provider-yandex-realty` для получения статистики звонков из
партнёрского API Яндекс Недвижимости. Провайдер следует паттернам существующих провайдеров
(`airflow-provider-avito`, `airflow-provider-cian`):
- Hook инкапсулирует авторизацию и пагинацию
- Operator собирает звонки за период, группирует по дате, пишет файлы на диск
- Multi-account через `extra.accounts` в одном Airflow Connection
- `add_snapshot_ts=True` для накопления исторических снимков

## Context (from discovery)

- Репозиторий `/home/mgcom/mkozhin/airflow-provider-yandex-realty` — уже содержит `CONTEXT.md`, `docs/adr/` (ADR-0001, ADR-0002), `.gitignore`; кода провайдера ещё нет
- Эталон 1: `airflow-provider-avito` — CALL_FIELDS tuple, AvitoHook (OAuth2 + retry), AvitoCallsOperator, accounts.py, multi-account
- Эталон 2: `airflow-provider-cian` — accounts.py с resolve_token, CianHook (Bearer), CianBuilderReportsOperator

## API Яндекс Недвижимости

- **URL**: `GET https://api.realty.yandex.net/2.0/publicPartner/calls`
- **Auth**:
  - `X-Authorization: {partner_key}` — общий для всего партнёра
  - `Authorization: OAuth {token}` — один на коннекшен (хранится в `conn.password`)
- **Параметры**: `clientId` (обязательный), `agencyId` (обязательный), `fromDate`, `toDate`, `pageNum`, `pageSize=100`
- **Ответ**: `{totalCalls, totalPages, calls: [{timestamp, objectName, incomingPhone, internalPhone, waitDuration, callDuration, revenue, objectType, campaignTariff, clientTariff}]}`
- **Пагинация**: page-based, `pageNum` 0..`totalPages`-1

## Connection Structure

**Multi-account** (основной сценарий):
```
password = "y0__wgB..."                          ← Authorization: OAuth (настоящий секрет)
extra = {
  "x_authorization": "Vertis public-partner-...",  ← X-Authorization header
  "agency_id": "417938",                            ← один на весь коннекшен
  "accounts": [
    {"client_id": "103575674"},
    {"client_id": "67890"}
  ]
}
```

**Single-account**:
```
password = "y0__wgB..."
extra = {
  "x_authorization": "Vertis public-partner-...",
  "agency_id": "417938",
  "client_id": "103575674"
}
```

**Поля коннекшена:**
- `password` — OAuth-токен. Хранится **без префикса** `OAuth `. Код добавляет его при запросе: `Authorization: OAuth {token}`. Хранить `"OAuth_xxx"` нельзя — получится `Authorization: OAuth OAuth_xxx` → 401.
- `extra.x_authorization` — партнёрский ключ Яндекса (`X-Authorization`). Один на всех партнёрских клиентов, но вынесен в конфиг чтобы не прошивать жёстко в коде.
- `extra.agency_id` — идентификатор агентства. Один на коннекшен; при необходимости разных — создаётся отдельный коннекшен.
- `extra.accounts[i].client_id` — идентификатор кабинета (multi-mode). Он же используется как `account_id` в операторе и как компонент пути к файлу.
- `extra.client_id` — идентификатор кабинета (single-mode).

## CALL_FIELDS (12 полей + опциональный snapshot_ts)

| Поле | Источник |
|------|---------|
| `call_datetime` | `timestamp` из API |
| `date` | `call_datetime[:10]` (вычисляемое) |
| `object_name` | `objectName` |
| `incoming_phone` | `incomingPhone` |
| `internal_phone` | `internalPhone` |
| `wait_duration` | `waitDuration` |
| `call_duration` | `callDuration` |
| `revenue` | `revenue` |
| `object_type` | `objectType` |
| `campaign_tariff` | `campaignTariff` |
| `client_tariff` | `clientTariff` |
| `is_targeted` | `revenue > 0` (вычисляемое) |
| `snapshot_ts` | время старта DAG-рана (только JSON, только при `add_snapshot_ts=True`) |

## Development Approach

- **testing approach**: Regular (код → тесты)
- Каждый таск завершается до перехода к следующему
- Все тесты должны проходить перед следующим тасков
- Нет внешних зависимостей кроме `apache-airflow` и `requests`

## Solution Overview

```
airflow_provider_yandex_realty/
  __init__.py          ← get_provider_info()
  accounts.py          ← list_accounts(), resolve_credentials()
  hooks/
    __init__.py
    yandex_realty.py   ← YandexRealtyHook, CALL_FIELDS
  operators/
    __init__.py
    calls.py           ← YandexRealtyCallsOperator, CallRecord
tests/
  __init__.py
  test_provider_info.py
  test_accounts.py
  test_hook.py
  test_operator.py
examples/
  bq_and_s3_multi_account_dag.py
pyproject.toml
.gitignore
```

**Логика получения данных**: один запрос на весь период (`fromDate`..`toDate`) с пагинацией,
группировка по `date` в памяти, запись отдельного файла на каждый день.
Sleep 0.2 сек между страницами. Retry backoff [1, 2, 4] на 429/5xx.

## Implementation Steps

### Task 1: Инфраструктура пакета

**Files:**
- Create: `pyproject.toml`
- Create: `README.md`
- Create: `.gitignore`
- Create: `airflow_provider_yandex_realty/__init__.py`
- Create: `airflow_provider_yandex_realty/_version.py`
- Create: `airflow_provider_yandex_realty/hooks/__init__.py`
- Create: `airflow_provider_yandex_realty/operators/__init__.py`
- Create: `tests/__init__.py`

- [x] создать `pyproject.toml` (setuptools-scm, зависимости `apache-airflow>=2.9.1,<3.0`, `requests>=2.28`, entry_point `apache_airflow_provider`, `readme = "README.md"`, **обязательно** `[project.optional-dependencies] dev = ["pytest>=7.0"]` — CI в `publish.yml` делает `pip install -e ".[dev]"`)
- [x] создать `README.md` (минимальный: описание, установка, пример Connection) — обязателен для `uv build`
- [x] создать `.gitignore` (по образцу avito-провайдера; `_version.py` входит в gitignore — setuptools-scm генерирует его при сборке, в git не коммитится)
- [x] создать `airflow_provider_yandex_realty/__init__.py` с `get_provider_info()`
- [x] `_version.py` в git не коммитится (генерируется setuptools-scm при сборке); `__init__.py` импортирует версию через fallback `try: from ._version import version` / `except ImportError: version = "0.0.0"` — чтобы чистый clone без сборки не падал на импорте (заглушку `_version.py` для локального прогона тестов можно создать, но не коммитить)
- [x] создать пустые `hooks/__init__.py`, `operators/__init__.py`, `tests/__init__.py`
- [x] создать `tests/test_provider_info.py` — проверяет структуру `get_provider_info()`
- [x] запустить `python -c "from airflow_provider_yandex_realty import get_provider_info; print(get_provider_info())"` — убедиться что импортируется

### Task 2: accounts.py — работа с Connection

**Files:**
- Create: `airflow_provider_yandex_realty/accounts.py`
- Create: `tests/test_accounts.py`

- [x] создать `Account` dataclass с санитизацией `id` (`re.sub(r"[^\w-]", "_", id)`) — публичный, без секретов; `id` = `client_id` из коннекшена
- [x] создать внутренний `_AccountEntry` dataclass: только `client_id: str` (всё остальное на уровне коннекшена)
- [x] создать внутренний `_YandexRealtyConnectionConfig` dataclass: `accounts: list[_AccountEntry]` (multi-mode), `single_client_id: str | None` (single-mode), `x_authorization: str | None`, `agency_id: str | None`
- [x] создать `AccountAuth` dataclass: `x_authorization: str`, `token: str`, `client_id: str`, `agency_id: str` — публичный, только для хука (не для оператора)
- [x] реализовать `parse_connection(extra: dict) -> _YandexRealtyConnectionConfig` — best-effort, **никогда не бросает исключений**: пропускает non-dict записи в `accounts` (WARNING), пропускает записи без `client_id` (WARNING), захватывает `extra.x_authorization`, `extra.agency_id`, `extra.client_id`; дедупликация не нужна здесь — в `list_accounts`. WARNING логирует только факт пропуска (индекс/причину), **без значений полей** — не логировать секреты (по образцу `_redact` у avito), с учётом будущего расширения `_AccountEntry`
- [x] реализовать `list_accounts(conn_id) -> list[Account]` — вызывает `parse_connection`, дедупликация по `client_id` (WARNING), catch-all → `[]`; `Account(id=entry.client_id)`
- [x] реализовать `resolve_account(conn, account_id) -> AccountAuth` — вызывает `parse_connection`; `token = conn.password`; `x_authorization = config.x_authorization` (raise если нет); `agency_id = config.agency_id` (raise если нет); multi-mode: ищет `_AccountEntry`, у которого санитизированный `client_id` (та же нормализация `re.sub(r"[^\w-]", "_", ...)`, что в `Account.id`) равен `account_id`, бросает если не найден; single-mode: берёт `config.single_client_id`, бросает если нет
- [x] написать `tests/test_accounts.py`: `parse_connection` (пустой extra, несколько аккаунтов, non-dict запись, отсутствующий `client_id`, все поля уровня коннекшена); `list_accounts` (дедупликация, catch-all → `[]`); `resolve_account` (multi/single, отсутствующий аккаунт, отсутствующий x_authorization, отсутствующий agency_id, отсутствующий client_id)
- [x] запустить тесты — должны проходить

### Task 3: YandexRealtyHook

**Files:**
- Create: `airflow_provider_yandex_realty/hooks/yandex_realty.py`
- Create: `tests/test_hook.py`

- [x] объявить `CALL_FIELDS: tuple[str, ...]` (12 полей в порядке из дизайна)
- [x] реализовать `YandexRealtyHook(conn_id, account_id)` наследующий `BaseHook` с атрибутами класса `conn_name_attr = "yandex_realty_conn_id"`, `default_conn_name = "yandex_realty_default"`, `conn_type = "http"`, `hook_name = "Yandex Realty Partner API"` — обязательны для отображения хука в Airflow UI; `self._auth: AccountAuth | None = None` в `__init__`
- [x] метод `_get_auth(self) -> AccountAuth` — lazy-кэш: если `self._auth is None`, вызывает `resolve_account(self.get_connection(...), self.account_id)`, кэширует; возвращает `self._auth`. `get_connection` вызывается **ровно один раз** на весь жизненный цикл хука
- [x] метод `_make_request(self, auth: AccountAuth, page: int, date_from: str, date_to: str, page_size: int = 100) -> dict` — GET запрос, заголовки `X-Authorization: {auth.x_authorization}` и `Authorization: OAuth {auth.token}` (префикс добавляется в коде), параметры `clientId`, `agencyId` (обязателен, шлётся всегда), `fromDate`/`toDate` в формате `YYYY-MM-DD`, `pageNum=page`, `pageSize=page_size`; retry backoff [1, 2, 4] на 429/5xx; явно ловить `requests.RequestException` и ошибки JSON decode → `AirflowException`; raise `AirflowException` на все остальные HTTP-ошибки
- [x] метод `_map_record(self, raw: dict) -> dict` — маппит поля API → CALL_FIELDS; null-guard: `date = call_datetime[:10] if call_datetime else None`, `is_targeted = revenue is not None and revenue > 0`
- [x] метод `get_calls(self, date_from: str, date_to: str) -> list[dict]` — вызывает `_get_auth()` **один раз**, передаёт `auth` в каждый `_make_request`; пагинация (pageNum 0..totalPages-1), обрабатывает `totalPages == 0` (пустой результат), sleep 0.2s между страницами, возвращает список смапленных записей
- [x] метод `test_connection(self) -> tuple[bool, str]` — делает запрос за сегодня через `_make_request(..., page_size=1)`, проверяет соединение
- [x] написать `tests/test_hook.py`: `_map_record` (все поля, `is_targeted=True` при revenue>0, `is_targeted=False` при revenue=0, `is_targeted=False` при revenue=None, `date=None` при timestamp=None), `get_calls` (одна страница, несколько страниц, `totalPages==0` → пустой список), retry (429 → sleep → retry, 500 → backoff), `_make_request` (401 → AirflowException); тест кэша: при N страницах `get_connection` вызывается ровно один раз
- [x] запустить тесты — должны проходить

### Task 4: YandexRealtyCallsOperator

**Files:**
- Create: `airflow_provider_yandex_realty/operators/calls.py`
- Create: `tests/test_operator.py`

- [x] объявить `CallRecord` TypedDict с полями `date`, `path`, `snapshot_ts`
- [x] реализовать `YandexRealtyCallsOperator` наследующий `BaseOperator`:
  - параметры: `conn_id`, `date_from`, `date_to`, `base_dir="/tmp/yandex_realty"`, `output_format="json"`, `account_id=None`, `add_snapshot_ts=False`
  - `template_fields = ("date_from", "date_to", "conn_id")`
  - `ui_color = "#ffdb4d"` (цвет бренда Яндекса)
- [x] метод `_build_path(run_id, date, account_id) -> str` — путь `{base_dir}/{account_id}/{safe_run_id}/{date}.{ext}`
- [x] метод `_write(records, path)` — JSON (NDJSON) или CSV через `_CSV_FIELDS = list(CALL_FIELDS)`
- [x] метод `execute(context) -> list[CallRecord]` — вызывает хук, группирует по дате, добавляет `snapshot_ts` **только в JSON-ветке** при `add_snapshot_ts=True` (CSV колонку не получает), пишет файлы, возвращает список `CallRecord`
- [x] написать `tests/test_operator.py`: execute (несколько дат → несколько файлов, содержимое файлов, snapshot_ts добавляется/не добавляется, CSV vs JSON, **CSV не содержит колонку `snapshot_ts`** даже при `add_snapshot_ts=True`)
- [x] запустить тесты — должны проходить

### Task 5: Пример DAG

**Files:**
- Create: `examples/bq_and_s3_multi_account_dag.py`
- Create: `tests/test_example_dag_multi_account.py`

- [x] создать `examples/bq_and_s3_multi_account_dag.py` по образцу `airflow-provider-avito/examples/bq_and_s3_multi_account_dag.py`:
  - импортирует `list_accounts`, `YandexRealtyCallsOperator`
  - TaskGroup на каждый аккаунт: collect → upload_gcs → load_bq + upload_s3 → cleanup
  - BQ схема из 12 полей CALL_FIELDS + поле `snapshot_ts STRING NULLABLE` (для исторического накопления); `add_snapshot_ts=True` в операторе; `write_disposition=WRITE_APPEND` в BQ-загрузке
  - Hive-партиции для S3: `_year=.../_month=.../_day=.../_date=.../{date}.json`
- [x] создать `tests/test_example_dag_multi_account.py` по образцу `/home/mgcom/mkozhin/airflow-provider-avito/tests/test_example_dag_multi_account.py`: заглушки для `airflow.providers.amazon` и `airflow.providers.google` через `sys.modules`, патч `list_accounts`, smoke-test что DAG импортируется и создаётся без ошибок
- [x] запустить тесты — должны проходить

### Task 6: Финальная проверка

- [x] запустить полный набор тестов: `python -m pytest tests/ -v` (64 passed)
- [x] проверить что все 5 тест-файлов проходят (provider_info 2, accounts 21, hook 20, operator 13, example_dag 8 = 64)
- [x] проверить импорт пакета: `python -c "import airflow_provider_yandex_realty; print('ok')"` (ok; get_provider_info() тоже работает)
- [x] переместить план в `docs/plans/completed/` (выполняется harness в конце run)

## Post-Completion

**Инициализация uv и установка зависимостей:**
```bash
uv init --no-package
uv add apache-airflow requests
uv add --dev pytest
uv sync
```

**Ручное тестирование с реальным API:**
- Добавить Airflow Connection с реальными токенами
- Запустить пример DAG на небольшом диапазоне дат
- Проверить что `is_targeted` корректно определяется по `revenue > 0`
- Проверить что `snapshot_ts` позволяет накапливать историю при повторных запусках

**Публикация:**
- `uv build` → wheel + sdist
- Опубликовать на PyPI если нужно
