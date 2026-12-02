# Domain & Architecture Context — airflow-provider-yandex-realty

## Domain concepts

| Term | Definition |
|---|---|
| **Call** (звонок) | Единичная запись о звонке, возвращаемая партнёрским API Яндекс Недвижимости (`/2.0/publicPartner/calls`). Канонический вид: 15-польный dict, произведённый `YandexRealtyHook._map_record`. |
| **Account / Cabinet** (кабинет) | Рекламный кабинет Яндекс Недвижимости с уникальным `client_id` и OAuth-токеном. Публичная идентичность: `Account(id)` — только санитизированный строковый id, без секретов. |
| **Partner Key** (`x_authorization`) | Партнёрский ключ Яндекс Недвижимости. Общий для всех партнёрских клиентов Яндекса, статичный. Хранится в `extra.x_authorization`. Передаётся в заголовке `X-Authorization`. |
| **OAuth Token** (`token`) | Токен авторизации. Один на коннекшен (не per-account). Хранится в `conn.password` — настоящий секрет. Передаётся в заголовке `Authorization: OAuth {token}`. Хранится **без префикса** `OAuth ` — код добавляет его при запросе. |
| **Agency ID** (`agency_id`) | Идентификатор агентства. Один на коннекшен. Хранится в `extra.agency_id`. При необходимости разных agency_id создаётся отдельный коннекшен. |
| **connection.extra** | JSON в поле *Extra* Airflow Connection. Два валидных вида: *single-form* (`client_id` на верхнем уровне, без `accounts`) и *multi-form* (массив `accounts`, каждый элемент содержит только `client_id`). В обоих видах `x_authorization`, `agency_id` — на верхнем уровне `extra`. |
| **single-form** | `extra` с верхнеуровневым `client_id` и без ключа `accounts`. `conn.login` не используется. |
| **multi-form** | `extra` с массивом `accounts`. Каждая запись содержит только `client_id` — все остальные параметры общие на уровне коннекшена. |
| **is_targeted** | Признак целевого звонка: `revenue is not None and revenue > 0`. Вычисляемое поле, не приходит от API. |
| **complaint_status / complaint_refund_amount** | Поля жалобы по звонку: `complaint.status` (`accepted` / `rejected` / `in_review`) и `complaint.refundAmount` (сумма возврата в рублях; API передаёт её для жалоб в статусе `accepted`) из необязательного объекта `complaint` ответа API. Плоские колонки сразу после `client_tariff`, перед `is_targeted`. Если `complaint` отсутствует, равен `null` или не является объектом — обе колонки `None`. На `is_targeted` не влияют. |
| **snapshot_ts** | Метка времени выгрузки данных (`dag_run.start_date`). Добавляется в JSON-записи при `add_snapshot_ts=True`. Категория — метаданные пайплайна, не время события. Формат: naive-UTC `YYYY-MM-DDTHH:MM:SS` (аналогично avito/cian). |

## Key seams (architectural boundaries)

### `parse_connection(extra: dict) -> _YandexRealtyConnectionConfig`
Модульная функция в `accounts.py`. Единая точка знания о формате `connection.extra`.
Best-effort: никогда не бросает исключений. Пропускает битые записи (WARNING).
Возвращает:
- `config.accounts` — список `_AccountEntry(client_id)` (multi-form)
- `config.single_client_id` — верхнеуровневый `client_id` (single-form)
- `config.x_authorization` — партнёрский ключ (оба режима)
- `config.agency_id` — идентификатор агентства (оба режима)

`token` (`conn.password`) — вне `extra`, обрабатывается в `resolve_account`, не в `parse_connection`.
Вызывающие владеют политикой (raise vs return []).

### `AccountAuth` (публичный, только для хука)
Датакласс: `x_authorization`, `token`, `client_id`, `agency_id: str` (обязателен — `agencyId` всегда передаётся в запросе).
Возвращается `resolve_account`. **Не передаётся в оператор** — оператор не должен иметь доступа к секретам.

### `Account` (публичный)
Датакласс с единственным полем `id: str` (санитизированный). Возвращается `list_accounts`.
Используется в DAG-логике как ключ для TaskGroup. Без секретов.

### `resolve_account(conn, account_id) -> AccountAuth`
Единственная функция резолюции учётных данных. Вызывается только из хука.
- multi-mode: `account_id is not None` — ищет запись в `config.accounts` по нормализованному `client_id`, бросает `AirflowException` если не найдена
- single-mode: `account_id is None` — берёт `single_client_id` из конфига, бросает если отсутствует

`token = conn.password` — всегда, один на коннекшен (не per-account); проверяется один раз и бросает `AirflowException` если пуст. `x_authorization` и `agency_id` берутся из `config` (`extra.x_authorization` / `extra.agency_id`) и оба обязательны.

### `YandexRealtyHook._get_auth(self) -> AccountAuth`
Lazy-кэш: `self._auth` инициализируется `None` в `__init__`, заполняется при первом вызове через `resolve_account`. `get_connection` вызывается **ровно один раз** на весь жизненный цикл хука независимо от числа страниц пагинации.

### `YandexRealtyHook._make_request(self, auth: AccountAuth, page, date_from, date_to) -> dict`
Получает `auth` явно от `get_calls`. Чистая HTTP-функция: не читает Connection, не знает о кэше. Тестируется изолированно с любым `AccountAuth`.

### `CALL_FIELDS: tuple[str, ...]`
Модульная константа в `hooks/yandex_realty.py`. Канонический упорядоченный список 15 полей записи звонка. Единственный источник правды:
- `YandexRealtyHook._map_record` — ключи возвращаемого dict следуют этому порядку
- `YandexRealtyCallsOperator._CSV_FIELDS = list(CALL_FIELDS)` — порядок колонок CSV

Поле `account_id` стоит сразу после `date` (позиция 3). Значение — `client_id` резолвленного аккаунта (`AccountAuth.client_id`): в multi-режиме — выбранного `_AccountEntry`, в single-режиме — верхнеуровневого `extra.client_id`. Попадает и в JSON, и в CSV (в отличие от JSON-only `snapshot_ts`).

## Id sanitisation rule
`re.sub(r"[^\w-]", "_", raw_id)` — любой символ вне `[A-Za-z0-9_-]` заменяется на `_`.
Применяется в `Account.__post_init__`. `_AccountEntry` хранит raw `client_id`.
Матчинг в `resolve_account` (multi-mode): по **нормализованной** форме — `sanitize(entry.client_id) == account_id` (та же `re.sub`, что в `Account.id`). Так seam устойчив к не-числовым `client_id` (на случай правки API), а не полагается на «client_id всегда числовой».

## Token policy
OAuth-токен хранится в `conn.password` **без префикса** `OAuth `.
Код добавляет префикс при запросе: `Authorization: OAuth {token}`.
Хранить `"OAuth y0__xxx"` нельзя — получится `Authorization: OAuth OAuth y0__xxx` → 401.

## Error policies
| Call-site | Policy |
|---|---|
| `list_accounts` | catch-all → return `[]` (вызывающие должны допускать пустой список) |
| `resolve_account` | raise `AirflowException` при отсутствии аккаунта или обязательных полей |
| `parse_connection` | никогда не бросает; логирует WARNING на битые/пропущенные записи |
| `_make_request` | raise `AirflowException` на все не-2xx и сетевые ошибки |
| `_map_record` | никогда не бросает на битых полях записи: не-str `timestamp` → `date` None, не-число `revenue` → `is_targeted` False, отсутствующий/не-dict `complaint` → обе complaint-колонки None |
| `YandexRealtyCallsOperator` (`dag_id` как сегмент пути) | raise `ValueError` для `.`, `..` и `dag_id` с переводом строки; проверка в начале `execute`, до создания хука, и в `_build_path` |
