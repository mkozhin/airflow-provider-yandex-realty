# airflow-provider-yandex-realty

Apache Airflow провайдер для [Yandex Realty Partner API](https://yandex.ru/support/realty-partner/ru/api-calls) —
сбор статистики звонков из Яндекс Недвижимости.

---

*Powered by [Claude Code](https://claude.ai/code)*

---

## Установка

```bash
pip install airflow-provider-yandex-realty
```

Требуется Python 3.10+ и `apache-airflow>=2.9.1`.

## Настройка подключения

Создайте Airflow connection типа **HTTP** (по умолчанию `conn_id = yandex_realty_default`).

- **Password** — OAuth-токен, сохранённый **без** префикса `OAuth ` (код добавляет его сам при
  сборке заголовка `Authorization: OAuth {token}`).
- **Extra** — партнёрский ключ, идентификатор агентства и кабинет(ы).

### Несколько кабинетов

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

### Один кабинет

```json
{
  "x_authorization": "Vertis public-partner-...",
  "agency_id": "417938",
  "client_id": "103575674"
}
```

Какой кабинет обрабатывает таск, определяет параметр оператора `account_id` — это
**селектор внутрь коннекшена**, а не учётные данные:

- **один кабинет** — не задавайте `account_id` (оставьте `None`); `client_id` читается
  из поля `client_id` верхнего уровня коннекшена.
- **несколько кабинетов** — задавать вручную **не нужно**. DAG перечисляет кабинеты
  из коннекшена через `list_accounts()` и передаёт каждый `account_id` автоматически
  (он равен нормализованному `client_id`).

## Использование

`YandexRealtyCallsOperator` собирает звонки за диапазон дат, группирует их по дням
и пишет один файл на день. **Один таск обрабатывает один кабинет.**

### Один кабинет

Укажите оператору коннекшен — больше ничего не нужно; кабинет читается из поля
`client_id` верхнего уровня коннекшена.

```python
from airflow_provider_yandex_realty.operators.calls import YandexRealtyCallsOperator

collect = YandexRealtyCallsOperator(
    task_id="collect_calls",
    conn_id="yandex_realty_default",
    date_from="{{ ds }}",
    date_to="{{ ds }}",
    base_dir="/tmp/yandex_realty",
    output_format="json",      # "json" (NDJSON) или "csv"
    add_snapshot_ts=True,      # подставить время старта DAG-рана (только для JSON)
)
```

### Несколько кабинетов

Не прописывайте `account_id` руками. Прочитайте кабинеты из коннекшена через
`list_accounts()` и разверните по таску на кабинет — `account_id` приходит из
коннекшена, а не задаётся вручную:

```python
from airflow_provider_yandex_realty.accounts import list_accounts
from airflow_provider_yandex_realty.operators.calls import YandexRealtyCallsOperator

for account in list_accounts("yandex_realty_default"):
    YandexRealtyCallsOperator(
        task_id=f"collect_{account.id}",
        conn_id="yandex_realty_default",
        account_id=account.id,     # селектор в extra.accounts, взятый из коннекшена
        date_from="{{ ds }}",
        date_to="{{ ds }}",
    )
```

`date_from`, `date_to` и `conn_id` шаблонизируются. `execute` возвращает список
записей `{date, path, snapshot_ts}` — по одной на каждый записанный день.

Полный пример на несколько кабинетов (сбор → GCS → BigQuery + S3) смотрите в
[`examples/bq_and_s3_multi_account_dag.py`](https://github.com/mkozhin/airflow-provider-yandex-realty/blob/main/examples/bq_and_s3_multi_account_dag.py).

## Выгрузка

- **Раскладка** — `{base_dir}/{dag_id}/[{account_id}/]{safe_run_id}/{date}.{ext}`.
  Сегмент `account_id` опускается, когда `account_id` равен `None`
  (один кабинет). `ext` — это `json` или `csv`.
- **Сегменты пути** — `account_id`, `run_id` и `date` нормализуются
  (`[^\w-]` → `_`), поэтому недоверенные значения не могут выйти за пределы
  `base_dir`. `dag_id` сохраняет точки, а остальные небезопасные символы
  (`[^\w.-]`) заменяются на `_`, поэтому `a.b` и `a_b` получают разные папки.
  `.`, `..` и `dag_id` с переводом строки вызывают `ValueError` (проверка в
  начале `execute`, до обращения к API). Оператор вне DAG использует сегмент
  `adhoc_{owner}`.
- **Очистка** — оператор свои файлы не удаляет. Пути берите из возвращаемого
  `path`, а не собирайте заново.
- **Известные ограничения** — две `collect`-таски одного DAG с одним
  `account_id` делят папку; `run_id`, различающиеся только спецсимволами
  (`manual.day` / `manual_day`), тоже.
- **JSON** — построчный JSON (NDJSON): один JSON-объект на строку.
- **CSV** — строка заголовка плюс по строке на звонок, все поля в кавычках.
- **Колонки** — 15 канонических `CALL_FIELDS`: `call_datetime`, `date`,
  `account_id`, `object_name`, `incoming_phone`, `internal_phone`,
  `wait_duration`, `call_duration`, `revenue`, `object_type`,
  `campaign_tariff`, `client_tariff`, `complaint_status`,
  `complaint_refund_amount`, `is_targeted`.
- **Колонки жалобы** — `complaint_status` (`accepted` / `rejected` /
  `in_review`) и `complaint_refund_amount` (сумма возврата в рублях; API
  передаёт её для жалоб в статусе `accepted`) берутся из необязательного
  объекта `complaint` в ответе API и передаются как есть. Когда `complaint` нет
  или это не объект, обе колонки — `null` в JSON и пустые в CSV.
- **`snapshot_ts`** — добавляется в каждую запись только при `add_snapshot_ts=True`
  и **только в JSON-выгрузку**; в схеме CSV колонка `snapshot_ts` не появляется.

## Лицензия

MIT
