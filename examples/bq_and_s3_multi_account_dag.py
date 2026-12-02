"""
DAG: сбор звонков Яндекс Недвижимости для нескольких кабинетов → BigQuery + S3.

## Структура

```
get_dates ──┐
            ├─→ [cabinet_{id}] TaskGroup (по одному на каждый аккаунт)
ensure_gcs_bucket ─┘
```

Внутри каждого `TaskGroup` (`cabinet_{account_id}`):

```
collect ─┬→ make_gcs_params → upload_gcs ─┬→ load_bq ─┐
         ├→ make_bq_params ───────────────┘           ├→ cleanup
         └→ make_s3_params → upload_s3 ───────────────┘
                             (upload_gcs → cleanup тоже напрямую)
```

`cleanup` зависит напрямую от `upload_gcs`, `load_bq` и `upload_s3` и срабатывает
(`all_done`) только после завершения всех трёх. Иначе при падении одной mapped-загрузки
`load_bq` получил бы `upstream_failed`, и `cleanup` мог бы удалить файлы, которые ещё
читают остальные загрузки.

## Каждый кабинет

- хранит файлы в отдельной папке: `{BASE_DIR}/{dag_id}/{account_id}/{safe_run_id}/{date}.json`
  (`safe_run_id` — `run_id` с символами вне `[\w-]`, заменёнными на `_`)
- кладёт промежуточные файлы в GCS: `{GCS_PREFIX}/{account_id}/{run_id}/{date}.json`
- загружает в отдельную BQ таблицу: `{BQ_TABLE}_{account_id}` (WRITE_APPEND — звонки
  накапливаются исторически; различать снимки помогает поле `snapshot_ts`)
- кладёт в S3: `{S3_PREFIX}/{account_id}/_year=.../_month=.../_day=.../_date=.../{date}.json`
- чистит только свои папки (берёт их из `path`, который вернул `collect`) после завершения загрузок

## Формат extra в Airflow connection (мульти-аккаунт)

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

OAuth-токен хранится в `password` коннекшена (без префикса `OAuth `).

При пустом или отсутствующем коннекторе (`list_accounts` возвращает `[]`):
DAG импортируется без TaskGroup-ов и без ошибок.

## Историческое накопление

Оператор запускается с `add_snapshot_ts=True`: в каждую JSON-запись добавляется
`snapshot_ts` (время старта DAG-рана). Загрузка в BQ использует `WRITE_APPEND`,
поэтому повторные прогоны накапливают снимки, а не перетирают данные.

## Параллелизм

`max_active_tasks` ограничивает параллельность внутри одного DAG-рана.
"""

import os
import re
import shutil
from datetime import date, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.utils.task_group import TaskGroup
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator

from airflow_provider_yandex_realty.accounts import Account, list_accounts
from airflow_provider_yandex_realty.operators.calls import YandexRealtyCallsOperator

# BQ schema — 15 CALL_FIELDS fields matching YandexRealtyHook._map_record output
# + snapshot_ts (JSON-only operator extension, used for historical accumulation).
BQ_SCHEMA = [
    {"name": "call_datetime",           "type": "STRING",  "mode": "NULLABLE"},
    {"name": "date",                    "type": "DATE",    "mode": "NULLABLE"},
    {"name": "account_id",              "type": "STRING",  "mode": "NULLABLE"},
    {"name": "object_name",             "type": "STRING",  "mode": "NULLABLE"},
    {"name": "incoming_phone",          "type": "STRING",  "mode": "NULLABLE"},
    {"name": "internal_phone",          "type": "STRING",  "mode": "NULLABLE"},
    # API отдаёт длительности как строки формата HH:MM:SS ("00:00:05"),
    # поэтому в BQ это STRING, а не FLOAT.
    {"name": "wait_duration",           "type": "STRING",  "mode": "NULLABLE"},
    {"name": "call_duration",           "type": "STRING",  "mode": "NULLABLE"},
    {"name": "revenue",                 "type": "FLOAT",   "mode": "NULLABLE"},
    {"name": "object_type",             "type": "STRING",  "mode": "NULLABLE"},
    {"name": "campaign_tariff",         "type": "STRING",  "mode": "NULLABLE"},
    {"name": "client_tariff",           "type": "STRING",  "mode": "NULLABLE"},
    {"name": "complaint_status",        "type": "STRING",  "mode": "NULLABLE"},
    {"name": "complaint_refund_amount", "type": "FLOAT",   "mode": "NULLABLE"},
    {"name": "is_targeted",             "type": "BOOLEAN", "mode": "NULLABLE"},
    {"name": "snapshot_ts",             "type": "STRING",  "mode": "NULLABLE"},
]


def safe_id(run_id):
    return re.sub(r"[^\w-]", "_", run_id or "")


# ── Конфигурация ──────────────────────────────────────────────────────────────

YANDEX_REALTY_CONN_ID = "yandex_realty_default"
BASE_DIR              = "/tmp/yandex_realty"

GCP_CONN_ID           = "google_cloud_default"
GCS_BUCKET            = "my-gcs-bucket"
GCS_PREFIX            = "yandex_realty/staging"
BQ_PROJECT            = "my-gcp-project"
BQ_DATASET            = "yandex_realty"
BQ_TABLE              = "calls"

S3_CONN_ID            = "aws_default"
S3_BUCKET             = "my-s3-bucket"
S3_PREFIX             = "raw/placements/cpa/yandex_realty/calls"

MAX_ACTIVE_TASKS      = 5

# ── default_args ──────────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner":             "analytics",
    "retries":           2,
    "retry_delay":       timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


# ── DAG ───────────────────────────────────────────────────────────────────────

@dag(
    dag_id="yandex_realty_to_bq_and_s3_multi_account",
    doc_md=__doc__,
    schedule=None,
    start_date=None,
    catchup=False,
    max_active_tasks=MAX_ACTIVE_TASKS,
    default_args=DEFAULT_ARGS,
    params={
        "date_from": Param(
            (date.today() - timedelta(days=30)).isoformat(),
            type="string",
            description="Начальная дата (включительно), YYYY-MM-DD",
        ),
        "date_to": Param(
            (date.today() - timedelta(days=1)).isoformat(),
            type="string",
            description="Конечная дата (включительно), YYYY-MM-DD",
        ),
    },
    tags=["yandex_realty", "bigquery", "s3", "multi-account"],
)
def yandex_realty_to_bq_and_s3_multi_account():

    @task
    def ensure_gcs_bucket() -> None:
        client = GCSHook(gcp_conn_id=GCP_CONN_ID).get_conn()
        bucket = client.bucket(GCS_BUCKET)
        if not bucket.exists():
            bucket = client.create_bucket(GCS_BUCKET)
        bucket.lifecycle_rules = [{"action": {"type": "Delete"}, "condition": {"age": 1}}]
        bucket.patch()

    @task
    def make_gcs_params(results: list[dict], account_id: str, **context) -> list[dict]:
        sid = safe_id(context["run_id"])
        return [
            {"src": r["path"], "dst": f"{GCS_PREFIX}/{account_id}/{sid}/{r['date']}.json"}
            for r in results
        ]

    @task
    def make_bq_params(results: list[dict], account_id: str, **context) -> list[dict]:
        sid = safe_id(context["run_id"])
        return [
            {
                "source_objects": [f"{GCS_PREFIX}/{account_id}/{sid}/{r['date']}.json"],
                "destination_project_dataset_table": (
                    f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}_{account_id}"
                ),
            }
            for r in results
        ]

    @task
    def make_s3_params(results: list[dict], account_id: str) -> list[dict]:
        params = []
        for r in results:
            d = r["date"]
            year, month, day = d.split("-")
            date_compact = d.replace("-", "")
            params.append({
                "filename": r["path"],
                "dest_key": (
                    f"{S3_PREFIX}/{account_id}"
                    f"/_year={year}/_month={month}/_day={day}"
                    f"/_date={date_compact}/{d}.json"
                ),
            })
        return params

    @task(trigger_rule="all_done")
    def cleanup(results: list[dict] | None) -> None:
        for run_dir in {os.path.dirname(r["path"]) for r in results or []}:
            if os.path.isdir(run_dir):
                shutil.rmtree(run_dir)

    def make_cabinet_group(account: Account, bucket_ready) -> None:
        acc_id = account.id
        with TaskGroup(group_id=f"cabinet_{acc_id}"):
            collect = YandexRealtyCallsOperator(
                task_id="collect",
                conn_id=YANDEX_REALTY_CONN_ID,
                account_id=acc_id,
                base_dir=BASE_DIR,
                output_format="json",
                add_snapshot_ts=True,
                date_from="{{ params.date_from }}",
                date_to="{{ params.date_to }}",
            )

            upload_gcs = LocalFilesystemToGCSOperator.partial(
                task_id="upload_gcs",
                gcp_conn_id=GCP_CONN_ID,
                bucket=GCS_BUCKET,
            )

            load_bq = GCSToBigQueryOperator.partial(
                task_id="load_bq",
                gcp_conn_id=GCP_CONN_ID,
                bucket=GCS_BUCKET,
                schema_fields=BQ_SCHEMA,
                source_format="NEWLINE_DELIMITED_JSON",
                write_disposition="WRITE_APPEND",
                create_disposition="CREATE_IF_NEEDED",
                time_partitioning={"type": "DAY", "field": "date"},
            )

            upload_s3 = LocalFilesystemToS3Operator.partial(
                task_id="upload_s3",
                aws_conn_id=S3_CONN_ID,
                dest_bucket=S3_BUCKET,
                replace=True,
            )

            results      = collect.output
            gcs_params   = make_gcs_params(results, account_id=acc_id)
            bq_params    = make_bq_params(results, account_id=acc_id)
            s3_params    = make_s3_params(results, account_id=acc_id)

            gcs_done = upload_gcs.expand_kwargs(gcs_params)
            bq_done  = load_bq.expand_kwargs(bq_params)
            s3_done  = upload_s3.expand_kwargs(s3_params)

            bucket_ready >> collect >> [gcs_params, bq_params, s3_params]
            gcs_done >> bq_done
            [gcs_done, bq_done, s3_done] >> cleanup(results)

    bucket_ready = ensure_gcs_bucket()
    accounts = list_accounts(YANDEX_REALTY_CONN_ID)

    for account in accounts:
        make_cabinet_group(account, bucket_ready)


yandex_realty_to_bq_and_s3_multi_account()
