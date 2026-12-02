# dag_id в пути временных файлов (airflow-provider-yandex-realty)

## Overview
- `YandexRealtyCallsOperator` пишет файлы в `{base_dir}/[{account_id}/]{safe_run_id}/{date}.{ext}`. Имени DAG в пути нет.
- `run_id` уникален только внутри одного DAG. Два DAG с одним расписанием, `base_dir` и кабинетом получают одну папку: файлы с одной датой перезаписываются, а удаление папки одним DAG оставляет другой без файлов.
- Такой же дефект уже сработал и исправлен в `airflow-provider-avito` (версия 0.7.0) — решения оттуда и находки его ревью перенесены сюда.
- Новый путь: `{base_dir}/{dag_id}/[{account_id}/]{safe_run_id}/{date}.{ext}`.
- Ключи в S3/GCS, таблицы BigQuery и содержимое файлов не меняются. Меняются только локальный путь и значение `path` в XCom.

## Context (from discovery)
- `airflow_provider_yandex_realty/operators/calls.py` — `_build_path`, `_safe` (заменяет и точки), docstring класса с раскладкой
- `_build_path` вызывается **после** выгрузки из API (`get_calls`) и только если есть записи
- `date` и `account_id` уже проходят через `_safe` — отдельных правок для них не нужно
- `examples/bq_and_s3_multi_account_dag.py` — `cleanup` сам собирает `BASE_DIR/account_id/safe_id(run_id)`; `upload_gcs` не является его прямым upstream; docstring (строка ~21)
- `tests/test_operator.py` (проверка `len(parts) == 2` на строках ~192–195, проверка на `..` ~232), `tests/test_example_dag_multi_account.py`
- `README.md`, `README_RU.md` (раздел Output, строка ~112), `CHANGELOG.md` (на английском), `CONTEXT.md` (таблица Error policies)
- Версия из git-тегов (setuptools-scm); последний тег `v0.3.0`
- Открытых планов нет

## Development Approach
- **testing approach**: Regular (код, затем тесты)
- каждая задача завершается тестами; следующая не начинается, пока тесты не проходят
- при изменении объёма работ обновлять этот файл
- окружение: `.venv` в репозитории нет — `python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
- команда тестов (как в CI): `.venv/bin/pytest tests/ -v`; CI гоняет Python 3.10–3.12
- репозиторий публичный: **в код, тесты, CHANGELOG, план и сообщения коммитов не писать названия клиентов, клиентских DAG, внутренних репозиториев и бакетов**; в тестах — `dag_a`, `dag_b`
- `.revmux/` (если появится) в коммиты не добавлять

## Testing Strategy
- unit-тесты обязательны в каждой задаче; e2e-тестов в проекте нет
- перед началом прогнать тесты и зафиксировать исходное состояние

## Progress Tracking
- `[x]` — сделано, ➕ — новая задача, ⚠️ — блокер

## Solution Overview
- `dag_id` берётся из `self.dag_id`. Точки **сохраняются**: `re.sub(r"[^\w.-]", "_", self.dag_id)` (константа на уровне модуля). `self._safe` здесь не годится: он заменяет точки, и `a.b` / `a_b` получили бы одну папку.
- `.`, `..` и `dag_id` с переводом строки дают `ValueError`: первые два выводят за пределы `base_dir`, а перевод строки Airflow принимает в конце имени, и замена на `_` свела бы два DAG в одну папку.
- Проверка нужна **в начале `execute`, до создания хука** (отдельный метод проверки), и в `_build_path`. Иначе неверный `dag_id` обнаружится после всей выгрузки, а за пустой период не обнаружится вовсе.
- Сегмент стоит сразу после `base_dir` в обеих ветках. Сигнатура `_build_path` не меняется.
- `cleanup` в примере берёт папки из путей, которые вернул `collect`; работает и со старой, и с новой раскладкой.
- В примере `upload_gcs` становится **прямым** upstream для `cleanup`: если одна mapped-загрузка упала, `load_bq` сразу получает `upstream_failed`, и `cleanup` может удалить файлы, пока остальные загрузки их читают. Это меняет граф только в примере репозитория.

## Technical Details
```python
@task(trigger_rule="all_done")
def cleanup(results: list[dict] | None) -> None:
    for run_dir in {os.path.dirname(r["path"]) for r in results or []}:
        if os.path.isdir(run_dir):
            shutil.rmtree(run_dir)
```
- `safe_id` и `BASE_DIR` в примере остаются, если используются в других местах файла.
- Известные ограничения (описать, не решать): две `collect`-таски одного DAG с одним `account_id` делят папку; `run_id`, различающиеся только спецсимволами (`manual.day` / `manual_day`), тоже.
- Отклонено при ревью Avito, не реализовывать: `dag_id`, различающиеся только регистром (прод на Linux); ограничение длины имени папки (такой DAG не смог бы писать и собственные логи Airflow).

## What Goes Where
- **Implementation Steps** — изменения в этом репозитории
- **Post-Completion** — действия вне репозитория

## Implementation Steps

### Task 1: dag_id в пути

**Files:**
- Modify: `airflow_provider_yandex_realty/operators/calls.py`
- Modify: `tests/test_operator.py`

- [x] добавить `dag_id` в `_build_path` сразу после `base_dir` в обеих ветках по правилам из Solution Overview
- [x] вызвать проверку `dag_id` в начале `execute`, до создания хука
- [x] обновить docstring класса с раскладкой
- [x] поправить проверку пути без `account_id`: `len(parts) == 2` станет `3`, переписать комментарии рядом
- [x] тест: сегменты пути целиком, с кабинетом и без (на `run_id` вида `manual__2026-01-01T05:40:00.123+00:00`)
- [x] тест: `a.b` и `a_b` получают разные папки
- [x] тест: `.`, `..` и перевод строки дают `ValueError`, а хук при этом не создаётся
- [x] тест: оператор без DAG с `owner="a b/c"` получает сегмент `adhoc_a_b_c`
- [x] регрессионный тест: операторы из разных DAG с одинаковыми `base_dir`, `account_id` и `run_id` получают разные папки
- [x] прогнать тесты — должны пройти до Task 2

### Task 2: `cleanup` в примере

**Files:**
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [x] заменить `cleanup` на вариант из Technical Details и вызов на `cleanup(results)`
- [x] сделать `upload_gcs` прямым upstream для `cleanup`
- [x] обновить описание раскладки и схему зависимостей в docstring (GCS-путь не меняется)
- [x] тест: удаляются все папки из `path` (две разные), соседняя чужая остаётся; DAG импортировать с непустым списком кабинетов
- [x] тест: `None` и `[]` — `rmtree` не вызывается; несуществующая папка не вызывает ошибку, соседняя цела
- [x] тест: `cleanup.trigger_rule == "all_done"` и все таски, читающие файлы, есть в `upstream_task_ids` (если трансфер-операторы подменены `MagicMock`, нужен stub на `BaseOperator` с `partial`/`expand_kwargs`)
- [x] прогнать тесты — должны пройти до Task 3

### Task 3: Документация

**Files:**
- Modify: `README.md`, `README_RU.md`, `CHANGELOG.md`, `CONTEXT.md`

- [x] README (оба): раздел Output — `{base_dir}/{dag_id}/[{account_id}/]{safe_run_id}/{date}.{ext}`, правила сегментов, ограничения из Technical Details
- [x] README (оба): одной-двумя фразами — оператор свои файлы не удаляет, пути брать из возвращаемого `path`. Разделы о том, как строить DAG, не добавлять
- [x] CONTEXT.md: строка в Error policies о `ValueError` для `dag_id`
- [x] CHANGELOG, под `## [Unreleased]`, на английском, **только о провайдере**: исправление, новая раскладка с пометкой **Breaking**, новый `ValueError`; в подразделе `### Compatibility` — одна заметка: код, который сам собирает или разбирает путь, переводится на `path` из результата. Без пошаговой инструкции миграции и без советов о `cleanup`, примерах и графе DAG
- [x] ссылки из README на файлы репозитория — полными URL (относительные не открываются на PyPI)
- [x] прогнать тесты

### Task 4: Проверка критериев приёмки (повторить после всех правок по ревью)
- [x] все пункты Overview выполнены; ключи S3/GCS в примере не изменились
- [x] `rg -n "os.path.join\(BASE_DIR" examples README*.md` не находит ручной сборки пути
- [x] полный прогон на Python 3.10, 3.11, 3.12
- [x] пробная сборка во временном клоне (`uv build`, `twine check`); в sdist (туда попадают `docs/` и `tests/`) нет названий клиентов и внутренних имён

### Task 5: Завершение
- [x] перенести этот план в `docs/plans/completed/` (перенос выполняет финальный шаг exec после ревью)

## Post-Completion
*Действия вне репозитория*

1. DAG, которые сами собирают локальный путь, перевести на `path` из результата **до** установки новой версии.
2. Релиз: в CHANGELOG переименовать `## [Unreleased]` в `## [0.4.0] - <дата релиза>`, аннотированный тег `v0.4.0` с сообщением `Release 0.4.0`, пуш — вручную, по решению владельца.
