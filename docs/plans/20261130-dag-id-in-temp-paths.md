# dag_id в пути временных файлов (airflow-provider-cian)

## Overview
- `CianBuilderReportsOperator` пишет файлы в `{base_dir}/{cabinet_id}/{safe_run_id}/{date}.{ext}`. Имени DAG в пути нет.
- `run_id` уникален только внутри одного DAG. Два DAG с одним расписанием, `base_dir` и кабинетом получают одну папку: файлы с одной датой перезаписываются, оператор перед запросом удаляет «старый» файл по этому пути, а удаление папки одним DAG оставляет другой без файлов.
- Такой же дефект уже сработал и исправлен в `airflow-provider-avito` (версия 0.7.0) — решения оттуда и находки его ревью перенесены сюда.
- Новый путь: `{base_dir}/{dag_id}/{cabinet_id}/{safe_run_id}/{date}.{ext}`.
- Ключи в S3/GCS, таблицы BigQuery и содержимое файлов не меняются. Меняются только локальный путь и значение `path` в XCom.

## Context (from discovery)
- `airflow_provider_cian/operators/builder_reports.py` — `_build_path` (вызывается в `execute` до обращения к API, но **после** создания `CianHook`)
- `airflow_provider_cian/accounts.py` — `sanitize_id` (заменяет и точки)
- `date` уже проверяется в начале `execute` (строгий `YYYY-MM-DD`), `cabinet_id` уже очищается — отдельных правок для них не нужно
- `examples/bq_and_s3_multi_account_dag.py` — `cleanup` сам собирает `BASE_DIR/cabinet_id/sanitize_id(run_id)`; docstring (строка ~22) описывает раскладку
- `examples/bq_and_s3_dag.py`, `bq_and_s3_dag_v2.py` — оба `cleanup` берут папку из XCom, но только по первому пути
- `examples/bq_and_s3_dag.py` — `upload_gcs` не является прямым upstream для `cleanup`
- `examples/bq_and_s3_dag_v2.py` — оператор создаётся внутри `process_date` и вызывается через `.execute()`: у него нет DAG, `dag_id` равен `adhoc_airflow` (проверено на 2.11.2), `owner` из `default_args` не применяется. Таска `upload_gcs` здесь нет, `cleanup` уже прямой downstream `process_date`
- `tests/operators/test_builder_reports.py`, `tests/test_example_dag_multi_account.py` и structure-тесты примеров
- `README.md`, `README_ru.md` (таблица путей, строки ~97–104; пример XCom со старым путём — `README.md:84`, `README_ru.md:83`), `CHANGELOG.md` (на английском)
- Версия из git-тегов (setuptools-scm); последний тег `v0.5.1`
- Открытый план `20260724-datetime-normalisation-followup.md` тоже правит `examples/*.py` — не выполнять оба параллельно

## Development Approach
- **testing approach**: Regular (код, затем тесты)
- каждая задача завершается тестами; следующая не начинается, пока тесты не проходят
- при изменении объёма работ обновлять этот файл
- окружение: `.venv/bin/pip install -e ".[dev]"` (если `.venv` создан через `uv`: `uv pip install --python .venv/bin/python -e ".[dev]"`)
- команда тестов (как в CI): `.venv/bin/pytest tests/ -v`; CI гоняет Python 3.10–3.12
- в корне лежат неотслеживаемые `cian.xlsx`, `idea.md`, `latest.json` и, возможно, `.revmux/` — в коммиты не добавлять
- репозиторий публичный: **в код, тесты, CHANGELOG, план и сообщения коммитов не писать названия клиентов, клиентских DAG, внутренних репозиториев и бакетов**; в тестах — `dag_a`, `dag_b`

## Testing Strategy
- unit-тесты обязательны в каждой задаче; e2e-тестов в проекте нет
- перед началом прогнать тесты и зафиксировать исходное состояние

## Progress Tracking
- `[x]` — сделано, ➕ — новая задача, ⚠️ — блокер

## Solution Overview
- `dag_id` берётся из `self.dag_id`. Точки **сохраняются**: `re.sub(r"[^\w.-]", "_", self.dag_id)` (константа на уровне модуля). `sanitize_id` здесь не годится: он заменяет точки, и `a.b` / `a_b` получили бы одну папку.
- `.`, `..` и `dag_id` с переводом строки дают `AirflowException` (так оператор сообщает обо всех ошибках из `execute`; в Avito здесь `ValueError`): первые два выводят за пределы `base_dir`, а перевод строки Airflow принимает в конце имени, и замена на `_` свела бы два DAG в одну папку.
- Проверка вынесена в отдельный метод `_validate_dag_id` (как в Avito): он вызывается в `execute` до создания хука и из `_build_path`.
- Сегмент стоит сразу после `base_dir`. Сигнатура `_build_path(run_id, cabinet_id)` не меняется.
- `cleanup` в multi-account примере берёт папки из путей, которые вернул `collect`; работает и со старой, и с новой раскладкой. `collect` mapped по датам, поэтому после обновления посреди запуска папок может быть две — набор путей это покрывает.
- В v1 и v2 `cleanup` тоже удаляет все папки из путей, а не только папку первого.
- Оператор для случая «создан внутри таска» не меняется. В v2 `base_dir` включает имя DAG: `os.path.join(BASE_DIR, DAG_ID)`; лишний сегмент `adhoc_airflow` в пути безвреден.
- В v1 и multi-account `upload_gcs` становится **прямым** upstream для `cleanup`: если одна mapped-загрузка упала, `load_bq` сразу получает `upstream_failed`, и `cleanup` может удалить файлы, пока остальные загрузки их читают. Это меняет граф только в примерах репозитория.

## Technical Details
```python
@task(trigger_rule="all_done")
def cleanup(items: list[dict] | None) -> None:
    # items is None for a fully empty period
    for run_dir in {os.path.dirname(it["path"]) for it in items or []}:
        if os.path.isdir(run_dir):
            shutil.rmtree(run_dir)
```
- v1 — тот же код, что выше. v2 получает список строк: `{os.path.dirname(p) for p in paths or []}`.
- v2: константа `DAG_ID = "cian_to_bq_and_s3_v2"` используется и в `@dag(dag_id=...)`, и в `base_dir`.
- `BASE_DIR` остаётся (передаётся в оператор), `sanitize_id` нужен для GCS-путей.
- Известные ограничения (описать, не решать): две `collect`-таски одного DAG с одним кабинетом делят папку; `run_id`, различающиеся только спецсимволами (`manual.day` / `manual_day`), тоже; оператор, созданный внутри таска, получает `adhoc_<owner>` вместо `dag_id`, поэтому каждому такому DAG нужен свой `base_dir`.
- Отклонено при ревью Avito, не реализовывать: `dag_id`, различающиеся только регистром (прод на Linux); ограничение длины имени папки (такой DAG не смог бы писать и собственные логи Airflow).

## What Goes Where
- **Implementation Steps** — изменения в этом репозитории
- **Post-Completion** — действия вне репозитория

## Implementation Steps

### Task 1: dag_id в `_build_path`

**Files:**
- Modify: `airflow_provider_cian/operators/builder_reports.py`
- Modify: `tests/operators/test_builder_reports.py`

- [x] добавить `dag_id` в `_build_path` сразу после `base_dir` по правилам из Solution Overview
- [x] добавить `_validate_dag_id` и вызвать его в `execute` до создания `CianHook`
- [x] обновить комментарий перед проверкой `date` (`builder_reports.py`, строки ~121–128): в пути появился сегмент `dag_id`, точки в нём сохраняются, от выхода за `base_dir` защищает `_validate_dag_id`
- [x] прогнать тесты и обновить проверки, завязанные на старую раскладку (явных проверок полного пути grep не нашёл)
- [x] тест: сегменты пути целиком — `dag_id`, кабинет, очищенный `run_id` (на `run_id` вида `manual__2026-01-01T05:40:00.123+00:00`)
- [x] тест: `a.b` и `a_b` получают разные папки
- [x] тест: `.`, `..` и перевод строки дают `AirflowException`, а хук при этом не создаётся
- [x] тест: оператор без DAG с `owner="a b/c"` получает сегмент `adhoc_a_b_c`
- [x] регрессионный тест: операторы из разных DAG с одинаковыми `base_dir`, кабинетом и `run_id` получают разные папки
- [x] прогнать тесты — должны пройти до Task 2

### Task 2: примеры

**Files:**
- Modify: `examples/bq_and_s3_multi_account_dag.py`, `examples/bq_and_s3_dag.py`, `examples/bq_and_s3_dag_v2.py`
- Modify: `tests/test_example_dag_multi_account.py`, `tests/test_example_dag_v1.py`, `tests/test_example_dag_v2.py` и structure-тесты примеров

- [x] multi-account: заменить `cleanup` на вариант из Technical Details и вызов на `cleanup(collected)`
- [x] v1 и v2: `cleanup` удаляет все папки из путей
- [x] v1 и multi-account: сделать `upload_gcs` прямым upstream для `cleanup`
- [x] v2: добавить `DAG_ID`, передать в оператор `base_dir=os.path.join(BASE_DIR, DAG_ID)`, пояснить это комментарием
- [x] тест v1 и v2: удаляются все папки из путей (две разные), соседняя чужая остаётся
- [x] тест v2: оператор получает `base_dir` с `DAG_ID`
- [x] обновить описание раскладки и схему зависимостей в docstring (GCS-путь не меняется)
- [x] docstring всех трёх примеров с загрузками: в ключах GCS и S3 нет `dag_id`, поэтому каждой копии DAG нужны свои `GCS_PREFIX` и `S3_PREFIX`
- [x] переписать `TestMultiAccountCleanup`: вызовы `cleanup(items)` без `cabinet_id`/`run_id`, без патча `BASE_DIR`
- [x] заменить `test_cleanup_sanitizes_run_id` тестом: удаляются все папки из `items` (две разные), соседняя чужая остаётся
- [x] тест: `None` и `[]` — `rmtree` не вызывается; несуществующая папка не вызывает ошибку, соседняя цела
- [x] тест связи: добавить `assert "upload_gcs" in cleanup_up` в `test_cleanup_is_downstream_of_loads` (`tests/test_example_dag_v1_structure.py`) и `test_cleanup_upstreams_stay_within_own_cabinet` (`tests/test_example_dag_multi_account_structure.py`, с учётом префикса группы); `trigger_rule` и остальные связи уже проверяются там же
- [x] прогнать тесты (включая v1/v2) — должны пройти до Task 3

### Task 3: Документация

**Files:**
- Modify: `README.md`, `README_ru.md`, `CHANGELOG.md`
- Modify: `CONTEXT.md` (раскладка и новая ошибка, если там есть место для этого)

- [x] README (оба): таблица путей `{base_dir}/{dag_id}/123/{run_id}/{date}.{ext}`, правила сегментов, ограничения из Technical Details
- [x] README (оба): обновить пример XCom с путём; фраза про оператор, созданный внутри таска (нужен свой `base_dir`)
- [x] README (оба): одной-двумя фразами — оператор свои файлы не удаляет, пути брать из возвращаемого `path`; убрать или поправить фрагменты, собирающие путь вручную. Разделы о том, как строить DAG, не добавлять
- [x] CHANGELOG, `## [0.6.0] - <дата релиза>`, на английском, **только о провайдере**: исправление, новая раскладка с пометкой **BREAKING** (код, который сам собирает или разбирает путь, переводится на `path` из результата), новый случай `AirflowException`. Без раздела миграции и без советов о `cleanup`, примерах и графе DAG
- [x] ссылки из README на файлы репозитория — полными URL (относительные не открываются на PyPI)
- [x] прогнать тесты

### Task 4: Проверка критериев приёмки (повторить после всех правок по ревью)
- [x] все пункты Overview выполнены; ключи S3/GCS в примерах не изменились
- [x] `rg -n "os.path.join\(BASE_DIR" examples README*.md` не находит ручной сборки пути (единственное ожидаемое совпадение — `base_dir` в v2)
- [x] полный прогон на Python 3.10, 3.11, 3.12
- [x] пробная сборка во временном клоне (`uv build`, `twine check`); в sdist (туда попадают `docs/` и `tests/`) нет названий клиентов и внутренних имён
  - внутренние имена в 4 файлах (тесты, ADR, планы) заменены на нейтральные заглушки с согласия владельца; повторная сборка: `uv build` и `twine check` проходят, в sdist и wheel совпадений нет
  - в истории git и в теге `v0.5.1` прежние значения остаются (история не переписывалась)

### Task 5: Завершение
- [x] перенести этот план в `docs/plans/completed/` (выполняет оркестратор после ревью)

## Post-Completion
*Действия вне репозитория*

1. DAG, которые сами собирают локальный путь, перевести на `path` из результата **до** установки новой версии. В локальных копиях рабочих DAG (проверено 2026-11-30) `cleanup` уже берёт пути из результата, вызовов `.execute()` внутри таска нет; соответствие развёрнутому не проверялось.
2. Релиз: дата в CHANGELOG, аннотированный тег `v0.6.0` с сообщением `Release 0.6.0`, пуш — вручную, по решению владельца.
