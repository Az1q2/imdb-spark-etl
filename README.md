# IMDb Spark ETL

Локальный Medallion-пайплайн (`Bronze → Silver → Gold`) на **HDFS**, **Apache Spark 3.5.10** и **PostgreSQL 18** в Docker Compose.

Проект обрабатывает сырой дамп IMDb (`title.basics.tsv.gz` + `title.ratings.tsv.gz`, **12.86 млн** строк), очищает и валидирует данные в распределённом кластере, складывает партиционированный **Parquet** в HDFS и выгружает готовые аналитические витрины в PostgreSQL по **JDBC**. Дополнительно сделан честный бенчмарк **Pandas vs PySpark** на одних и тех же данных.

---

## Архитектура

```mermaid
flowchart LR
    RAW["IMDb TSV.gz (Host)"] -->|"hdfs dfs -put"| BRONZE["HDFS Bronze (/imdb/bronze, repl=2)"]
    BRONZE -->|"bronze_to_silver.py"| SILVER["HDFS Silver (Parquet by decade)"]
    SILVER -->|"silver_to_gold.py"| GOLD["PostgreSQL 18 (Gold marts via JDBC)"]
    SPARK["Spark Master + Worker + History"] -.->|"eventLog (zstd)"| EVENTS["HDFS (/spark-events)"]
```

| Слой | Где лежит | Формат и объём | Что происходит |
| :--- | :--- | :--- | :--- |
| **Bronze** | HDFS `/imdb/bronze` | `.tsv.gz` — `226.2 M` (`452.5 M` с репл. `2×`) | Сырые дампы IMDb без изменений |
| **Silver** | HDFS `/imdb/silver/movies` | Parquet, 14 партиций `decade=1890..2020` — `11.6 M` (`23.1 M` с репл. `2×`) | Очистка, приведение типов, `inner join`, 6 признаков, валидация (`313,025` строк, **~19.5× компактнее** Bronze) |
| **Gold** | PostgreSQL 18 (`imdb`) | 3 таблицы — **`216 kB`** суммарно | `mart_genre_stats` (`27` строк, `16 kB`), `mart_decade_stats` (`14` строк, `8 kB`), `mart_top_movies_by_genre_decade` (`1,252` строки, `192 kB`) |

---

## Стек

- **Хранение:** Hadoop HDFS `3.3.6` (`namenode` + `datanode1` + `datanode2`, `dfs.replication=2`)
- **Обработка:** Apache Spark `3.5.10` (`spark-master`, `spark-worker` 4 cores / 4g RAM, `spark-history`), PySpark DataFrame API + Spark SQL + AQE + Arrow
- **Витрины:** PostgreSQL `18`, JDBC-драйвер `postgresql-42.7.7.jar` (зашит в образ Spark)
- **Инфраструктура и тулинг:** Docker Compose, `Makefile`, `uv` (Python `3.10`, `pyspark`, `pandas`, `numpy`, `pyarrow`, `psutil`)

---

## Ключевые инженерные решения

- **Явные схемы и безопасный парсинг TSV.** В `bronze_to_silver.py` заданы `BASICS_SCHEMA` и `RATINGS_SCHEMA` (без дорогого `inferSchema`), `nullValue=r'\N'` и `quote='\u0000'`. В Pandas-бенчмарке — полный эквивалент (`keep_default_na=False`, `na_values=[r'\N']`, `quoting=csv.QUOTE_NONE`), чтобы незакрытые кавычки `"` не склеивали строки, а названия фильмов `"None"`/`"NA"` не превращались в `NaN`.
- **Очистка и валидация за 1 проход.** `TRY_CAST` для битых значений года/длительности, фильтрация диапазонов до `join` и `explode`, а проверки качества в `validate_silver` (пустой датасет, `NULL` в `tconst`, дубликаты, невалидные рейтинги/голоса) объединены в один `agg(...)` + `cache()`, чтобы не сканировать данные 4 раза.
- **Партиционированный Silver Parquet.** `repartition('decade')` перед `partitionBy('decade')` даёт 14 аккуратных папок вместо множества мелких файлов; `silver_to_gold.py` читает схему прямо из Parquet и использует Column Pruning.
- **DataFrame API и Spark SQL по задаче.** Разворот жанров (`F.explode` + `percentile_approx`) и топ-N по группам (`Window.partitionBy('decade', 'genre')`, `row_number()` + `dense_rank()`) написаны через DataFrame API, а динамика по десятилетиям (`CTE` + `LAG`) — на Spark SQL через временный `TempView`.
- **Broadcast Join и физический план (`.explain`).** В `mart_top_movies_by_genre_decade` крошечный `genre_stats` (`27` строк) присоединяется через `F.broadcast(...)` для расчёта `rating_vs_genre_avg`, исключая `Shuffle` большой таблицы. Вывод `explain(mode='formatted')` подтверждает `BroadcastHashJoin`, единый `Exchange` + `Sort` для обоих окон (`row_number` и `dense_rank`), `InMemoryTableScan` из `silver.cache()` и `AdaptiveSparkPlan` (`AQE`):
  ```text
  AdaptiveSparkPlan (25)
  +- Sort (24)
     +- Exchange (23) [rangepartitioning(decade, genre, rank_in_genre_decade, 200)]
        +- Project (22)
           +- BroadcastHashJoin LeftOuter BuildRight (21)
              :- Filter (11) -> Window (dense_rank) -> Window (row_number) -> Sort -> Exchange (hashpartitioning) -> ... -> InMemoryTableScan
              +- BroadcastExchange (20) -> HashAggregate -> Exchange -> HashAggregate -> ... -> InMemoryTableScan
  ```
- **JDBC без сюрпризов.** `silver.cache()` / `unpersist()` не дают перечитывать Silver 3 раза при записи 3 витрин. Запись идёт батчами (`batchsize=10000`) с `mode='overwrite'` и `truncate=true`, чтобы при перезаписи сохранялись структура таблицы, индексы и права.
- **Секреты вне кода и логов.** Креды БД лежат в `.env`, прокидываются только в `postgres`, `spark-master` и `spark-worker` (принцип минимальных привилегий), читаются через `os.environ[...]` (fail-fast). Пароль передаётся в `properties`, а не в `jdbc_url`, и в логи печатается только адрес.
- **Наблюдаемость.** `eventLog` пишется в HDFS `/spark-events` с `zstd`-сжатием и доступен в Spark History Server (`localhost:18080`) после завершения джоб.

---

## Бенчмарк: Pandas vs PySpark (`Bronze → Silver`)

Оба скрипта выполняют **идентичную логику** на `title.basics.tsv.gz` (`218M`, `12,861,340` строк) и `title.ratings.tsv.gz` (`8.3M`, `1,720,209` строк) и возвращают **ровно `313,025` строк**:

| Метрика | Pandas (`jobs/benchmark_pandas.py`) | PySpark (`make silver`) |
| :--- | :--- | :--- |
| Общее время | **`18.53 s`** *(чтение `15.84 s`, очистка+join `1.98 s`, признаки `0.33 s`, валидация `0.14 s`, Parquet `0.24 s`)* | **`~24 s`** *(включая старт JVM, 2 экзекьютора, HDFS `2×` и eventLog)* |
| Память | Пик **`4,561.2 MB` (~`4.45 GiB`)** на 1 процессе *(**×20** к `.tsv.gz`)* | 2 экзекьютора с лимитом `2 GiB` каждый *(обработка по партициям)* |
| Выход Parquet | `14 M` (`/tmp/imdb_pandas_silver`) | `11.6 M` логич. / `23.1 M` с репл. `2×` (`/imdb/silver`) |

**Вывод:** на `226 MB` сжатых файлов Pandas немного быстрее за счёт отсутствия накладных расходов JVM и сети, и для разовых файлов такого размера Spark действительно избыточен. Но коэффициент **×20 по RAM** показывает предел: уже с `title.principals.tsv.gz` (`758M`) или выгрузкой на `10+ GB` Pandas упрётся в память одной машины и упадёт с OOM, тогда как тот же PySpark-код масштабируется горизонтально без изменений.

---

## Наблюдения по данным

- У **`Game-Show`** самый высокий средний рейтинг (`7.43`), но всего **3 фильма** и **419 голосов** — без `movie_count` рейтинг вводит в заблуждение.
- **`Documentary`** — 3-й жанр по объёму (`53,956` фильмов, `avg 7.17`), но голосов всего `18.2M` (против `393.8M` у `Action` при `32,536` фильмах).
- Доля фильмов с рейтингом `>= 7.0` выросла с `12.4%` (1930-е) до **`33.7%`** (2020-е), а даже при пороге `min_votes=1000` в топ-5 драм 2010-х попадают нишевые фильмы вроде `Pathibeku.com` (`9.2`, `1,148` голосов) — поэтому на практике для рейтингов используют более высокий порог или байесовское сглаживание.

---

## Честные ограничения стенда

- **`--deploy-mode cluster` для PySpark:** в Spark Standalone он не поддерживается (работает только для Java/Scala JAR), поэтому PySpark здесь запускается в `client`-mode. Для `cluster`-mode в проде нужен YARN или Kubernetes (при этом `POSTGRES_*` и `./jobs` заранее прокинуты и в `spark-worker`).
- **`dfs.permissions.enabled=false`** в `hadoop-config/hdfs-site.xml` — упрощение только для локальной разработки; в проде права и Kerberos/Ranger включены.
- **PostgreSQL 18:** именованный том смонтирован в `/var/lib/postgresql` (в PG 18 путь `PGDATA` по умолчанию переехал в `/var/lib/postgresql/18/docker`, старый `/var/lib/postgresql/data` больше не используется).
- **`LAG()` без `PARTITION BY`** в `mart_decade_stats` вызывает `WARN WindowExec` (свод в 1 партицию) — безопасно на 14 агрегированных строках, но на сырых миллионах строк так писать нельзя.

---

## Быстрый старт

### 1. Конфигурация
```bash
cp .env.example .env
# Укажи свой IMDB_DATA_DIR (папка с title.basics.tsv.gz и title.ratings.tsv.gz) и POSTGRES_PASSWORD
```

### 2. Запуск кластера и загрузка Bronze в HDFS
```bash
make up
make ps

# Один раз создать папки в HDFS и загрузить сырые архивы:
docker compose exec namenode hdfs dfs -mkdir -p /imdb/bronze /spark-events
docker compose exec namenode hdfs dfs -put /data/imdb/title.basics.tsv.gz /imdb/bronze/
docker compose exec namenode hdfs dfs -put /data/imdb/title.ratings.tsv.gz /imdb/bronze/
```

### 3. Запуск пайплайна и проверка
```bash
make silver                             # Bronze -> Silver Parquet (HDFS)
make gold                               # Silver -> 3 Gold-витрины (PostgreSQL)
make hdfs-du                            # Размеры Bronze и Silver в HDFS
make hdfs-fsck                          # Здоровье блоков HDFS
make psql                               # Интерактивный psql в базу imdb
uv run --env-file .env python jobs/benchmark_pandas.py
```

### Веб-интерфейсы и порты

| Сервис | Адрес |
| :--- | :--- |
| HDFS NameNode UI | `http://localhost:9870` |
| HDFS DataNode 1 / 2 UI | `http://localhost:9864` / `http://localhost:9865` |
| Spark Master UI | `http://localhost:8080` |
| Spark Worker UI | `http://localhost:8081` |
| Spark History Server | `http://localhost:18080` |
| PostgreSQL 18 (с хоста) | `localhost:${POSTGRES_PORT}` *(внутри `imdb_net`: `postgres:5432`)* |

---

## Структура проекта

```text
imdb-spark-etl/
├── docker-compose.yaml          # 7 сервисов: HDFS, Spark, History Server, Postgres 18
├── Makefile                     # Короткие команды кластера, ETL, HDFS и psql
├── .env.example                 # Шаблон переменных окружения (путь к данным и креды БД)
├── pyproject.toml / uv.lock     # Локальное Python 3.10 окружение (uv)
├── hadoop/Dockerfile            # Образ Hadoop 3.3.6
├── hadoop-config/               # core-site.xml, hdfs-site.xml
├── spark/Dockerfile             # Spark 3.5.10 + postgresql-42.7.7.jar + pandas/pyarrow/psutil
├── spark-config/                # spark-defaults.conf (master, eventLog, ресурсы, AQE, Arrow)
└── jobs/
    ├── bronze_to_silver.py      # Bronze TSV.gz -> очищенный партиционированный Silver Parquet
    ├── silver_to_gold.py        # Silver Parquet -> 3 Gold-витрины в PostgreSQL (JDBC)
    └── benchmark_pandas.py      # Эквивалент Bronze -> Silver на Pandas для замера времени и RAM
```
