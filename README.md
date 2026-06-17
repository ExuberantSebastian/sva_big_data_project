# IoT-пайплайн на PyFlink

Ниже описана моя реализация потоковой обработки данных от IoT-устройств на Apache Flink. Для удобства, исходный пайплайн проекта описан в схеме `docs/final_project_schema.jpg`, коротко его реализацию можно описать так: события приходят раз в секунду в Kafka, Flink в **event time** соединяет их со статичным справочником типов устройств из PostgreSQL, поминутно считает **среднюю температуру** и **медиану влажности** по типу устройства и пишет результат обратно в Kafka.


## Схема пайплайна

![Схема пайплайна](docs/pipeline.png)

## Этапы обработки данных

Данные последовательно проходят следующие этапы (числа в скобках — стадии на схеме):

1. **Генерация событий.** [generator/iot_generator.py](generator/iot_generator.py) раз
   в секунду формирует JSON `{type_id, event_time, temperature, humidity}` и публикует
   его в топик Kafka `iot_events`. `event_time` пишется в формате `yyyy-MM-dd HH:mm:ss.SSS`.

2. **Источник Kafka (Table/SQL).** Flink-таблица `kafka_events` на kafka-коннекторе с
   `format=json` читает топик, разбирает JSON по колонкам, объявляет `WATERMARK FOR
   event_time` (это и есть переход в **event time**) и виртуальную колонку
   `proc_time = PROCTIME()` — она нужна для lookup-join на следующем шаге.

3. **Источник PostgreSQL (JDBC).** Таблица `pg_device_types` на jdbc-коннекторе читает
   живой справочник из PostgreSQL. Режим lookup-источника, `lookup.cache=FULL` — крошечный
   статичный справочник грузится в память один раз, без обращения к БД на каждое событие.

4. **Обогащение (lookup join).** SQL-запрос соединяет поток со справочником через
   `JOIN ... FOR SYSTEM_TIME AS OF e.proc_time` по `type_id = id` и подставляет к событию
   наименование типа устройства (`type_name`). Здесь же `event_time` проецируется в
   epoch-секунды (`BIGINT`) — тип `TIMESTAMP(3)` не поддерживается python-кодеками на
   границе с DataStream, а для минутного окна секундной точности достаточно.

5. **Переход Table → DataStream.** Обогащённая таблица переводится в `DataStream`
   (`to_data_stream`), на нём заново назначаются таймстемпы и watermark из поля
   `event_epoch`. Это первый из двух требуемых переходов между API.

6. **Оконная агрегация (event time).** Поток группируется по типу устройства
   (`key_by`), бьётся на тумблинг-окна по 1 минуте (`TumblingEventTimeWindows`), и
   кастомная `ProcessWindowFunction` по каждому окну считает **среднюю температуру** и
   **точную медиану влажности** (медиана требует доступа ко всем значениям окна) и
   форматирует начало минуты в `HH:mm`.

7. **Переход DataStream → Table.** Результат окна возвращается в Table API
   (`from_data_stream`) — второй переход между API.

8. **Приёмник Kafka (Table/SQL).** Таблица `kafka_sink` на kafka-коннекторе пишет
   агрегаты в топик `iot_result` (`format=json`, `sink.delivery-guarantee=at-least-once`).
   В связке с **checkpointing** (раз в 30 c) агрегаты не теряются при сбое.

9. **Просмотр результата.** [scripts/result_consumer.py](scripts/result_consumer.py)
   читает `iot_result` и печатает строки вида:
   ```json
   {"event_minute":"14:05","type_name":"Weather Station","avg_temperature":17.3,"median_humidity":54.5}
   ```

## Структура проекта

```
sva_big_data_project/
├── docker-compose.yml         весь стек: Kafka + Postgres + сервисы
├── Dockerfile                 тяжёлый образ Flink-джобы (Python + Java + PyFlink + jars)
├── Dockerfile.client          лёгкий образ генератора/consumer (только kafka-python)
├── requirements.txt           зависимости Flink-образа
├── requirements-client.txt    зависимости лёгкого образа
├── config.py                  единая конфигурация (env-override)
├── generator/
│   └── iot_generator.py       этап 1 — генератор IoT-событий в Kafka
├── sql/
│   ├── ddl.sql                справочник типов устройств (схема)
│   └── dml.sql                наполнение справочника
├── jobs/
│   └── iot_pipeline.py        оркестратор: env, checkpointing, сборка графа
├── pipeline/
│   ├── sources.py             этапы 2–3 — источники Kafka и PostgreSQL
│   ├── transforms.py          этапы 4–7 — join, окно, медиана, переходы API
│   └── sinks.py               этап 8 — Kafka-приёмник и запись результата
├── scripts/
│   └── result_consumer.py     этап 9 — просмотр агрегатов из iot_result
├── utils/
│   └── jars.py                пути к JAR-коннекторам Flink
├── jars/                      JAR-коннекторы (в .gitignore; в образ грузятся при сборке)
└── docs/
    ├── final_project_schema.jpg задача из презентации
    └── pipeline.png             схема итогового пайплайна
```

Назначение каждого файла:

| Файл | За что отвечает |
|------|-----------------|
| [docker-compose.yml](docker-compose.yml) | Оркестрация 6 сервисов: `kafka` (KRaft), `kafka-init` (создаёт топики), `postgres` (автоприменяет SQL), `flink-job`, `generator`, `consumer`. Healthcheck'и и порядок старта. |
| [Dockerfile](Dockerfile) | Образ Flink-джобы: `python:3.11-slim` + JRE + PyFlink 1.20 + автозагрузка JAR-коннекторов. |
| [Dockerfile.client](Dockerfile.client) | Лёгкий образ (~200 МБ) для генератора и consumer'а: только `kafka-python`, без Java/PyFlink. |
| [requirements.txt](requirements.txt) | `apache-flink`, `kafka-python`, `psycopg2-binary` — для Flink-образа. |
| [requirements-client.txt](requirements-client.txt) | `kafka-python` — для лёгкого образа. |
| [config.py](config.py) | Адреса Kafka/Postgres, имена топиков и таблиц, размер окна, запас watermark, интервал checkpoint. Всё переопределяется переменными окружения. |
| [generator/iot_generator.py](generator/iot_generator.py) | Генерирует и публикует события IoT в Kafka раз в секунду. |
| [sql/ddl.sql](sql/ddl.sql) | DDL: таблица справочника `iot_device_types (id, type_name)`. |
| [sql/dml.sql](sql/dml.sql) | DML: наполнение справочника 5 типами устройств (идемпотентно). |
| [jobs/iot_pipeline.py](jobs/iot_pipeline.py) | Точка входа джобы: окружение, checkpointing, добавление jar, сборка графа из модулей `pipeline/`. |
| [pipeline/sources.py](pipeline/sources.py) | Регистрация источников: Kafka-события (с watermark) и PostgreSQL-справочник (JDBC, lookup, FULL-кеш). |
| [pipeline/transforms.py](pipeline/transforms.py) | Lookup-join, переход в DataStream, минутное окно, расчёт средней температуры и медианы влажности. |
| [pipeline/sinks.py](pipeline/sinks.py) | Регистрация Kafka-приёмника и запись результата (DataStream → Table → INSERT). |
| [scripts/result_consumer.py](scripts/result_consumer.py) | Консольный просмотр поминутных агрегатов из `iot_result`. |
| [utils/jars.py](utils/jars.py) | Пути к JAR-коннекторам (Kafka, JDBC, драйвер Postgres), переопределяемые через env. |
| [jars/README.md](jars/README.md) | Какие JAR нужны и где их взять (для локального запуска). |


## Запуск — Вариант 1: всё в Docker (рекомендуется)

Единственное требование — установленный **Docker Desktop**. Java и Python локально не
нужны: они внутри образа, JAR-коннекторы скачиваются при сборке.

```bash
docker compose up --build        # собрать образы и поднять весь стек
```

Поднимутся: `kafka` + `kafka-init` (создаёт топики `iot_events`/`iot_result`),
`postgres` (сам применяет `ddl.sql` → `dml.sql`), `flink-job` (PyFlink на MiniCluster),
`generator`, `consumer`.

Смотреть результат (поминутные агрегаты):
```bash
docker compose logs -f consumer
```

Web UI Flink — <http://localhost:8081>. Через ~1 минуту в `iot_result` пойдут записи.

Остановить:
```bash
docker compose down              # остановить (данные в томах сохранятся)
docker compose down -v           # остановить и стереть данные (чистый старт)
```

> Время `event_minute` — в таймзоне контейнеров (UTC); генератор и окно согласованы.

*Примечание* при тестировании каких-то изменений или подмене версий библиотек я использовал именно этот метод из-за банального удобства (он точно не отвалится из-за неправильного окружения)

## Запуск — Вариант 2: локально

Требует Python **3.8–3.11** (ограничение PyFlink 1.20), Java 11 и JAR-коннекторов в
каталоге `jars/` (см. [jars/README.md](jars/README.md)).

```bash
python -m venv .venv
.venv\Scripts\activate                  # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt

docker compose up -d kafka kafka-init postgres   # только инфраструктура
$env:KAFKA_BROKER = "localhost:29092"            # Linux/macOS: export KAFKA_BROKER=localhost:29092

python jobs/iot_pipeline.py             # терминал 1 (Web UI :8081)
python generator/iot_generator.py       # терминал 2
python scripts/result_consumer.py       # терминал 3
```

С хоста Kafka доступна на `localhost:29092` (внутри docker-сети — `kafka:9092`).

## Конфигурация

Все параметры переопределяются переменными окружения (см. [config.py](config.py)):
`KAFKA_BROKER`, `TOPIC_EVENTS`, `TOPIC_RESULT`, `PG_HOST`, `PG_PORT`, `PG_DB`,
`PG_USER`, `PG_PASSWORD`, `PG_TABLE`, `DEVICE_TYPE_COUNT`, `WINDOW_MINUTES`,
`MAX_OUT_OF_ORDERNESS_SEC`, `CHECKPOINT_INTERVAL_MS`.


