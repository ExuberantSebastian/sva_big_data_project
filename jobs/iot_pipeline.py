"""
Финальный проект: потоковый пайплайн на PyFlink (работа в event time).

Реализует схему final_project_schema.jpg:
    src: kafka (события IoT)  ─┐
                               ├─ join ─→ window (1 мин) ─→ sink: kafka
    src: pg   (справочник)   ─┘

Оркестрация: соединяем готовые модули pipeline/{sources,transforms,sinks}.
Этапы:
  3. Источники: Kafka (события) и PostgreSQL/JDBC (справочник) — Table/SQL API.
  4. Join: обогащаем события наименованием типа устройства (lookup join).
  5. Window: Table -> DataStream, минутное окно в event time, средняя температура
     и медиана влажности кастомной process-функцией, затем DataStream -> Table.
  6. Sink: пишем результат в Kafka (Table/SQL API).

По мотивам скриптов из https://gitlab.com/hse_data/try_pyflink.
"""

import os
import sys

# Корень проекта в sys.path до импорта пакетов проекта
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyflink.common import Configuration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

from config import CHECKPOINT_INTERVAL_MS
from utils.jars import ALL_JARS
from pipeline import sources, transforms, sinks


def main():
    # Окружение DataStream + Table (как в 8table/stream_table_8.py)
    conf = Configuration()
    conf.set_integer("rest.port", 8081)
    env = StreamExecutionEnvironment.get_execution_environment(conf)

    # Один партишен Kafka + parallelism 1 -> предсказуемое продвижение watermark в демо
    env.set_parallelism(1)

    # Checkpointing: отказоустойчивость состояния окна и согласованность с sink.
    # При сбое джоба восстанавливает незакрытые окна из последнего чекпойнта.
    env.enable_checkpointing(CHECKPOINT_INTERVAL_MS)

    env.add_jars(*ALL_JARS)

    t_env = StreamTableEnvironment.create(env)

    # Этап 3: источники и приёмник (Table/SQL API)
    sources.register_kafka_events(t_env)
    sources.register_pg_device_types(t_env)
    sinks.register_kafka_sink(t_env)

    # Этап 4: обогащение событий справочником (lookup join)
    enriched = transforms.enrich(t_env)

    # Этап 5: оконная агрегация в event time (Table -> DataStream)
    result_ds = transforms.windowed_minute_stats(t_env, enriched)

    # Этап 6: запись результата в Kafka (DataStream -> Table)
    sinks.write_result(t_env, result_ds).wait()


if __name__ == "__main__":
    main()
