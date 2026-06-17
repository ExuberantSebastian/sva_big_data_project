"""Приёмник: запись поминутных агрегатов в выходной топик Kafka (Table/SQL API).

Окно даёт append-поток (закрытые окна не меняются задним числом), поэтому обычный
kafka-коннектор с format=json подходит; upsert не нужен.
"""

from config import KAFKA_BROKER, TOPIC_RESULT


def register_kafka_sink(t_env):
    """sink: kafka — результат в формате из ТЗ.

    sink.delivery-guarantee = at-least-once в связке с checkpointing'ом джобы
    гарантирует, что при сбое агрегаты не теряются.
    """
    t_env.execute_sql(f"""
        CREATE TABLE kafka_sink (
            event_minute     STRING,   -- Время (HH:mm)
            type_name        STRING,   -- Тип устройства (из pg)
            avg_temperature  DOUBLE,   -- Средняя температура
            median_humidity  DOUBLE    -- Медиана влажности
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{TOPIC_RESULT}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'format' = 'json',
            'sink.delivery-guarantee' = 'at-least-once'
        )
    """)


def write_result(t_env, result_ds):
    """Этап 6: DataStream -> Table и INSERT в Kafka-приёмник.

    Возвращает TableResult; вызывающий делает .wait() для запуска графа.
    """
    result_table = t_env.from_data_stream(result_ds)
    return result_table.execute_insert("kafka_sink")
