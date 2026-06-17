"""Источники данных (Table/SQL API): поток событий из Kafka и статичный
справочник типов устройств из PostgreSQL.

По мотивам 1prepare/* и 8table/* из https://gitlab.com/hse_data/try_pyflink.
"""

from config import (
    KAFKA_BROKER, TOPIC_EVENTS,
    PG_JDBC_URL, PG_USER, PG_PASSWORD, PG_TABLE,
    MAX_OUT_OF_ORDERNESS_SEC,
)


def register_kafka_events(t_env):
    """src: kafka — поток событий IoT. event_time + watermark = работа в event time."""
    t_env.execute_sql(f"""
        CREATE TABLE kafka_events (
            type_id     INT,
            event_time  TIMESTAMP(3),
            temperature DOUBLE,
            humidity    DOUBLE,
            proc_time   AS PROCTIME(),                      -- для lookup join со справочником
            WATERMARK FOR event_time AS event_time - INTERVAL '{MAX_OUT_OF_ORDERNESS_SEC}' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = '{TOPIC_EVENTS}',
            'properties.bootstrap.servers' = '{KAFKA_BROKER}',
            'properties.group.id' = 'flink-iot-pipeline',
            'scan.startup.mode' = 'latest-offset',
            'format' = 'json',
            'json.timestamp-format.standard' = 'SQL',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true'
        )
    """)


def register_pg_device_types(t_env):
    """src: pg — статичный справочник типов устройств (JDBC lookup source).

    lookup.cache = FULL: справочник крошечный и статичный, грузим все строки в
    память один раз — без обращения к PostgreSQL на каждое событие.
    """
    t_env.execute_sql(f"""
        CREATE TABLE pg_device_types (
            id        INT,
            type_name STRING,
            PRIMARY KEY (id) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{PG_JDBC_URL}',
            'table-name' = '{PG_TABLE}',
            'username' = '{PG_USER}',
            'password' = '{PG_PASSWORD}',
            'lookup.cache' = 'FULL'
        )
    """)
