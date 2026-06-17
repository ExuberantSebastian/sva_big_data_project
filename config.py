"""
Единая конфигурация пайплайна (Kafka, Postgres, окно).
Все значения можно переопределить через переменные окружения.
"""

import os

# --- Kafka ---
KAFKA_BROKER = os.environ.get("KAFKA_BROKER", "localhost:9092")
TOPIC_EVENTS = os.environ.get("TOPIC_EVENTS", "iot_events")      # входной поток событий IoT
TOPIC_RESULT = os.environ.get("TOPIC_RESULT", "iot_result")      # выходной поток с агрегатами

# --- PostgreSQL (справочник типов устройств) ---
PG_HOST = os.environ.get("PG_HOST", "localhost")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "iot")
PG_USER = os.environ.get("PG_USER", "postgres")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "postgres")
PG_TABLE = os.environ.get("PG_TABLE", "iot_device_types")

# JDBC URL для Flink jdbc-коннектора
PG_JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# --- Параметры обработки ---
# Сколько типов устройств в справочнике (генератор шлёт type_id из [1..N])
DEVICE_TYPE_COUNT = int(os.environ.get("DEVICE_TYPE_COUNT", "5"))
# Размер окна агрегации
WINDOW_MINUTES = int(os.environ.get("WINDOW_MINUTES", "1"))
# Допустимое опоздание событий для watermark, секунды
MAX_OUT_OF_ORDERNESS_SEC = int(os.environ.get("MAX_OUT_OF_ORDERNESS_SEC", "5"))
# Интервал чекпойнтов, миллисекунды (отказоустойчивость состояния окна)
CHECKPOINT_INTERVAL_MS = int(os.environ.get("CHECKPOINT_INTERVAL_MS", "30000"))
