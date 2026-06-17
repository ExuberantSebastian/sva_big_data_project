"""
Пути к JAR-коннекторам Flink (Kafka, JDBC, драйвер PostgreSQL).

По мотивам utils/jars.py из https://gitlab.com/hse_data/try_pyflink,
но пути вынесены в переменные окружения с дефолтом на локальную папку ./jars,
чтобы проект запускался без правки исходников.

Важно: при работе на кластере файлы должны быть доступны по этим путям
на всех узлах. Скачать совместимые с Flink 1.20 версии:
  - flink-sql-connector-kafka-3.3.0-1.20.jar
  - flink-connector-jdbc-3.3.0-1.20.jar
  - postgresql-42.7.4.jar
и положить в каталог ./jars (см. README).
"""

import os
from pathlib import Path

# Каталог с jar-никами: по умолчанию <корень проекта>/jars
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
_JARS_DIR = Path(os.environ.get("FLINK_JARS_DIR", _PROJECT_ROOT / "jars"))


def _jar_uri(file_name: str, env_var: str) -> str:
    """Возвращает file:// URI для jar: либо явный путь из env, либо ./jars/<file>."""
    explicit = os.environ.get(env_var)
    path = Path(explicit) if explicit else _JARS_DIR / file_name
    return path.resolve().as_uri()


# Коннектор к Kafka
KAFKA_CONNECTOR = _jar_uri("flink-sql-connector-kafka-3.3.0-1.20.jar", "FLINK_KAFKA_JAR")
# JDBC коннектор
JDBC_CONNECTOR = _jar_uri("flink-connector-jdbc-3.3.0-1.20.jar", "FLINK_JDBC_JAR")
# Драйвер PostgreSQL
PG_DRIVER = _jar_uri("postgresql-42.7.4.jar", "FLINK_PG_DRIVER_JAR")

# Удобно подключать все три разом: env.add_jars(*ALL_JARS)
ALL_JARS = (KAFKA_CONNECTOR, JDBC_CONNECTOR, PG_DRIVER)
