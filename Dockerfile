# Единый образ для всех Python-частей проекта (Вариант 2 — всё в Docker).
# Flink-джоба запускается локальным MiniCluster внутри контейнера
# (как учебные скрипты `python stream_*.py`), поэтому отдельный
# jobmanager/taskmanager не нужен — нужна только JVM + PyFlink.
FROM python:3.11-slim

# JVM нужна PyFlink: pip-пакет apache-flink несёт собственный дистрибутив Flink,
# который исполняется на Java. curl — для загрузки JAR-коннекторов.
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless curl \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/project

# Не буферизовать stdout/stderr — чтобы `docker compose logs` показывал вывод сразу
ENV PYTHONUNBUFFERED=1

# Сначала зависимости — чтобы слой кэшировался отдельно от кода
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# JAR-коннекторы Flink (Kafka source/sink, JDBC source, драйвер PostgreSQL).
# Кладём в каталог, на который смотрит utils/jars.py через FLINK_JARS_DIR.
ENV FLINK_JARS_DIR=/opt/project/jars
RUN mkdir -p "$FLINK_JARS_DIR" \
 && BASE=https://repo1.maven.org/maven2 \
 && curl -fsSL -o "$FLINK_JARS_DIR/flink-sql-connector-kafka-3.3.0-1.20.jar" \
      "$BASE/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar" \
 && curl -fsSL -o "$FLINK_JARS_DIR/flink-connector-jdbc-3.3.0-1.20.jar" \
      "$BASE/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar" \
 && curl -fsSL -o "$FLINK_JARS_DIR/postgresql-42.7.4.jar" \
      "$BASE/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"

# Код проекта
COPY . .

# По умолчанию запускаем пайплайн; в compose команда переопределяется per-service
CMD ["python", "jobs/iot_pipeline.py"]
