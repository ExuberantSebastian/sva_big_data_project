# JAR-коннекторы Flink

Положите сюда три JAR (совместимые с Apache Flink 1.20):

| Файл | Назначение | Где взять (Maven Central) |
|------|------------|---------------------------|
| `flink-sql-connector-kafka-3.3.0-1.20.jar` | Kafka source/sink | `org.apache.flink:flink-sql-connector-kafka` |
| `flink-connector-jdbc-3.3.0-1.20.jar` | JDBC source (Postgres) | `org.apache.flink:flink-connector-jdbc` |
| `postgresql-42.7.4.jar` | JDBC-драйвер PostgreSQL | `org.postgresql:postgresql` |

Пути можно переопределить переменными окружения `FLINK_KAFKA_JAR`,
`FLINK_JDBC_JAR`, `FLINK_PG_DRIVER_JAR` или каталог целиком — `FLINK_JARS_DIR`
(см. [utils/jars.py](../utils/jars.py)).

Пример загрузки (PowerShell):

```powershell
$base = "https://repo1.maven.org/maven2"
Invoke-WebRequest "$base/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar" -OutFile "flink-sql-connector-kafka-3.3.0-1.20.jar"
Invoke-WebRequest "$base/org/apache/flink/flink-connector-jdbc/3.3.0-1.20/flink-connector-jdbc-3.3.0-1.20.jar" -OutFile "flink-connector-jdbc-3.3.0-1.20.jar"
Invoke-WebRequest "$base/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar" -OutFile "postgresql-42.7.4.jar"
```
