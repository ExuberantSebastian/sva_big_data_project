-- Этап 2 (DDL): создание справочника типов IoT-устройств в PostgreSQL.
-- По мотивам схемы финального проекта try_pyflink:
--   Id       - идентификатор типа
--   TypeName - наименование типа

CREATE TABLE IF NOT EXISTS iot_device_types (
    id        INTEGER     PRIMARY KEY,   -- Id, идентификатор типа
    type_name VARCHAR(100) NOT NULL      -- TypeName, наименование типа
);
