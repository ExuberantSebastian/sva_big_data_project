-- Этап 2 (DML): наполнение справочника типов IoT-устройств.
-- id здесь = type_id, который генерирует iot_generator.py (диапазон [1..5]).
-- ON CONFLICT - чтобы скрипт можно было запускать повторно (идемпотентность).

INSERT INTO iot_device_types (id, type_name) VALUES
    (1, 'Temperature Sensor'),
    (2, 'Humidity Sensor'),
    (3, 'Smart Thermostat'),
    (4, 'Weather Station'),
    (5, 'HVAC Controller')
ON CONFLICT (id) DO UPDATE SET type_name = EXCLUDED.type_name;
