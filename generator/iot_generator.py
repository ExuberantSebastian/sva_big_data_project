"""
Этап 1 пайплайна: генератор сообщений от IoT-устройств.

Раз в секунду формирует событие вида:
  - type_id      - идентификатор типа устройства (ссылка на справочник в Postgres)
  - event_time   - время события (event time), формат 'yyyy-MM-dd HH:mm:ss.SSS'
  - temperature  - температура
  - humidity     - влажность
и публикует его JSON-ом в топик Kafka.

По мотивам 1prepare/kafka_producer.py и utils/generators/car_gen.py
из https://gitlab.com/hse_data/try_pyflink
"""

import json
import time
import random as rnd
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import KafkaError

import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import KAFKA_BROKER, TOPIC_EVENTS, DEVICE_TYPE_COUNT


def serializer(value):
    # Переводим dict в байты utf-8 (JSON)
    return json.dumps(value).encode("utf-8")


def make_event():
    """Собираем одно событие IoT."""
    return {
        # type_id из диапазона [1 .. DEVICE_TYPE_COUNT] - ровно те, что есть в dml.sql
        "type_id": rnd.randint(1, DEVICE_TYPE_COUNT),
        # event time в формате, который понимает JSON-формат Flink для TIMESTAMP(3)
        "event_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
        # температура и влажность с одним знаком после запятой
        "temperature": round(rnd.uniform(-10.0, 40.0), 1),
        "humidity": round(rnd.uniform(0.0, 100.0), 1),
    }


def error_callback(exc):
    # Обработчик ошибок асинхронной отправки (как в исходном kafka_producer.py)
    raise Exception(f"Error while sending data to kafka: {exc}")


def main():
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=serializer,
    )
    print(f"IoT generator started, connecting to {KAFKA_BROKER}, topic '{TOPIC_EVENTS}'")

    try:
        while True:
            event = make_event()
            future = producer.send(TOPIC_EVENTS, value=event).add_errback(error_callback)
            try:
                md = future.get(timeout=10)
                print(f"sent {event} -> {md.topic}[{md.partition}]@{md.offset}")
            except KafkaError as e:
                print(f"Error sending message: {e}")
            time.sleep(1)  # раз в секунду
    except KeyboardInterrupt:
        print("\nStopping generator...")
    finally:
        producer.flush()
        producer.close()
        print("Generator stopped.")


if __name__ == "__main__":
    main()
