"""
Утилита для проверки результата: читает топик iot_result и печатает
поминутные агрегаты, которые пишет Flink-джоба.

По мотивам 1prepare/kafka_consumer.py из https://gitlab.com/hse_data/try_pyflink
"""

import json
import os
import sys

from kafka import KafkaConsumer

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import KAFKA_BROKER, TOPIC_RESULT


def main():
    consumer = KafkaConsumer(
        TOPIC_RESULT,
        bootstrap_servers=[KAFKA_BROKER],
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id="result-viewer",
    )
    print(f"Listening to '{TOPIC_RESULT}' on {KAFKA_BROKER} (Ctrl+C to stop)...\n")
    print(f"{'time':>6} | {'type':<20} | {'avg_temp':>9} | {'median_hum':>10}")
    print("-" * 56)
    try:
        for msg in consumer:
            r = msg.value
            print(
                f"{r['event_minute']:>6} | {r['type_name']:<20} | "
                f"{r['avg_temperature']:>9} | {r['median_humidity']:>10}"
            )
    except KeyboardInterrupt:
        print("\nStopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
