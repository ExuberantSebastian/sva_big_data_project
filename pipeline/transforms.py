"""Преобразования: обогащение событий справочником (lookup join) и
оконная агрегация (средняя температура + медиана влажности) в event time.

Окно считается на DataStream кастомной process-функцией (как utils/my_*_window.py
из try_pyflink) — это и есть демонстрация перехода Table -> DataStream.
"""

from datetime import datetime

from pyflink.common import Types, Duration, Row
from pyflink.common.watermark_strategy import WatermarkStrategy, TimestampAssigner
from pyflink.common.time import Time
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.functions import ProcessWindowFunction

from config import WINDOW_MINUTES, MAX_OUT_OF_ORDERNESS_SEC


# Схема результата окна (она же — колонки Kafka-приёмника)
RESULT_TYPE = Types.ROW_NAMED(
    ["event_minute", "type_name", "avg_temperature", "median_humidity"],
    [Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE()],
)


class EventTimeAssigner(TimestampAssigner):
    """Достаёт timestamp из поля event_epoch (индекс 0, epoch-секунды) -> миллисекунды."""
    def extract_timestamp(self, value, record_timestamp):
        return int(value[0]) * 1000


class MinuteStats(ProcessWindowFunction):
    """
    Process-функция окна. На каждое минутное окно по типу устройства считает:
      - среднюю температуру,
      - медиану влажности (нужен доступ ко всем значениям окна -> process-функция).
    """
    def process(self, key, context, elements):
        temps, hums = [], []
        for e in elements:
            temps.append(e[2])  # temperature
            hums.append(e[3])   # humidity

        avg_t = sum(temps) / len(temps)

        hums.sort()
        n = len(hums)
        if n % 2 == 1:
            median_h = hums[n // 2]
        else:
            median_h = (hums[n // 2 - 1] + hums[n // 2]) / 2.0

        # Начало окна -> формат HH:mm (локальное время, согласовано с генератором)
        start_ms = context.window().start
        minute = datetime.fromtimestamp(start_ms / 1000).strftime("%H:%M")

        yield Row(minute, key, round(avg_t, 2), round(median_h, 2))


def enrich(t_env):
    """Этап 4: lookup join событий со статичным справочником из Postgres.

    event_time переводим в epoch-секунды (BIGINT): тип TIMESTAMP(3) не поддерживается
    python-кодеками при переходе Table -> DataStream, а для минутного окна достаточно
    секундной точности.
    """
    return t_env.sql_query("""
        SELECT
            UNIX_TIMESTAMP(DATE_FORMAT(e.event_time, 'yyyy-MM-dd HH:mm:ss')) AS event_epoch,
            t.type_name,
            e.temperature,
            e.humidity
        FROM kafka_events AS e
        JOIN pg_device_types FOR SYSTEM_TIME AS OF e.proc_time AS t
            ON e.type_id = t.id
    """)


def windowed_minute_stats(t_env, enriched):
    """Этап 5: Table -> DataStream, минутное окно в event time, агрегаты."""
    ds = t_env.to_data_stream(enriched)

    wm = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(MAX_OUT_OF_ORDERNESS_SEC))
        .with_timestamp_assigner(EventTimeAssigner())
    )
    ds = ds.assign_timestamps_and_watermarks(wm)

    return (
        ds
        .key_by(lambda r: r[1], key_type=Types.STRING())            # по type_name
        .window(TumblingEventTimeWindows.of(Time.minutes(WINDOW_MINUTES)))
        .process(MinuteStats(), output_type=RESULT_TYPE)
    )
