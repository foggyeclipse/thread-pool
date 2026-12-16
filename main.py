import argparse
import threading
import time

from thread_pool import ThreadPool


class TaskCounter:
    def __init__(self):
        self._value = 0
        self._lock = threading.Lock()

    def increment(self):
        with self._lock:
            self._value += 1

    @property
    def value(self):
        with self._lock:
            return self._value


def process_task(counter):
    counter.increment()


def main():
    parser = argparse.ArgumentParser(description="Демонстрация собственного Thread Pool")
    parser.add_argument("--tasks", type=int, default=1_000_000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--queue-size", type=int, default=1000)
    args = parser.parse_args()

    if args.tasks < 0:
        parser.error("Количество задач не может быть отрицательным")
    counter = TaskCounter()
    start = time.perf_counter()

    with ThreadPool(
        args.workers,
        max_queue_size=args.queue_size,
    ) as pool:
        for _ in range(args.tasks):
            pool.submit(process_task, counter)
        pool.join()
        stats = pool.statistics

    elapsed = time.perf_counter() - start
    print(f"Задач запланировано: {args.tasks:,}".replace(",", " "))
    print(f"Задач выполнено:     {counter.value:,}".replace(",", " "))
    print(f"Начальное число потоков: {args.workers}")
    print(f"Рабочих потоков на момент завершения задач: {stats.total_workers}")
    print(f"Максимальный размер очереди: {args.queue_size}")
    print(f"Время выполнения:    {elapsed:.3f} с")
    print(f"Успешно: {stats.succeeded}; ошибок: {stats.failed}; отменено: {stats.cancelled}")


if __name__ == "__main__":
    main()
