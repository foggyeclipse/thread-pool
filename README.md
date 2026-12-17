# Thread Pool на Python

Учебная реализация пула потоков с общей очередью задач

## Возможности

- Параллельное выполнение задач рабочими потоками
- Ограничение размера общей очереди задач
- Назначение приоритетов отправленным задачам
- Повышение приоритета ожидающих задач со временем
- Получение результата или исключения через `Future`

## Требования

Python 3.9 или новее. Внешние зависимости не требуются

## Запуск

```bash
python main.py
```

По умолчанию демонстрационная программа использует четыре рабочих потока для выполнения 1 000 000 задач при ограничении общей очереди в 1 000 элементов

Параметры запуска можно изменить:

```bash
python main.py --tasks 100000 --workers 2 --queue-size 500
```

- `--tasks` — количество задач
- `--workers` — количество рабочих потоков
- `--queue-size` — максимальный размер очереди

## Использование

```python
from thread_pool import Priority, ThreadPool


def calculate(first, second):
    return first + second


with ThreadPool(num_threads=2, max_queue_size=100) as pool:
    future = pool.submit(calculate, 10, 20, priority=Priority.HIGH)
    print(future.result())
    pool.join()
```

Метод `submit()` добавляет задачу в очередь и возвращает `Future`, через который можно получить результат или исключение

Доступны три уровня приоритета: `Priority.HIGH`, `Priority.NORMAL` и `Priority.LOW`. Если задача долго ожидает выполнения, её приоритет постепенно повышается

## Тестирование

Запустить тесты можно командой:

```bash
python -m unittest discover -s tests -v
```

## Структура проекта

```text
thread-pool/
├── thread_pool/
│   ├── __init__.py
│   ├── task.py
│   ├── task_queue.py
│   ├── statistics.py
│   └── thread_pool.py
├── tests/
│   ├── test_task_queue.py
│   └── test_thread_pool.py
├── main.py
├── README.md
└── .gitignore
```
