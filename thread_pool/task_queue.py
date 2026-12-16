import heapq
import time


# Очередь задач с приоритетами и повышением приоритета при ожидании
class TaskQueue:
    def __init__(self, max_size=None, aging_interval=1.0):
        if max_size is not None and max_size <= 0:
            raise ValueError("Размер очереди должен быть больше нуля")
        if aging_interval <= 0:
            raise ValueError("Интервал повышения приоритета должен быть больше нуля")

        self._max_size = max_size
        self._aging_interval = aging_interval
        self._tasks = []
        self._sequence = 0
        self._next_aging_check = None

    def put(self, task):
        now = time.monotonic()
        if not self._tasks:
            self._next_aging_check = now + self._aging_interval

        task.submitted_at = now
        task.sequence = self._sequence
        self._sequence += 1
        heapq.heappush(self._tasks, (int(task.priority), task.sequence, task))

    # Извлекает задачу с наивысшим текущим приоритетом
    def get(self):
        self._refresh_priorities()
        _, _, task = heapq.heappop(self._tasks)
        if not self._tasks:
            self._next_aging_check = None
        return task

    # Повышает приоритет задач, которые долго находятся в очереди
    def _refresh_priorities(self):
        if not self._tasks or time.monotonic() < self._next_aging_check:
            return

        now = time.monotonic()
        updated = []
        for _, sequence, task in self._tasks:
            waiting_time = now - task.submitted_at
            promotions = int(waiting_time / self._aging_interval)
            effective_priority = max(0, int(task.priority) - promotions)
            updated.append((effective_priority, sequence, task))

        self._tasks = updated
        heapq.heapify(self._tasks)
        self._next_aging_check = now + self._aging_interval

    def empty(self):
        return not self._tasks

    def full(self):
        return self._max_size is not None and len(self._tasks) >= self._max_size

    def qsize(self):
        return len(self._tasks)
