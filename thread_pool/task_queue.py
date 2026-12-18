from collections import deque
import time

from .task import Priority


class TaskQueue:
    def __init__(self, max_size=None, aging_interval=1.0):
        if max_size is not None and max_size <= 0:
            raise ValueError("Размер очереди должен быть больше нуля")
        if aging_interval <= 0:
            raise ValueError(
                "Интервал повышения приоритета должен быть больше нуля"
            )

        self._max_size = max_size
        self._aging_interval = aging_interval

        # Отдельная FIFO-очередь для каждой исходной категории приоритета
        self._queues = {
            Priority.HIGH: deque(),
            Priority.NORMAL: deque(),
            Priority.LOW: deque(),
        }

        self._sequence = 0

    def put(self, task):
        task.submitted_at = time.monotonic()
        task.sequence = self._sequence
        self._sequence += 1

        self._queues[task.priority].append(task)

    def get(self):
        if self.empty():
            raise IndexError("Извлечение из пустой очереди")

        now = time.monotonic()
        best_queue = None
        best_task = None
        best_key = None

        # Достаточно проверить первые задачи трёх очередей:
        # внутри каждой очереди они расположены по времени поступления
        for priority in (Priority.HIGH, Priority.NORMAL, Priority.LOW):
            queue = self._queues[priority]
            if not queue:
                continue

            task = queue[0]
            waiting_time = max(0.0, now - task.submitted_at)
            promotions = int(waiting_time / self._aging_interval)
            effective_priority = max(
                0, int(task.priority) - promotions
            )

            # При равном эффективном приоритете сохраняем общий FIFO
            key = (effective_priority, task.sequence)
            if best_key is None or key < best_key:
                best_key = key
                best_queue = queue
                best_task = task

        best_queue.popleft()
        return best_task

    def empty(self):
        return all(not queue for queue in self._queues.values())

    def full(self):
        return (
            self._max_size is not None
            and self.qsize() >= self._max_size
        )

    def qsize(self):
        return sum(len(queue) for queue in self._queues.values())
