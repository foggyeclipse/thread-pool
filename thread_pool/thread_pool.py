import threading
import time
from concurrent.futures import Future

from .statistics import PoolStatistics
from .task import Priority, Task
from .task_queue import TaskQueue


class ThreadPool:
    def __init__(self, num_threads, max_queue_size=None, *, aging_interval=1.0):
        if num_threads <= 0:
            raise ValueError("Количество потоков должно быть больше нуля")

        self._lock = threading.Lock()
        self._tasks_available = threading.Condition(self._lock)
        self._queue_space = threading.Condition(self._lock)
        self._tasks_done = threading.Condition(self._lock)
        self._worker_local = threading.local()
        self._tasks = TaskQueue(max_queue_size, aging_interval)
        self._unfinished_tasks = 0
        self._shutdown = False
        self._active_workers = 0
        self._worker_count = num_threads
        self._submitted = 0
        self._succeeded = 0
        self._failed = 0
        self._cancelled = 0
        self._workers = []

        for index in range(num_threads):
            worker = threading.Thread(target=self._worker, name=f"Worker-{index + 1}")
            self._workers.append(worker)
            worker.start()

    def submit(self, function, *args, timeout=None, priority=Priority.NORMAL, **kwargs):
        if not callable(function):
            raise TypeError("Задача должна быть вызываемым объектом")
        if timeout is not None and timeout < 0:
            raise ValueError("Таймаут не может быть отрицательным")
        try:
            priority = Priority(priority)
        except (TypeError, ValueError):
            raise ValueError("Приоритет должен быть HIGH, NORMAL или LOW") from None

        future = Future()
        deadline = None if timeout is None else time.monotonic() + timeout

        with self._queue_space:
            if self._shutdown:
                raise RuntimeError("Нельзя добавить задачу после остановки пула")

            while self._tasks.full():
                # Рабочий поток не должен блокироваться на свободном месте в своей же очереди
                if getattr(self._worker_local, "active", False):
                    raise RuntimeError("Рабочий поток не может ждать свободного места в собственной очереди")
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    raise TimeoutError("Очередь задач заполнена")
                self._queue_space.wait(remaining)
                if self._shutdown:
                    raise RuntimeError("Пул остановлен во время ожидания очереди")

            self._tasks.put(Task(function, args, kwargs, future, priority))
            self._unfinished_tasks += 1
            self._submitted += 1
            self._tasks_available.notify()

        return future

    def _worker(self):
        self._worker_local.active = True
        registered = True
        try:
            while True:
                with self._tasks_available:
                    while self._tasks.empty() and not self._shutdown:
                        self._tasks_available.wait()

                    if self._tasks.empty() and self._shutdown:
                        self._worker_count -= 1
                        registered = False
                        return

                    task = self._tasks.get()
                    self._queue_space.notify()
                    self._active_workers += 1

                cancelled = False
                failed = False
                try:
                    # Отмена Future выполняется до запуска пользовательской функции
                    if not task.future.set_running_or_notify_cancel():
                        cancelled = True
                    else:
                        try:
                            result = task.function(*task.args, **task.kwargs)
                        except Exception as error:
                            failed = True
                            task.future.set_exception(error)
                        else:
                            task.future.set_result(result)
                finally:
                    with self._tasks_done:
                        self._active_workers -= 1
                        if cancelled:
                            self._cancelled += 1
                        elif failed:
                            self._failed += 1
                        else:
                            self._succeeded += 1
                        self._unfinished_tasks -= 1
                        # Уведомление выполняется только после полной обработки очереди
                        if self._unfinished_tasks == 0:
                            self._tasks_done.notify_all()
        finally:
            self._worker_local.active = False
            if registered:
                with self._tasks_available:
                    self._worker_count -= 1

    def join(self):
        if getattr(self._worker_local, "active", False):
            raise RuntimeError("Рабочий поток не может ожидать завершения собственного пула")
        with self._tasks_done:
            while self._unfinished_tasks:
                self._tasks_done.wait()

    def shutdown(self, wait=True):
        if wait and getattr(self._worker_local, "active", False):
            raise RuntimeError("Рабочий поток не может ожидать остановки собственного пула")

        with self._tasks_available:
            self._shutdown = True
            self._tasks_available.notify_all()
            self._queue_space.notify_all()

        if wait:
            for worker in self._workers:
                worker.join()

    @property
    def statistics(self):
        with self._lock:
            return PoolStatistics(
                submitted=self._submitted,
                succeeded=self._succeeded,
                failed=self._failed,
                cancelled=self._cancelled,
                active_workers=self._active_workers,
                total_workers=self._worker_count,
                queued_tasks=self._tasks.qsize(),
                pending_tasks=self._unfinished_tasks,
            )

    @property
    def queue_size(self):
        with self._lock:
            return self._tasks.qsize()

    @property
    def active_workers(self):
        with self._lock:
            return self._active_workers

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.shutdown()
