import threading
import time
import unittest

from concurrent.futures import CancelledError
from unittest.mock import patch

from thread_pool import Priority, ThreadPool


class ThreadPoolTests(unittest.TestCase):
    def test_tasks_are_executed(self):
        counter = 0
        lock = threading.Lock()

        def task(value):
            nonlocal counter
            with lock:
                counter += 1
            return value * 2

        with ThreadPool(4, max_queue_size=20) as pool:
            futures = [pool.submit(task, value) for value in range(200)]
            pool.join()

        self.assertEqual(counter, 200)
        self.assertEqual([future.result() for future in futures], [value * 2 for value in range(200)])

    def test_exception_does_not_stop_worker(self):
        with ThreadPool(1) as pool:
            failed = pool.submit(lambda: 1 / 0)
            succeeded = pool.submit(lambda: 42)
            with self.assertRaises(ZeroDivisionError):
                failed.result(1)
            self.assertEqual(succeeded.result(1), 42)

    def test_cancel_before_execution(self):
        started = threading.Event()
        release = threading.Event()

        def blocking_task():
            started.set()
            release.wait()

        with ThreadPool(1) as pool:
            first = pool.submit(blocking_task)
            self.assertTrue(started.wait(1))
            cancelled = pool.submit(lambda: 10)
            self.assertTrue(cancelled.cancel())
            release.set()
            first.result(1)
            pool.join()
            with self.assertRaises(CancelledError):
                cancelled.result()

    def test_bounded_queue_timeout(self):
        started = threading.Event()
        release = threading.Event()

        def blocking_task():
            started.set()
            release.wait()

        with ThreadPool(1, max_queue_size=1) as pool:
            pool.submit(blocking_task)
            self.assertTrue(started.wait(1))
            pool.submit(lambda: None)
            with self.assertRaises(TimeoutError):
                pool.submit(lambda: None, timeout=0.02)
            release.set()
            pool.join()

    def test_producer_waits_for_space(self):
        started = threading.Event()
        release = threading.Event()
        submitted = threading.Event()

        def blocking_task():
            started.set()
            release.wait()

        with ThreadPool(1, max_queue_size=1) as pool:
            pool.submit(blocking_task)
            self.assertTrue(started.wait(1))
            pool.submit(lambda: None)

            wait_entered = threading.Event()
            original_wait = pool._queue_space.wait

            def tracked_wait(timeout=None):
                wait_entered.set()
                return original_wait(timeout)

            producer = threading.Thread(target=lambda: pool.submit(submitted.set))
            try:
                with patch.object(pool._queue_space, "wait", side_effect=tracked_wait):
                    producer.start()
                    self.assertTrue(wait_entered.wait(1))
                    self.assertFalse(submitted.is_set())
            finally:
                release.set()
                if producer.ident is not None:
                    producer.join(1)

            self.assertFalse(producer.is_alive())
            pool.join()
            self.assertTrue(submitted.is_set())

    def test_fifo_order(self):
        started = threading.Event()
        release = threading.Event()
        order = []

        def blocker():
            started.set()
            release.wait()

        with ThreadPool(1) as pool:
            pool.submit(blocker)
            self.assertTrue(started.wait(1))
            pool.submit(lambda: order.append(1))
            pool.submit(lambda: order.append(2))
            pool.submit(lambda: order.append(3))
            release.set()
            pool.join()
        self.assertEqual(order, [1, 2, 3])

    def test_statistics(self):
        with ThreadPool(2) as pool:
            pool.submit(lambda: 1)
            pool.submit(lambda: 1 / 0)
            pool.join()
            stats = pool.statistics
        self.assertEqual(stats.submitted, 2)
        self.assertEqual(stats.succeeded, 1)
        self.assertEqual(stats.failed, 1)
        self.assertEqual(stats.pending_tasks, 0)
        self.assertEqual(stats.active_workers, 0)

    def test_shutdown_rejects_new_tasks(self):
        pool = ThreadPool(1)
        pool.shutdown()
        with self.assertRaises(RuntimeError):
            pool.submit(lambda: None)

    def test_worker_does_not_deadlock_when_submitting_to_full_queue(self):
        started = threading.Event()
        release = threading.Event()

        def nested_submit():
            started.set()
            release.wait()
            try:
                pool.submit(lambda: None)
            except RuntimeError:
                return True
            return False

        with ThreadPool(1, max_queue_size=1) as pool:
            future = pool.submit(nested_submit)
            self.assertTrue(started.wait(1))
            pool.submit(lambda: None)
            release.set()
            self.assertTrue(future.result(1))
            pool.join()

    def test_aging_prevents_low_priority_starvation(self):
        started = threading.Event()
        release = threading.Event()
        order = []

        def blocker():
            started.set()
            release.wait()

        with ThreadPool(1, aging_interval=0.02) as pool:
            try:
                first = pool.submit(blocker)
                self.assertTrue(started.wait(1))
                low = pool.submit(lambda: order.append("low"), priority=Priority.LOW)
                time.sleep(0.06)
                high = pool.submit(lambda: order.append("high"), priority=Priority.HIGH)
            finally:
                release.set()

            first.result(1)
            low.result(1)
            high.result(1)
            pool.join()

        self.assertEqual(order, ["low", "high"])
