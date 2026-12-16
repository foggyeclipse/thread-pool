import unittest
from concurrent.futures import Future
from unittest.mock import patch

from thread_pool.task import Priority, Task
from thread_pool.task_queue import TaskQueue


class TaskQueueTests(unittest.TestCase):
    def make_task(self, priority=Priority.NORMAL):
        return Task(lambda: None, (), {}, Future(), priority)

    def test_fifo_order(self):
        queue = TaskQueue()
        first = self.make_task()
        second = self.make_task()
        third = self.make_task()
        queue.put(first)
        queue.put(second)
        queue.put(third)
        self.assertIs(queue.get(), first)
        self.assertIs(queue.get(), second)
        self.assertIs(queue.get(), third)

    def test_priority_order(self):
        queue = TaskQueue()
        normal = self.make_task(Priority.NORMAL)
        low = self.make_task(Priority.LOW)
        high = self.make_task(Priority.HIGH)
        queue.put(normal)
        queue.put(low)
        queue.put(high)
        self.assertIs(queue.get(), high)
        self.assertIs(queue.get(), normal)
        self.assertIs(queue.get(), low)

    def test_aging_promotes_waiting_task(self):
        queue = TaskQueue(aging_interval=0.01)
        low = self.make_task(Priority.LOW)
        high = self.make_task(Priority.HIGH)

        with patch("thread_pool.task_queue.time.monotonic", side_effect=[0.0, 0.035, 0.035, 0.035]):
            queue.put(low)
            queue.put(high)
            self.assertIs(queue.get(), low)

    def test_capacity(self):
        queue = TaskQueue(max_size=1)
        queue.put(self.make_task())
        self.assertTrue(queue.full())
        self.assertEqual(queue.qsize(), 1)

    def test_invalid_capacity_and_aging_interval(self):
        with self.assertRaises(ValueError):
            TaskQueue(0)
        with self.assertRaises(ValueError):
            TaskQueue(aging_interval=0)
