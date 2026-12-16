from concurrent.futures import Future
from dataclasses import dataclass
from enum import IntEnum
from typing import Callable, Optional


class Priority(IntEnum):
    HIGH = 0
    NORMAL = 1
    LOW = 2


@dataclass
class Task:
    function: Callable
    args: tuple
    kwargs: dict
    future: Future
    priority: Priority = Priority.NORMAL
    submitted_at: Optional[float] = None
    sequence: int = 0
