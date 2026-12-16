from dataclasses import dataclass


@dataclass(frozen=True)
class PoolStatistics:
    submitted: int
    succeeded: int
    failed: int
    cancelled: int
    active_workers: int
    total_workers: int
    queued_tasks: int
    pending_tasks: int
