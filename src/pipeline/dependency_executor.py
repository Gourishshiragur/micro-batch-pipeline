"""
Minimal dependency-ordered task executor with retry + backoff.

Not a replacement for Airflow/ADF — this models the same core mechanics
(topological execution order, retry-only-what-failed, skip-if-already-
succeeded) inside the pipeline itself, so the pipeline can be re-run
after a partial failure without repeating already-successful upstream work.
"""
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Dict, List

from pipeline.config import PipelineConfig
from pipeline.logger import get_logger, timed_block

logger = get_logger(__name__)


class TaskStatus(Enum):
    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


@dataclass
class Task:
    task_id: str
    fn: Callable[[], None]
    depends_on: List[str] = field(default_factory=list)
    status: TaskStatus = TaskStatus.PENDING


class DependencyExecutor:
    def __init__(self, config: PipelineConfig, batch_id: str):
        self.config = config
        self.batch_id = batch_id
        self.tasks: Dict[str, Task] = {}

    def add_task(self, task_id: str, fn: Callable[[], None], depends_on: List[str] = None):
        self.tasks[task_id] = Task(task_id=task_id, fn=fn, depends_on=depends_on or [])

    def _ready_tasks(self) -> List[Task]:
        ready = []
        for task in self.tasks.values():
            if task.status != TaskStatus.PENDING:
                continue
            deps = [self.tasks[d].status for d in task.depends_on]
            if all(s == TaskStatus.SUCCEEDED for s in deps):
                ready.append(task)
        return ready

    def run(self):
        """
        Executes tasks in dependency order. On task failure, retries that
        task (with exponential backoff) up to config.max_task_retries
        before propagating — downstream tasks are never started until
        their upstream dependencies have SUCCEEDED, so a retry never
        re-triggers already-successful work.
        """
        remaining = len(self.tasks)
        while remaining > 0:
            ready = self._ready_tasks()
            if not ready:
                stuck = [t.task_id for t in self.tasks.values() if t.status == TaskStatus.PENDING]
                raise RuntimeError(f"DAG deadlock or unresolved failure blocking tasks: {stuck}")

            for task in ready:
                self._run_with_retry(task)
                remaining -= 1

    def _run_with_retry(self, task: Task):
        attempt = 0
        while True:
            attempt += 1
            try:
                with timed_block(logger, task.task_id, self.batch_id):
                    task.fn()
                task.status = TaskStatus.SUCCEEDED
                return
            except Exception as exc:
                if attempt > self.config.max_task_retries:
                    task.status = TaskStatus.FAILED
                    logger.error(
                        f"task {task.task_id} exhausted retries",
                        extra={"fields": {"task_id": task.task_id, "batch_id": self.batch_id, "attempts": attempt}},
                    )
                    raise
                backoff = self.config.retry_backoff_seconds ** attempt
                logger.info(
                    f"retrying task {task.task_id} after failure (attempt {attempt})",
                    extra={
                        "fields": {
                            "task_id": task.task_id,
                            "batch_id": self.batch_id,
                            "attempt": attempt,
                            "backoff_seconds": round(backoff, 2),
                            "error": str(exc),
                        }
                    },
                )
                time.sleep(backoff)
