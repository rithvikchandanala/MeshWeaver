
"""
MeshWeaver - Async Task Worker
------------------------------
Receives tasks, validates them, executes supported operations,
tracks task status, and stores results.

Uses only Python standard-library modules.
"""

import asyncio
import logging
import time
from collections import deque

try:
    from .serializer import (
        TaskSerializer,
        TaskValidationError,
        SerializationError
    )
except ImportError:
    from serializer import (
        TaskSerializer,
        TaskValidationError,
        SerializationError
    )


class TaskWorker:
    """Asynchronous worker for executing MeshWeaver tasks."""

    def __init__(
        self,
        worker_id="worker-001",
        max_concurrent_tasks=3,
        task_timeout=30
    ):
        self.worker_id = worker_id
        self.max_concurrent_tasks = max(
            1, int(max_concurrent_tasks)
        )
        self.task_timeout = float(task_timeout)

        self.serializer = TaskSerializer()

        self.task_queue = asyncio.PriorityQueue()
        self.results = {}
        self.task_status = {}

        self.workers = []
        self.running = False

        self.total_received = 0
        self.total_completed = 0
        self.total_failed = 0

        self._sequence = 0
        self._lock = asyncio.Lock()
        self._counted_terminal = set()

        self.logger = logging.getLogger(
            f"MeshWeaver.{self.worker_id}"
        )

        if not self.logger.handlers:
            handler = logging.StreamHandler()
            handler.setFormatter(
                logging.Formatter(
                    "%(asctime)s - %(levelname)s - %(message)s"
                )
            )
            self.logger.addHandler(handler)

        self.logger.setLevel(logging.INFO)

        # Supported operations only.
        self.operations = {
            "addition": self.addition,
            "subtraction": self.subtraction,
            "multiplication": self.multiplication,
            "division": self.division,
            "uppercase": self.uppercase,
            "lowercase": self.lowercase,
            "reverse": self.reverse,
            "length": self.length
        }

    # -------------------------------------------------
    # Worker lifecycle
    # -------------------------------------------------

    async def start(self):
        """Start worker processes."""

        if self.running:
            self.logger.warning("Worker is already running.")
            return

        self.running = True

        self.workers = [
            asyncio.create_task(
                self.worker_loop(index),
                name=f"{self.worker_id}-{index}"
            )
            for index in range(self.max_concurrent_tasks)
        ]

        self.logger.info(
            "%s started with %s worker tasks.",
            self.worker_id,
            self.max_concurrent_tasks
        )

    async def stop(self, wait=True):
        """Stop workers gracefully."""

        if not self.running:
            return

        self.logger.info("Stopping worker...")

        if wait:
            await self.task_queue.join()

        self.running = False

        for worker in self.workers:
            worker.cancel()

        await asyncio.gather(
            *self.workers,
            return_exceptions=True
        )

        self.workers.clear()

        self.logger.info("Worker stopped.")

    # -------------------------------------------------
    # Task submission
    # -------------------------------------------------

    async def submit_task(self, task):
        """Validate and add a task to the priority queue."""

        if not self.running:
            raise RuntimeError(
                "Worker is not running. Call start() first."
            )

        try:
            self.serializer.validate_task(task)
        except TaskValidationError:
            raise

        task_id = task["task_id"]

        async with self._lock:
            if (
                task_id in self.task_status
                or task_id in self.results
            ):
                raise ValueError(
                    f"Duplicate task ID: {task_id}"
                )

            priority = task["priority"]

            # Lower priority number means higher execution priority.
            self._sequence += 1

            await self.task_queue.put(
                (priority, self._sequence, task)
            )

            self.task_status[task_id] = "queued"
            self.total_received += 1

        self.logger.info(
            "Task %s queued (priority=%s).",
            task_id,
            priority
        )

        return task_id

    # -------------------------------------------------
    # Worker loop
    # -------------------------------------------------

    async def worker_loop(self, worker_number):
        """Continuously retrieve and execute queued tasks."""

        self.logger.info(
            "Worker process %s is ready.",
            worker_number
        )

        while True:
            item = await self.task_queue.get()

            try:
                _, _, task = item
                await self.execute_task(task)

            except asyncio.CancelledError:
                raise

            except Exception:
                self.logger.exception(
                    "Unexpected worker loop error."
                )

            finally:
                self.task_queue.task_done()

    # -------------------------------------------------
    # Task execution
    # -------------------------------------------------

    async def execute_task(self, task):
        """Execute a single task."""

        task_id = task["task_id"]

        self.task_status[task_id] = "running"

        self.logger.info(
            "Executing task %s (%s).",
            task_id,
            task["task_type"]
        )

        started_at = time.time()

        try:
            # Validate again before execution.
            self.serializer.validate_task(task)

            task_type = task["task_type"]

            if task_type not in self.operations:
                raise ValueError(
                    f"Unsupported task type: {task_type}"
                )

            operation = self.operations[task_type]

            timeout = min(
                float(task["timeout"]),
                self.task_timeout
            )

            result = await asyncio.wait_for(
                operation(task["payload"]),
                timeout=timeout
            )

            duration = time.time() - started_at

            response = self.serializer.create_result(
                task_id=task_id,
                status="completed",
                result=result
            )

            response["worker_id"] = self.worker_id
            response["duration"] = duration

            self.results[task_id] = response
            self.task_status[task_id] = "completed"

            self._record_terminal(task_id, "completed")

            self.logger.info(
                "Task %s completed in %.3f seconds.",
                task_id,
                duration
            )

            return response

        except asyncio.CancelledError:
            self.task_status[task_id] = "cancelled"

            response = self.serializer.create_result(
                task_id=task_id,
                status="cancelled",
                error="Task execution was cancelled."
            )

            response["worker_id"] = self.worker_id
            self.results[task_id] = response

            raise

        except Exception as error:
            duration = time.time() - started_at

            response = self.serializer.create_result(
                task_id=task_id,
                status="failed",
                error=str(error)
            )

            response["worker_id"] = self.worker_id
            response["duration"] = duration

            self.results[task_id] = response
            self.task_status[task_id] = "failed"

            self._record_terminal(task_id, "failed")

            self.logger.error(
                "Task %s failed: %s",
                task_id,
                error
            )

            return response

    def _record_terminal(self, task_id, status):
        """Count a terminal task only once."""

        if task_id in self._counted_terminal:
            return

        self._counted_terminal.add(task_id)

        if status == "completed":
            self.total_completed += 1
        elif status == "failed":
            self.total_failed += 1

    # -------------------------------------------------
    # Supported task operations
    # -------------------------------------------------

    async def addition(self, payload):
        """Add two numbers."""

        a = payload.get("a")
        b = payload.get("b")

        self._validate_numbers(a, b)

        return a + b

    async def subtraction(self, payload):
        """Subtract two numbers."""

        a = payload.get("a")
        b = payload.get("b")

        self._validate_numbers(a, b)

        return a - b

    async def multiplication(self, payload):
        """Multiply two numbers."""

        a = payload.get("a")
        b = payload.get("b")

        self._validate_numbers(a, b)

        return a * b

    async def division(self, payload):
        """Divide two numbers."""

        a = payload.get("a")
        b = payload.get("b")

        self._validate_numbers(a, b)

        if b == 0:
            raise ZeroDivisionError(
                "Division by zero is not allowed."
            )

        return a / b

    async def uppercase(self, payload):
        """Convert text to uppercase."""

        text = payload.get("text")

        if not isinstance(text, str):
            raise ValueError("text must be a string.")

        return text.upper()

    async def lowercase(self, payload):
        """Convert text to lowercase."""

        text = payload.get("text")

        if not isinstance(text, str):
            raise ValueError("text must be a string.")

        return text.lower()

    async def reverse(self, payload):
        """Reverse a string."""

        text = payload.get("text")

        if not isinstance(text, str):
            raise ValueError("text must be a string.")

        return text[::-1]

    async def length(self, payload):
        """Calculate the length of a string."""

        text = payload.get("text")

        if not isinstance(text, str):
            raise ValueError("text must be a string.")

        return len(text)

    @staticmethod
    def _validate_numbers(a, b):
        """Validate numeric operation inputs."""

        valid_a = (
            isinstance(a, (int, float))
            and not isinstance(a, bool)
        )

        valid_b = (
            isinstance(b, (int, float))
            and not isinstance(b, bool)
        )

        if not valid_a or not valid_b:
            raise ValueError(
                "Both a and b must be numbers."
            )

    # -------------------------------------------------
    # Task information
    # -------------------------------------------------

    def get_task_status(self, task_id):
        """Get the current status of a task."""

        return self.task_status.get(task_id, "not_found")

    def get_task_result(self, task_id):
        """Get the result of a completed task."""

        return self.results.get(task_id)

    def get_all_results(self):
        """Return all stored task results."""

        return dict(self.results)

    def get_statistics(self):
        """Return worker statistics."""

        return {
            "worker_id": self.worker_id,
            "running": self.running,
            "active_workers": len(self.workers),
            "queue_size": self.task_queue.qsize(),
            "total_received": self.total_received,
            "total_completed": self.total_completed,
            "total_failed": self.total_failed,
            "total_results": len(self.results)
        }


# -------------------------------------------------
# Standalone testing
# -------------------------------------------------

async def main():
    worker = TaskWorker(
        worker_id="mesh-worker-001",
        max_concurrent_tasks=3
    )

    await worker.start()

    serializer = TaskSerializer()

    test_tasks = [
        serializer.create_task(
            "addition",
            {"a": 10, "b": 20}
        ),
        serializer.create_task(
            "multiplication",
            {"a": 5, "b": 6}
        ),
        serializer.create_task(
            "uppercase",
            {"text": "meshweaver"}
        ),
        serializer.create_task(
            "reverse",
            {"text": "distributed"}
        ),
        serializer.create_task(
            "division",
            {"a": 100, "b": 5}
        )
    ]

    try:
        task_ids = []

        for task in test_tasks:
            task_id = await worker.submit_task(task)
            task_ids.append(task_id)

        # Wait until every submitted task has been processed.
        await worker.task_queue.join()

        print("\n===== MeshWeaver Worker Results =====")

        for task_id in task_ids:
            print(
                "\nTask ID:",
                task_id
            )

            print(
                "Status:",
                worker.get_task_status(task_id)
            )

            print(
                "Result:",
                worker.get_task_result(task_id)
            )

        print("\n===== Worker Statistics =====")
        print(worker.get_statistics())

    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(main())
