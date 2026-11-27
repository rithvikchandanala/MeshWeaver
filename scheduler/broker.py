
"""
MeshWeaver - Task Broker
------------------------
Manages task submission, execution, tracking, results,
and task statistics.

Connects the scheduler with the local TaskRunner.
Uses only Python standard-library modules.
"""

import asyncio
import logging
import time

from execution.task_runner import TaskRunner


class TaskBroker:
    """Central task management component for MeshWeaver."""

    def __init__(
        self,
        broker_id="mesh-broker-001",
        worker_id="mesh-worker-001",
        max_workers=3,
        task_timeout=30,
        max_retries=2
    ):
        self.broker_id = broker_id
        self.max_retries = max(0, int(max_retries))

        self.task_runner = TaskRunner(
            worker_id=worker_id,
            max_concurrent_tasks=max_workers,
            task_timeout=task_timeout
        )

        self.tasks = {}
        self.task_results = {}
        self.task_history = {}
        self.retry_counts = {}

        self.running = False
        self._lock = asyncio.Lock()

        self.total_submitted = 0
        self.total_completed = 0
        self.total_failed = 0

        self.logger = logging.getLogger(
            "MeshWeaver.TaskBroker"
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

    # -------------------------------------------------
    # Broker lifecycle
    # -------------------------------------------------

    async def start(self):
        """Start the broker and its task runner."""

        if self.running:
            self.logger.warning("Broker is already running.")
            return

        await self.task_runner.start()

        self.running = True

        self.logger.info(
            "MeshWeaver Broker %s started.",
            self.broker_id
        )

    async def stop(self, wait=True):
        """Stop the broker and its task runner."""

        if not self.running:
            return

        await self.task_runner.stop(wait=wait)

        self.running = False

        self.logger.info(
            "MeshWeaver Broker stopped."
        )

    # -------------------------------------------------
    # Task creation
    # -------------------------------------------------

    def create_task(
        self,
        task_type,
        payload,
        sender_id="local",
        priority=5,
        timeout=30
    ):
        """Create a new task."""

        task = self.task_runner.create_task(
            task_type=task_type,
            payload=payload,
            sender_id=sender_id,
            priority=priority,
            timeout=timeout
        )

        task_id = task["task_id"]

        self.tasks[task_id] = task

        self.task_history[task_id] = {
            "task_id": task_id,
            "created_at": time.time(),
            "submitted_at": None,
            "completed_at": None,
            "status": "pending",
            "attempts": 0
        }

        self.retry_counts[task_id] = 0

        return task

    # -------------------------------------------------
    # Submit task
    # -------------------------------------------------

    async def submit_task(
        self,
        task_type,
        payload,
        sender_id="local",
        priority=5,
        timeout=30
    ):
        """Create and submit a task to the worker."""

        if not self.running:
            raise RuntimeError(
                "Broker is not running. Call start() first."
            )

        async with self._lock:

            task = self.create_task(
                task_type=task_type,
                payload=payload,
                sender_id=sender_id,
                priority=priority,
                timeout=timeout
            )

            task_id = task["task_id"]

            try:
                await self.task_runner.submit_task(task)

                self.task_history[task_id]["status"] = "queued"
                self.task_history[task_id]["submitted_at"] = time.time()
                self.task_history[task_id]["attempts"] = 1

                self.total_submitted += 1

                self.logger.info(
                    "Task %s submitted successfully.",
                    task_id
                )

                return task_id

            except Exception:
                self.tasks.pop(task_id, None)
                self.task_history[task_id]["status"] = "failed"
                self.task_history[task_id]["completed_at"] = time.time()
                self.task_results[task_id] = {
                    "task_id": task_id,
                    "status": "failed",
                    "result": None,
                    "error": "Task submission failed."
                }
                self.total_failed += 1
                raise

    # -------------------------------------------------
    # Execute task and get result
    # -------------------------------------------------

    async def execute_task(
        self,
        task_type,
        payload,
        sender_id="local",
        priority=5,
        timeout=30
    ):
        """Submit a task and wait for its result."""

        task_id = await self.submit_task(
            task_type=task_type,
            payload=payload,
            sender_id=sender_id,
            priority=priority,
            timeout=timeout
        )

        try:
            result = await self.task_runner.wait_for_task(
                task_id,
                timeout=timeout + 5
            )

            self._update_task_result(task_id, result)

            return result

        except asyncio.TimeoutError:
            self.logger.error(
                "Timed out waiting for task %s.",
                task_id
            )

            return {
                "task_id": task_id,
                "status": "timeout",
                "result": None,
                "error": "Timed out waiting for task execution."
            }

    # -------------------------------------------------
    # Retry support
    # -------------------------------------------------

    async def retry_task(self, task_id):
        """Retry a failed task within the retry limit."""

        if not self.running:
            raise RuntimeError("Broker is not running.")

        task = self.tasks.get(task_id)

        if task is None:
            raise ValueError(
                f"Task not found: {task_id}"
            )

        current_status = self.get_task_status(task_id)

        if current_status != "failed":
            raise ValueError(
                "Only failed tasks can be retried."
            )

        if self.retry_counts.get(task_id, 0) >= self.max_retries:
            raise RuntimeError(
                "Maximum retry limit reached."
            )

        async with self._lock:

            self.retry_counts[task_id] += 1

            # Create a new task ID for each retry.
            retry_task = self.task_runner.create_task(
                task_type=task["task_type"],
                payload=task["payload"],
                sender_id=task["sender_id"],
                priority=task["priority"],
                timeout=task["timeout"]
            )

            retry_id = retry_task["task_id"]

            self.tasks[retry_id] = retry_task

            self.task_history[retry_id] = {
                "task_id": retry_id,
                "created_at": time.time(),
                "submitted_at": time.time(),
                "completed_at": None,
                "status": "queued",
                "attempts": self.retry_counts[task_id] + 1,
                "retry_of": task_id
            }

            self.retry_counts[retry_id] = 0

            await self.task_runner.submit_task(retry_task)

            self.total_submitted += 1

            self.logger.info(
                "Task %s retried as %s.",
                task_id,
                retry_id
            )

            return retry_id

    # -------------------------------------------------
    # Update task information
    # -------------------------------------------------

    def _update_task_result(self, task_id, result):
        """Update task status and result information."""

        if result is None:
            return

        self.task_results[task_id] = result

        status = result.get("status", "unknown")

        if task_id in self.task_history:
            self.task_history[task_id]["status"] = status

            if status in {"completed", "failed", "cancelled"}:
                self.task_history[task_id]["completed_at"] = time.time()

        if status == "completed":
            self.total_completed += 1

        elif status == "failed":
            self.total_failed += 1

    # -------------------------------------------------
    # Task status and results
    # -------------------------------------------------

    def get_task_status(self, task_id):
        """Get the current status of a task."""

        if task_id not in self.tasks:
            return "not_found"

        return self.task_runner.get_task_status(task_id)

    def get_task_result(self, task_id):
        """Get the result of a task."""

        result = self.task_runner.get_task_result(task_id)

        if result is not None:
            self._update_task_result(task_id, result)

        return result

    def get_task_history(self, task_id):
        """Get the history of a task."""

        return self.task_history.get(task_id)

    def get_all_tasks(self):
        """Return all broker tasks."""

        return dict(self.tasks)

    def get_all_results(self):
        """Return all available task results."""

        results = dict(self.task_results)

        results.update(
            self.task_runner.get_all_results()
        )

        return results

    # -------------------------------------------------
    # Queue management
    # -------------------------------------------------

    def get_queue_size(self):
        """Get the number of tasks waiting in the worker queue."""

        return self.task_runner.worker.task_queue.qsize()

    def get_queue_status(self):
        """Get broker queue information."""

        return {
            "broker_id": self.broker_id,
            "queue_size": self.get_queue_size(),
            "total_submitted": self.total_submitted,
            "total_completed": self.total_completed,
            "total_failed": self.total_failed
        }

    # -------------------------------------------------
    # Statistics
    # -------------------------------------------------

    def get_statistics(self):
        """Return complete broker statistics."""

        worker_stats = self.task_runner.worker.get_statistics()

        statuses = {}

        for task_id in self.tasks:
            status = self.get_task_status(task_id)
            statuses[status] = statuses.get(status, 0) + 1

        return {
            "broker_id": self.broker_id,
            "running": self.running,
            "total_tasks": len(self.tasks),
            "total_submitted": self.total_submitted,
            "total_completed": self.total_completed,
            "total_failed": self.total_failed,
            "queue_size": self.get_queue_size(),
            "task_status_counts": statuses,
            "worker_statistics": worker_stats
        }


# -------------------------------------------------
# Standalone testing
# -------------------------------------------------

async def main():

    broker = TaskBroker(
        broker_id="mesh-broker-001",
        worker_id="mesh-worker-001",
        max_workers=3,
        max_retries=2
    )

    await broker.start()

    try:
        print("\n===== MeshWeaver Task Broker =====")

        # Addition task
        result1 = await broker.execute_task(
            task_type="addition",
            payload={"a": 10, "b": 20}
        )

        print("\nAddition Result:")
        print(result1)

        # Multiplication task
        result2 = await broker.execute_task(
            task_type="multiplication",
            payload={"a": 5, "b": 6}
        )

        print("\nMultiplication Result:")
        print(result2)

        # Text operation
        result3 = await broker.execute_task(
            task_type="uppercase",
            payload={"text": "meshweaver"}
        )

        print("\nUppercase Result:")
        print(result3)

        # Queue information
        print("\nQueue Status:")
        print(broker.get_queue_status())

        # Broker statistics
        print("\nBroker Statistics:")

        for key, value in broker.get_statistics().items():
            print(f"{key}: {value}")

        print("\n===== Broker Test Completed =====")

    finally:
        await broker.stop()


if __name__ == "__main__":
    asyncio.run(main())