
"""
MeshWeaver - Task Runner
------------------------
Creates, serializes, submits, executes, and tracks tasks.

Uses only Python standard-library modules.
"""

import asyncio
import logging
import time

from execution.serializer import (
    TaskSerializer,
    TaskValidationError,
    SerializationError,
    DeserializationError
)

from execution.worker import TaskWorker


class TaskRunner:
    """Main interface for managing MeshWeaver tasks."""

    def __init__(
        self,
        worker_id="mesh-worker-001",
        max_concurrent_tasks=3,
        task_timeout=30
    ):
        self.serializer = TaskSerializer()

        self.worker = TaskWorker(
            worker_id=worker_id,
            max_concurrent_tasks=max_concurrent_tasks,
            task_timeout=task_timeout
        )

        self.tasks = {}
        self.task_events = {}

        self.running = False

        self.total_submitted = 0
        self.total_completed = 0
        self.total_failed = 0

        self.logger = logging.getLogger("MeshWeaver.TaskRunner")

    # -------------------------------------------------
    # Start and stop
    # -------------------------------------------------

    async def start(self):
        """Start the task runner and worker."""

        if self.running:
            self.logger.warning("TaskRunner is already running.")
            return

        await self.worker.start()

        self.running = True

        self.logger.info("MeshWeaver TaskRunner started.")

    async def stop(self, wait=True):
        """Stop the task runner."""

        if not self.running:
            return

        await self.worker.stop(wait=wait)

        self.running = False

        self.logger.info("MeshWeaver TaskRunner stopped.")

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

        task = self.serializer.create_task(
            task_type=task_type,
            payload=payload,
            sender_id=sender_id,
            priority=priority,
            timeout=timeout
        )

        self.tasks[task["task_id"]] = task

        return task

    # -------------------------------------------------
    # Serialization
    # -------------------------------------------------

    def serialize_task(self, task):
        """Convert task into JSON."""

        return self.serializer.serialize(task)

    def deserialize_task(self, serialized_data):
        """Convert JSON back into a task."""

        return self.serializer.deserialize(serialized_data)

    # -------------------------------------------------
    # Submit task
    # -------------------------------------------------

    async def submit_task(self, task):
        """Serialize, validate, and submit a task."""

        if not self.running:
            raise RuntimeError(
                "TaskRunner is not running. Call start() first."
            )

        self.serializer.validate_task(task)

        task_id = task["task_id"]

        if task_id in self.tasks:
            existing = self.tasks[task_id]

            if existing != task:
                raise ValueError(
                    f"Task ID already exists: {task_id}"
                )

        # Simulate transport by converting task to JSON
        # and reconstructing it before worker submission.
        serialized = self.serialize_task(task)
        received_task = self.deserialize_task(serialized)

        self.tasks[task_id] = received_task

        # Create an event to track completion.
        self.task_events[task_id] = asyncio.Event()

        await self.worker.submit_task(received_task)

        self.total_submitted += 1

        self.logger.info(
            "Task %s submitted successfully.",
            task_id
        )

        return task_id

    # -------------------------------------------------
    # Run task and wait for result
    # -------------------------------------------------

    async def run_task(
        self,
        task_type,
        payload,
        sender_id="local",
        priority=5,
        timeout=30
    ):
        """Create, submit, and wait for a task."""

        task = self.create_task(
            task_type=task_type,
            payload=payload,
            sender_id=sender_id,
            priority=priority,
            timeout=timeout
        )

        task_id = await self.submit_task(task)

        result = await self.wait_for_task(
            task_id,
            timeout=timeout + 5
        )

        return result

    async def wait_for_task(
        self,
        task_id,
        timeout=35,
        poll_interval=0.05
    ):
        """Wait until a task completes or fails."""

        if task_id not in self.tasks:
            raise ValueError(
                f"Task not found: {task_id}"
            )

        start_time = time.monotonic()

        while True:
            status = self.get_task_status(task_id)

            if status in {"completed", "failed", "cancelled"}:
                return self.get_task_result(task_id)

            elapsed = time.monotonic() - start_time

            if elapsed >= timeout:
                raise asyncio.TimeoutError(
                    f"Timed out waiting for task {task_id}"
                )

            await asyncio.sleep(poll_interval)

    # -------------------------------------------------
    # Task information
    # -------------------------------------------------

    def get_task_status(self, task_id):
        """Get task status."""

        return self.worker.get_task_status(task_id)

    def get_task_result(self, task_id):
        """Get task execution result."""

        return self.worker.get_task_result(task_id)

    def get_all_tasks(self):
        """Return all submitted tasks."""

        return dict(self.tasks)

    def get_all_results(self):
        """Return all available results."""

        return self.worker.get_all_results()

    # -------------------------------------------------
    # Statistics
    # -------------------------------------------------

    def get_statistics(self):
        """Return task runner statistics."""

        worker_stats = self.worker.get_statistics()

        completed = sum(
            1 for result in self.worker.results.values()
            if result.get("status") == "completed"
        )

        failed = sum(
            1 for result in self.worker.results.values()
            if result.get("status") == "failed"
        )

        self.total_completed = completed
        self.total_failed = failed

        return {
            "runner_running": self.running,
            "total_submitted": self.total_submitted,
            "total_completed": completed,
            "total_failed": failed,
            "total_tasks": len(self.tasks),
            "worker_statistics": worker_stats
        }


# -------------------------------------------------
# Testing
# -------------------------------------------------

async def main():

    runner = TaskRunner(
        worker_id="mesh-worker-001",
        max_concurrent_tasks=3
    )

    await runner.start()

    try:
        print("\n===== MeshWeaver Task Runner =====")

        # Addition
        result1 = await runner.run_task(
            task_type="addition",
            payload={
                "a": 10,
                "b": 20
            }
        )

        print("\nAddition Result:")
        print(result1)

        # Multiplication
        result2 = await runner.run_task(
            task_type="multiplication",
            payload={
                "a": 5,
                "b": 6
            }
        )

        print("\nMultiplication Result:")
        print(result2)

        # Uppercase
        result3 = await runner.run_task(
            task_type="uppercase",
            payload={
                "text": "meshweaver"
            }
        )

        print("\nUppercase Result:")
        print(result3)

        # Division
        result4 = await runner.run_task(
            task_type="division",
            payload={
                "a": 100,
                "b": 5
            }
        )

        print("\nDivision Result:")
        print(result4)

        # Statistics
        print("\n===== Task Runner Statistics =====")

        stats = runner.get_statistics()

        for key, value in stats.items():
            print(f"{key}: {value}")

        print("\n===== All Tasks Completed =====")

    finally:
        await runner.stop()


if __name__ == "__main__":
    asyncio.run(main())
