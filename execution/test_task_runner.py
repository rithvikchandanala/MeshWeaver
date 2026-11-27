"""
MeshWeaver - Task Runner Unit Tests
------------------------------------
Tests task execution, multiple task processing,
and result validation.

Uses Python standard-library unittest.
"""

import asyncio
import unittest

from execution.task_runner import TaskRunner


class TaskRunnerTests(unittest.IsolatedAsyncioTestCase):
    """Test cases for MeshWeaver TaskRunner."""

    async def asyncSetUp(self):
        """Create and start the task runner before each test."""

        self.runner = TaskRunner(
            worker_id="test-runner",
            max_concurrent_tasks=2,
            task_timeout=5.0
        )

        await self.runner.start()

    async def asyncTearDown(self):
        """Stop the task runner after each test."""

        await self.runner.stop()

    async def test_run_task_success(self):
        """Test successful addition task execution."""

        result = await self.runner.run_task(
            task_type="addition",
            payload={
                "a": 2,
                "b": 3
            },
            sender_id="unit-test",
            priority=1,
            timeout=5
        )

        self.assertEqual(result["status"], "completed")
        self.assertEqual(result["result"], 5)

    async def test_run_tasks_multiple(self):
        """Test execution of multiple tasks concurrently."""

        results = await asyncio.gather(
            self.runner.run_task(
                task_type="uppercase",
                payload={
                    "text": "mesh"
                },
                timeout=5
            ),

            self.runner.run_task(
                task_type="multiplication",
                payload={
                    "a": 4,
                    "b": 3
                },
                timeout=5
            )
        )

        self.assertEqual(len(results), 2)

        # Check uppercase result
        self.assertEqual(
            results[0]["status"],
            "completed"
        )

        self.assertEqual(
            results[0]["result"],
            "MESH"
        )

        # Check multiplication result
        self.assertEqual(
            results[1]["status"],
            "completed"
        )

        self.assertEqual(
            results[1]["result"],
            12
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
