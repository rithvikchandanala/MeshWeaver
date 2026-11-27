
"""
MeshWeaver - Task Recovery Module

Features:
1. Detect tasks assigned to failed peers.
2. Move interrupted tasks into a recovery queue.
3. Track task recovery attempts.
4. Reassign tasks through a callback.
5. Maintain recovery history.
6. Display recovery statistics.

Uses Python standard-library modules only.
"""

import asyncio
import logging
import time
import uuid
from dataclasses import dataclass, field


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaverRecovery")


# --------------------------------------------------
# RECOVERY RECORD
# --------------------------------------------------

@dataclass
class RecoveryRecord:
    """Stores information about a recovered task."""

    task_id: str
    failed_node_id: str

    task_type: str = "general"
    status: str = "pending"

    recovery_attempts: int = 0
    recovered_at: float = field(default_factory=time.time)

    new_node_id: str = None
    error: str = None

    def to_dict(self):
        return {
            "task_id": self.task_id,
            "failed_node_id": self.failed_node_id,
            "task_type": self.task_type,
            "status": self.status,
            "recovery_attempts": self.recovery_attempts,
            "recovered_at": self.recovered_at,
            "new_node_id": self.new_node_id,
            "error": self.error
        }


# --------------------------------------------------
# TASK RECOVERY MANAGER
# --------------------------------------------------

class RecoveryManager:
    """
    Manages task recovery when a peer fails.

    This module maintains its own task registry.
    An external scheduler or task router can be connected
    using the reassignment callback.
    """

    def __init__(
        self,
        max_retries=3,
        on_reassign=None
    ):

        self.max_retries = max_retries
        self.on_reassign = on_reassign

        self.tasks = {}
        self.recovery_queue = []

        self.recovery_history = []
        self.failed_nodes = set()

        self.running = False

        self.total_recoveries = 0
        self.total_failed_recoveries = 0

        self.lock = asyncio.Lock()

    # --------------------------------------------------
    # REGISTER TASK
    # --------------------------------------------------

    async def register_task(
        self,
        task_id=None,
        task_type="general",
        payload=None,
        node_id=None
    ):
        """Register a task in the recovery manager."""

        if task_id is None:
            task_id = str(uuid.uuid4())

        async with self.lock:

            if task_id in self.tasks:
                raise ValueError(
                    f"Task already exists: {task_id}"
                )

            self.tasks[task_id] = {
                "task_id": task_id,
                "task_type": task_type,
                "payload": payload or {},
                "assigned_node": node_id,
                "status": "assigned" if node_id else "pending",
                "created_at": time.time(),
                "updated_at": time.time(),
                "recovery_attempts": 0
            }

        logger.info("Task registered: %s", task_id)

        return task_id

    # --------------------------------------------------
    # ASSIGN TASK
    # --------------------------------------------------

    async def assign_task(self, task_id, node_id):
        """Assign a pending task to a node."""

        async with self.lock:

            task = self.tasks.get(task_id)

            if not task:
                raise ValueError("Task not found")

            if task["status"] not in ("pending", "recovering"):
                raise ValueError(
                    "Task cannot be assigned in its current state"
                )

            if node_id in self.failed_nodes:
                raise ValueError("Cannot assign task to failed node")

            task["assigned_node"] = node_id
            task["status"] = "assigned"
            task["updated_at"] = time.time()

        logger.info(
            "Task %s assigned to node %s",
            task_id,
            node_id
        )

        return True

    # --------------------------------------------------
    # MARK TASK RUNNING
    # --------------------------------------------------

    async def mark_task_running(self, task_id):
        """Mark an assigned task as running."""

        async with self.lock:

            task = self.tasks.get(task_id)

            if not task:
                return False

            if task["status"] != "assigned":
                return False

            task["status"] = "running"
            task["updated_at"] = time.time()

        return True

    # --------------------------------------------------
    # MARK TASK COMPLETED
    # --------------------------------------------------

    async def mark_task_completed(self, task_id):
        """Mark a task as completed."""

        async with self.lock:

            task = self.tasks.get(task_id)

            if not task:
                return False

            task["status"] = "completed"
            task["updated_at"] = time.time()

        logger.info("Task completed: %s", task_id)

        return True

    # --------------------------------------------------
    # MARK TASK FAILED
    # --------------------------------------------------

    async def mark_task_failed(self, task_id, reason=None):
        """Mark a task as permanently failed."""

        async with self.lock:

            task = self.tasks.get(task_id)

            if not task:
                return False

            task["status"] = "failed"
            task["error"] = reason
            task["updated_at"] = time.time()

        logger.error("Task failed: %s", task_id)

        return True

    # --------------------------------------------------
    # HANDLE NODE FAILURE
    # --------------------------------------------------

    async def handle_node_failure(self, failure_info):
        """
        Handle failure notification from FailureDetector.

        Expected input:
        {
            "node_id": "meshweaver-node-2",
            "host": "127.0.0.1",
            "port": 8765
        }
        """

        if isinstance(failure_info, dict):
            node_id = failure_info.get("node_id")
        else:
            node_id = getattr(failure_info, "node_id", None)

        if not node_id:
            logger.error("Failure notification has no node_id")
            return []

        recovered_tasks = []

        async with self.lock:

            self.failed_nodes.add(node_id)

            logger.warning(
                "Node failure received: %s",
                node_id
            )

            for task_id, task in self.tasks.items():

                if task["assigned_node"] != node_id:
                    continue

                if task["status"] not in ("assigned", "running"):
                    continue

                # Return interrupted task to pending state.
                task["status"] = "pending"
                task["assigned_node"] = None
                task["updated_at"] = time.time()

                task["recovery_attempts"] += 1

                record = RecoveryRecord(
                    task_id=task_id,
                    failed_node_id=node_id,
                    task_type=task["task_type"],
                    recovery_attempts=task["recovery_attempts"]
                )

                self.recovery_history.append(record)

                self.recovery_queue.append(task_id)

                recovered_tasks.append(task_id)

                logger.warning(
                    "Task %s added to recovery queue",
                    task_id
                )

        logger.info(
            "Node %s failure processing completed. Tasks queued: %s",
            node_id,
            len(recovered_tasks)
        )

        return recovered_tasks

    # --------------------------------------------------
    # HANDLE NODE RECOVERY
    # --------------------------------------------------

    async def handle_node_recovery(self, recovery_info):
        """Mark a previously failed node as available."""

        if isinstance(recovery_info, dict):
            node_id = recovery_info.get("node_id")
        else:
            node_id = getattr(recovery_info, "node_id", None)

        if not node_id:
            return False

        async with self.lock:

            self.failed_nodes.discard(node_id)

        logger.info("Node is available again: %s", node_id)

        return True

    # --------------------------------------------------
    # PROCESS RECOVERY QUEUE
    # --------------------------------------------------

    async def process_recovery_queue(self):
        """
        Process tasks waiting for reassignment.

        The callback should select an available node and
        return its node_id.
        """

        if self.on_reassign is None:

            logger.warning(
                "No reassignment callback configured. "
                "Tasks remain in recovery queue."
            )

            return

        while self.recovery_queue:

            async with self.lock:

                task_id = self.recovery_queue.pop(0)

                task = self.tasks.get(task_id)

                if not task or task["status"] != "pending":
                    continue

                if task["recovery_attempts"] > self.max_retries:

                    task["status"] = "failed"

                    self.total_failed_recoveries += 1

                    logger.error(
                        "Maximum recovery attempts reached: %s",
                        task_id
                    )

                    continue

                task["status"] = "recovering"

            try:

                result = self.on_reassign(
                    dict(task)
                )

                if asyncio.iscoroutine(result):
                    result = await result

                if not result:

                    raise RuntimeError(
                        "No available node returned by reassignment callback"
                    )

                # Callback can return a node ID or assignment dictionary.
                if isinstance(result, dict):
                    new_node_id = result.get("node_id")
                else:
                    new_node_id = result

                if not new_node_id:
                    raise RuntimeError(
                        "Reassignment callback returned no node_id"
                    )

                async with self.lock:

                    if new_node_id in self.failed_nodes:
                        raise RuntimeError(
                            "Selected node is marked as failed"
                        )

                    task["assigned_node"] = new_node_id
                    task["status"] = "assigned"
                    task["updated_at"] = time.time()

                    self.total_recoveries += 1

                    self._update_history(
                        task_id,
                        new_node_id,
                        "reassigned",
                        None
                    )

                logger.info(
                    "Task %s reassigned to node %s",
                    task_id,
                    new_node_id
                )

            except Exception as error:

                async with self.lock:

                    task = self.tasks.get(task_id)

                    if task:

                        task["status"] = "pending"
                        task["assigned_node"] = None
                        task["updated_at"] = time.time()

                        self._update_history(
                            task_id,
                            None,
                            "retry_pending",
                            str(error)
                        )

                        if task_id not in self.recovery_queue:
                            self.recovery_queue.append(task_id)

                logger.error(
                    "Recovery failed for task %s: %s",
                    task_id,
                    error
                )

                # Avoid an infinite retry loop in one call.
                break

    # --------------------------------------------------
    # UPDATE HISTORY
    # --------------------------------------------------

    def _update_history(
        self,
        task_id,
        new_node_id,
        status,
        error
    ):
        """Update the latest recovery record."""

        for record in reversed(self.recovery_history):

            if record.task_id == task_id:

                record.new_node_id = new_node_id
                record.status = status
                record.error = error

                return

    # --------------------------------------------------
    # GET TASK
    # --------------------------------------------------

    def get_task(self, task_id):
        """Get information about a task."""

        task = self.tasks.get(task_id)

        return dict(task) if task else None

    # --------------------------------------------------
    # GET ALL TASKS
    # --------------------------------------------------

    def get_all_tasks(self):
        """Return all registered tasks."""

        return [
            dict(task)
            for task in self.tasks.values()
        ]

    # --------------------------------------------------
    # GET RECOVERY QUEUE
    # --------------------------------------------------

    def get_recovery_queue(self):
        """Return tasks waiting for recovery."""

        return list(self.recovery_queue)

    # --------------------------------------------------
    # GET RECOVERY HISTORY
    # --------------------------------------------------

    def get_recovery_history(self):
        """Return recovery history."""

        return [
            record.to_dict()
            for record in self.recovery_history
        ]

    # --------------------------------------------------
    # GET STATISTICS
    # --------------------------------------------------

    def get_statistics(self):
        """Return recovery statistics."""

        return {
            "total_tasks": len(self.tasks),
            "pending_tasks": sum(
                task["status"] == "pending"
                for task in self.tasks.values()
            ),
            "running_tasks": sum(
                task["status"] == "running"
                for task in self.tasks.values()
            ),
            "completed_tasks": sum(
                task["status"] == "completed"
                for task in self.tasks.values()
            ),
            "failed_tasks": sum(
                task["status"] == "failed"
                for task in self.tasks.values()
            ),
            "recovery_queue_size": len(self.recovery_queue),
            "total_recoveries": self.total_recoveries,
            "failed_recoveries": self.total_failed_recoveries,
            "failed_nodes": len(self.failed_nodes)
        }


# --------------------------------------------------
# DEMO REASSIGNMENT CALLBACK
# --------------------------------------------------

async def demo_reassign(task):
    """
    Educational demo callback.

    In a full MeshWeaver integration, replace this with
    your TaskRouter or LoadBalancer to select a real node.
    """

    available_node = "meshweaver-node-3"

    logger.info(
        "Selecting replacement node for task %s",
        task["task_id"]
    )

    await asyncio.sleep(0.5)

    return available_node


# --------------------------------------------------
# MAIN DEMO
# --------------------------------------------------

async def main():

    print("\n===== MeshWeaver Recovery Demo =====\n")

    manager = RecoveryManager(
        max_retries=3,
        on_reassign=demo_reassign
    )

    # Register sample tasks.
    task1 = await manager.register_task(
        task_id="task-001",
        task_type="addition",
        payload={"a": 10, "b": 20},
        node_id="meshweaver-node-2"
    )

    task2 = await manager.register_task(
        task_id="task-002",
        task_type="multiplication",
        payload={"a": 5, "b": 4},
        node_id="meshweaver-node-2"
    )

    task3 = await manager.register_task(
        task_id="task-003",
        task_type="uppercase",
        payload={"text": "meshweaver"},
        node_id="meshweaver-node-3"
    )

    await manager.mark_task_running(task1)

    await manager.mark_task_running(task2)

    print("Registered tasks:")
    print(manager.get_all_tasks())

    # Simulate a peer failure.
    print("\nSimulating node failure...\n")

    await manager.handle_node_failure({
        "node_id": "meshweaver-node-2",
        "host": "127.0.0.1",
        "port": 8765
    })

    print("\nRecovery queue:")
    print(manager.get_recovery_queue())

    # Process recovery queue.
    print("\nProcessing recovery queue...\n")

    await manager.process_recovery_queue()

    print("\nRecovered tasks:")
    print(manager.get_all_tasks())

    # Show history.
    print("\nRecovery history:")
    print(manager.get_recovery_history())

    # Show statistics.
    print("\nRecovery statistics:")
    print(manager.get_statistics())

    print("\nRecovery demo completed.")


# --------------------------------------------------
# PROGRAM ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nRecovery demo stopped.")
