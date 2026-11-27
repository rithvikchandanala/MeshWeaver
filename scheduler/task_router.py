
"""
MeshWeaver - Task Router

Routes tasks to the best available peer using LoadBalancer.
Uses Python standard library only.
"""

import threading
import time
from typing import Optional, Dict, Any

try:
    from .load_balancer import LoadBalancer
except ImportError:
    from load_balancer import LoadBalancer


class TaskRouter:
    """Manages task-to-node assignments."""

    TERMINAL_STATUSES = {"completed", "failed", "cancelled"}

    def __init__(self, load_balancer=None):
        self.load_balancer = load_balancer or LoadBalancer()

        self.task_assignments: Dict[str, Dict[str, Any]] = {}
        self.assignment_history = []

        self.total_routed = 0
        self.total_failed = 0

        self.lock = threading.RLock()

    # --------------------------------------------------
    # NODE MANAGEMENT
    # --------------------------------------------------

    def register_node(
        self,
        node_id: str,
        host: str = "127.0.0.1",
        port: int = 8765
    ):
        """Register a node."""

        return self.load_balancer.register_node(
            node_id=node_id,
            host=host,
            port=port
        )

    def remove_node(self, node_id: str) -> bool:
        """Remove a node and mark its active assignments."""

        with self.lock:
            node = self.load_balancer.get_node(node_id)

            if node is None:
                return False

            node.is_available = False
            node.last_updated = time.time()

            for assignment in self.task_assignments.values():
                if (
                    assignment["node_id"] == node_id
                    and assignment["status"] in {"assigned", "running"}
                ):
                    assignment["status"] = "node_unavailable"
                    assignment["updated_at"] = time.time()

            return self.load_balancer.remove_node(node_id)

    def update_node_metrics(
        self,
        node_id: str,
        cpu_usage: Optional[float] = None,
        memory_usage: Optional[float] = None,
        active_tasks: Optional[int] = None,
        completed_tasks: Optional[int] = None,
        failed_tasks: Optional[int] = None,
        is_available: Optional[bool] = None
    ) -> bool:
        """Update a node's performance metrics."""

        return self.load_balancer.update_node_metrics(
            node_id=node_id,
            cpu_usage=cpu_usage,
            memory_usage=memory_usage,
            active_tasks=active_tasks,
            completed_tasks=completed_tasks,
            failed_tasks=failed_tasks,
            is_available=is_available
        )

    # --------------------------------------------------
    # TASK ROUTING
    # --------------------------------------------------

    def route_task(
        self,
        task: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        """
        Assign a task to the least-loaded available node.

        Returns assignment details or None if no node is available.
        """

        if not isinstance(task, dict):
            raise TypeError("Task must be a dictionary.")

        task_id = task.get("task_id")

        if not isinstance(task_id, str) or not task_id.strip():
            raise ValueError("Task must contain a valid task_id.")

        with self.lock:

            if task_id in self.task_assignments:
                raise ValueError(
                    f"Task '{task_id}' is already registered."
                )

            node = self.load_balancer.select_node()

            if node is None:
                self.total_failed += 1
                return None

            assignment = self._create_assignment(task, node)

            self.task_assignments[task_id] = assignment

            # Reserve capacity on the selected node.
            node.update(active_tasks=node.active_tasks + 1)

            self.total_routed += 1

            return assignment.copy()

    def _create_assignment(self, task, node):
        """Create an assignment record."""

        now = time.time()

        return {
            "task_id": task["task_id"],
            "node_id": node.node_id,
            "host": node.host,
            "port": node.port,
            "status": "assigned",
            "assigned_at": now,
            "updated_at": now,
            "load_score": self.load_balancer.calculate_load(node),
            "task": task.copy()
        }

    # --------------------------------------------------
    # TASK STATUS
    # --------------------------------------------------

    def update_task_status(
        self,
        task_id: str,
        status: str
    ) -> bool:
        """Update task status and release node capacity when finished."""

        allowed_statuses = {
            "assigned",
            "running",
            "completed",
            "failed",
            "cancelled",
            "node_unavailable"
        }

        if status not in allowed_statuses:
            raise ValueError(f"Invalid task status: {status}")

        with self.lock:

            assignment = self.task_assignments.get(task_id)

            if assignment is None:
                return False

            old_status = assignment["status"]

            if old_status in self.TERMINAL_STATUSES:
                return False

            if old_status == "node_unavailable":
                return False

            assignment["status"] = status
            assignment["updated_at"] = time.time()

            # Release capacity exactly once for terminal states.
            if status in self.TERMINAL_STATUSES:

                node = self.load_balancer.get_node(
                    assignment["node_id"]
                )

                if node is not None:
                    node.update(
                        active_tasks=max(0, node.active_tasks - 1)
                    )

                    if status == "completed":
                        node.update(
                            completed_tasks=node.completed_tasks + 1
                        )

                    elif status == "failed":
                        node.update(
                            failed_tasks=node.failed_tasks + 1
                        )

            return True

    # --------------------------------------------------
    # TASK LOOKUP
    # --------------------------------------------------

    def get_assignment(self, task_id: str):
        """Get assignment details."""

        with self.lock:
            assignment = self.task_assignments.get(task_id)

            return assignment.copy() if assignment else None

    def get_task_node(self, task_id: str):
        """Get the node assigned to a task."""

        assignment = self.get_assignment(task_id)

        if assignment is None:
            return None

        return {
            "node_id": assignment["node_id"],
            "host": assignment["host"],
            "port": assignment["port"]
        }

    def get_all_assignments(self):
        """Get all task assignments."""

        with self.lock:
            return [
                assignment.copy()
                for assignment in self.task_assignments.values()
            ]

    def get_pending_tasks(self):
        """Get assigned and running tasks."""

        with self.lock:
            return [
                assignment.copy()
                for assignment in self.task_assignments.values()
                if assignment["status"] in {"assigned", "running"}
            ]

    # --------------------------------------------------
    # TASK REROUTING
    # --------------------------------------------------

    def reroute_task(self, task_id: str):
        """
        Reassign a task after its original node becomes unavailable.

        The original node is excluded from the new assignment.
        """

        with self.lock:

            old_assignment = self.task_assignments.get(task_id)

            if old_assignment is None:
                return None

            if old_assignment["status"] not in {
                "assigned",
                "running",
                "node_unavailable"
            }:
                return None

            old_node_id = old_assignment["node_id"]

            # Release old node capacity if it is still registered
            # and the assignment was still active.
            if old_assignment["status"] in {"assigned", "running"}:
                old_node = self.load_balancer.get_node(old_node_id)

                if old_node is not None:
                    old_node.update(
                        active_tasks=max(0, old_node.active_tasks - 1)
                    )

            candidates = [
                node
                for node in self.load_balancer.get_available_nodes()
                if node.node_id != old_node_id
            ]

            if not candidates:
                old_assignment["status"] = "node_unavailable"
                old_assignment["updated_at"] = time.time()
                self.total_failed += 1
                return None

            selected_node = min(
                candidates,
                key=lambda node: (
                    self.load_balancer.calculate_load(node),
                    node.active_tasks,
                    node.node_id
                )
            )

            # Keep a copy of the old assignment in history.
            self.assignment_history.append(old_assignment.copy())

            new_assignment = self._create_assignment(
                old_assignment["task"],
                selected_node
            )

            new_assignment["retry_of"] = old_node_id

            self.task_assignments[task_id] = new_assignment

            selected_node.update(
                active_tasks=selected_node.active_tasks + 1
            )

            self.total_routed += 1

            return new_assignment.copy()

    # --------------------------------------------------
    # STATISTICS
    # --------------------------------------------------

    def get_statistics(self):
        """Return router statistics."""

        with self.lock:

            status_counts = {}

            for assignment in self.task_assignments.values():
                status = assignment["status"]

                status_counts[status] = (
                    status_counts.get(status, 0) + 1
                )

            return {
                "total_routed": self.total_routed,
                "total_failed": self.total_failed,
                "total_assignments": len(self.task_assignments),
                "assignment_history": len(self.assignment_history),
                "status_counts": status_counts,
                "load_balancer": self.load_balancer.get_statistics()
            }

    def clear_assignments(self):
        """Clear assignment records."""

        with self.lock:
            self.task_assignments.clear()
            self.assignment_history.clear()
            self.total_routed = 0
            self.total_failed = 0


# --------------------------------------------------
# TEST PROGRAM
# --------------------------------------------------

def main():

    print("\n===== MeshWeaver Task Router Test =====")

    router = TaskRouter()

    # Register three nodes.
    router.register_node("node-1", "127.0.0.1", 8765)
    router.register_node("node-2", "127.0.0.1", 8766)
    router.register_node("node-3", "127.0.0.1", 8767)

    # Update performance metrics.
    router.update_node_metrics(
        "node-1",
        cpu_usage=80,
        memory_usage=70,
        active_tasks=5
    )

    router.update_node_metrics(
        "node-2",
        cpu_usage=20,
        memory_usage=30,
        active_tasks=1
    )

    router.update_node_metrics(
        "node-3",
        cpu_usage=50,
        memory_usage=50,
        active_tasks=3
    )

    # Create a test task.
    task = {
        "task_id": "task-001",
        "task_type": "addition",
        "payload": {
            "a": 10,
            "b": 20
        }
    }

    # Route task.
    assignment = router.route_task(task)

    if assignment:
        print("\nTask assigned successfully!")
        print("Task ID:", assignment["task_id"])
        print("Selected Node:", assignment["node_id"])
        print("Host:", assignment["host"])
        print("Port:", assignment["port"])
        print("Load Score:", assignment["load_score"])
    else:
        print("\nNo available node found.")

    # Update task status.
    router.update_task_status("task-001", "running")
    router.update_task_status("task-001", "completed")

    print("\nRouter Statistics:")
    print(router.get_statistics())


if __name__ == "__main__":
    main()
