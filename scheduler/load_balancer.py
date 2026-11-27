
"""
MeshWeaver - Load Balancer

Selects the most suitable peer for task execution
using CPU usage, memory usage, and active task count.

Uses Python standard library only.
"""

from dataclasses import dataclass, field
from typing import Dict, List, Optional
import time
import threading


@dataclass
class NodeMetrics:
    """Stores performance information about a peer node."""

    node_id: str
    host: str = "127.0.0.1"
    port: int = 8765

    cpu_usage: float = 0.0
    memory_usage: float = 0.0

    active_tasks: int = 0
    completed_tasks: int = 0
    failed_tasks: int = 0

    is_available: bool = True
    last_updated: float = field(default_factory=time.time)

    def update(
        self,
        cpu_usage: Optional[float] = None,
        memory_usage: Optional[float] = None,
        active_tasks: Optional[int] = None,
        completed_tasks: Optional[int] = None,
        failed_tasks: Optional[int] = None,
        is_available: Optional[bool] = None
    ) -> None:
        """Update node metrics."""

        if cpu_usage is not None:
            self.cpu_usage = self._validate_percentage(cpu_usage)

        if memory_usage is not None:
            self.memory_usage = self._validate_percentage(memory_usage)

        if active_tasks is not None:
            self.active_tasks = max(0, int(active_tasks))

        if completed_tasks is not None:
            self.completed_tasks = max(0, int(completed_tasks))

        if failed_tasks is not None:
            self.failed_tasks = max(0, int(failed_tasks))

        if is_available is not None:
            self.is_available = bool(is_available)

        self.last_updated = time.time()

    @staticmethod
    def _validate_percentage(value: float) -> float:
        """Keep percentage values between 0 and 100."""

        value = float(value)

        if not 0 <= value <= 100:
            raise ValueError("CPU and memory usage must be between 0 and 100.")

        return value

    def to_dict(self) -> dict:
        """Convert metrics into a dictionary."""

        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "cpu_usage": self.cpu_usage,
            "memory_usage": self.memory_usage,
            "active_tasks": self.active_tasks,
            "completed_tasks": self.completed_tasks,
            "failed_tasks": self.failed_tasks,
            "is_available": self.is_available,
            "last_updated": self.last_updated
        }


class LoadBalancer:
    """
    Selects a suitable node for task execution.

    Lower CPU, memory, and active-task usage produce
    a better load score.
    """

    def __init__(
        self,
        cpu_weight: float = 0.4,
        memory_weight: float = 0.3,
        task_weight: float = 0.3,
        stale_after: float = 30.0
    ):
        self.cpu_weight = cpu_weight
        self.memory_weight = memory_weight
        self.task_weight = task_weight
        self.stale_after = stale_after

        total_weight = cpu_weight + memory_weight + task_weight

        if total_weight <= 0:
            raise ValueError("At least one load-balancing weight must be positive.")

        if min(cpu_weight, memory_weight, task_weight) < 0:
            raise ValueError("Weights cannot be negative.")

        self.nodes: Dict[str, NodeMetrics] = {}
        self.lock = threading.RLock()

    def register_node(
        self,
        node_id: str,
        host: str = "127.0.0.1",
        port: int = 8765
    ) -> NodeMetrics:
        """Register a new node."""

        if not node_id:
            raise ValueError("Node ID cannot be empty.")

        with self.lock:
            if node_id in self.nodes:
                node = self.nodes[node_id]
                node.host = host
                node.port = port
                node.is_available = True
                node.last_updated = time.time()
                return node

            node = NodeMetrics(
                node_id=node_id,
                host=host,
                port=port
            )

            self.nodes[node_id] = node
            return node

    def remove_node(self, node_id: str) -> bool:
        """Remove a node from the load balancer."""

        with self.lock:
            return self.nodes.pop(node_id, None) is not None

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
        """Update the metrics of a registered node."""

        with self.lock:
            node = self.nodes.get(node_id)

            if node is None:
                return False

            node.update(
                cpu_usage=cpu_usage,
                memory_usage=memory_usage,
                active_tasks=active_tasks,
                completed_tasks=completed_tasks,
                failed_tasks=failed_tasks,
                is_available=is_available
            )

            return True

    def calculate_load(self, node: NodeMetrics) -> float:
        """
        Calculate normalized load score.

        A lower score means a less-loaded node.
        """

        with self.lock:
            total_weight = (
                self.cpu_weight
                + self.memory_weight
                + self.task_weight
            )

            if total_weight <= 0:
                return 100.0

            # Normalize active task count to a percentage.
            task_load = min(node.active_tasks / 10.0, 1.0) * 100

            score = (
                node.cpu_usage * self.cpu_weight
                + node.memory_usage * self.memory_weight
                + task_load * self.task_weight
            ) / total_weight

            return round(score, 2)

    def is_node_healthy(self, node: NodeMetrics) -> bool:
        """Check whether a node is available and recently updated."""

        if not node.is_available:
            return False

        if time.time() - node.last_updated > self.stale_after:
            return False

        return True

    def get_available_nodes(self) -> List[NodeMetrics]:
        """Return all healthy nodes."""

        with self.lock:
            return [
                node
                for node in self.nodes.values()
                if self.is_node_healthy(node)
            ]

    def select_node(self) -> Optional[NodeMetrics]:
        """
        Select the least-loaded available node.

        Returns None if no healthy node is available.
        """

        available_nodes = self.get_available_nodes()

        if not available_nodes:
            return None

        return min(
            available_nodes,
            key=lambda node: (
                self.calculate_load(node),
                node.active_tasks,
                node.node_id
            )
        )

    def select_node_id(self) -> Optional[str]:
        """Return only the selected node ID."""

        node = self.select_node()
        return node.node_id if node else None

    def get_node(self, node_id: str) -> Optional[NodeMetrics]:
        """Get metrics for one node."""

        with self.lock:
            return self.nodes.get(node_id)

    def get_all_nodes(self) -> List[dict]:
        """Return information about all registered nodes."""

        with self.lock:
            result = []

            for node in self.nodes.values():
                data = node.to_dict()
                data["load_score"] = self.calculate_load(node)
                data["healthy"] = self.is_node_healthy(node)
                result.append(data)

            return result

    def get_best_node(self) -> Optional[dict]:
        """Return the best node and its load score."""

        node = self.select_node()

        if node is None:
            return None

        return {
            **node.to_dict(),
            "load_score": self.calculate_load(node)
        }

    def mark_node_unavailable(self, node_id: str) -> bool:
        """Mark a node as unavailable."""

        return self.update_node_metrics(
            node_id,
            is_available=False
        )

    def mark_node_available(self, node_id: str) -> bool:
        """Mark a node as available and refresh its timestamp."""

        return self.update_node_metrics(
            node_id,
            is_available=True
        )

    def get_statistics(self) -> dict:
        """Return load-balancer statistics."""

        with self.lock:
            available = self.get_available_nodes()

            return {
                "total_nodes": len(self.nodes),
                "available_nodes": len(available),
                "unavailable_nodes": len(self.nodes) - len(available),
                "average_cpu": round(
                    sum(n.cpu_usage for n in available) / len(available), 2
                ) if available else 0,
                "average_memory": round(
                    sum(n.memory_usage for n in available) / len(available), 2
                ) if available else 0,
                "average_active_tasks": round(
                    sum(n.active_tasks for n in available) / len(available), 2
                ) if available else 0
            }

    def clear(self) -> None:
        """Remove all registered nodes."""

        with self.lock:
            self.nodes.clear()


def main():
    """Run a simple load-balancer demonstration."""

    balancer = LoadBalancer()

    print("\n===== MeshWeaver Load Balancer Demo =====")

    # Register demo nodes.
    balancer.register_node("node-1", "127.0.0.1", 8765)
    balancer.register_node("node-2", "127.0.0.1", 8766)
    balancer.register_node("node-3", "127.0.0.1", 8767)

    # Update node performance metrics.
    balancer.update_node_metrics(
        "node-1",
        cpu_usage=75,
        memory_usage=65,
        active_tasks=8
    )

    balancer.update_node_metrics(
        "node-2",
        cpu_usage=25,
        memory_usage=40,
        active_tasks=2
    )

    balancer.update_node_metrics(
        "node-3",
        cpu_usage=50,
        memory_usage=55,
        active_tasks=5
    )

    # Display all nodes.
    print("\nRegistered Nodes:")

    for node in balancer.get_all_nodes():
        print(
            f"{node['node_id']} | "
            f"CPU: {node['cpu_usage']}% | "
            f"Memory: {node['memory_usage']}% | "
            f"Active Tasks: {node['active_tasks']} | "
            f"Load Score: {node['load_score']} | "
            f"Healthy: {node['healthy']}"
        )

    # Select the best node.
    best_node = balancer.select_node()

    print("\nSelected Node:")

    if best_node:
        print(f"Node ID: {best_node.node_id}")
        print(f"Host: {best_node.host}")
        print(f"Port: {best_node.port}")
        print(f"Load Score: {balancer.calculate_load(best_node)}")
    else:
        print("No available nodes.")

    # Display statistics.
    print("\nLoad Balancer Statistics:")
    print(balancer.get_statistics())


if __name__ == "__main__":
    main()
