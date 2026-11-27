
"""
MeshWeaver - Task Routing Test
Tests Scheduler routing using two demo nodes.
"""

from scheduler.task_router import TaskRouter


def main():
    router = TaskRouter()

    # Register Node 1
    router.register_node(
        node_id="node-1",
        host="127.0.0.1",
        port=9000,
    )

    # Register Node 2
    router.register_node(
        node_id="node-2",
        host="127.0.0.1",
        port=9001,
    )

    # Provide fresh metrics so nodes are considered available.
    for node_id in ("node-1", "node-2"):
        router.update_node_metrics(
            node_id=node_id,
            cpu_usage=10,
            memory_usage=20,
            active_tasks=0,
            is_available=True,
        )

    task = {
        "task_id": "meshweaver-test-001",
        "task_type": "sum",
        "payload": {
            "numbers": [10, 20, 30]
        },
    }

    assignment = router.route_task(task)

    if assignment is None:
        print("Task routing failed: no available node.")
        return

    print("Task routing successful!")
    print("Task ID:", task["task_id"])
    print("Assignment:", assignment)


if __name__ == "__main__":
    main()
