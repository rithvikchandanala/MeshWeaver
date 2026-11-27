import asyncio
import unittest

from network.client import MeshWeaverClient
from network.server import MeshWeaverServer


class MeshWeaverServerTests(unittest.IsolatedAsyncioTestCase):
    async def test_update_metrics_accepts_client_payload_shape(self):
        server = MeshWeaverServer()

        response = await server.process_request({
            "operation": "update_metrics",
            "node_id": "node-1",
            "metrics": {
                "cpu": 25,
                "ram": 40
            }
        })

        self.assertEqual(response["status"], "success")
        self.assertEqual(
            server.get_metrics()["metrics"]["node-1"]["cpu_usage"],
            25
        )
        self.assertEqual(
            server.get_metrics()["metrics"]["node-1"]["memory_usage"],
            40
        )

    async def test_claim_and_complete_task_updates_queue(self):
        server = MeshWeaverServer()

        submitted = await server.process_request({
            "operation": "submit_task",
            "task_type": "addition",
            "payload": {"a": 2, "b": 3}
        })
        task_id = submitted["task"]["task_id"]

        claimed = await server.process_request({
            "operation": "claim_task"
        })
        self.assertEqual(claimed["task"]["task_id"], task_id)
        self.assertEqual(claimed["task"]["status"], "running")

        completed = await server.process_request({
            "operation": "complete_task",
            "task_id": task_id,
            "result": 5
        })

        self.assertEqual(completed["status"], "success")
        self.assertEqual(server.tasks[task_id]["result"], 5)
        self.assertEqual(server.get_queue_status()["pending_tasks"], 0)
        self.assertEqual(server.get_queue_status()["running_tasks"], 0)
        await server.task_queue.join()

    async def test_client_server_task_flow_over_tcp(self):
        server = MeshWeaverServer(port=0)
        server_task = asyncio.create_task(server.start())
        client = None

        try:
            for _ in range(100):
                if server.server is not None:
                    break
                await asyncio.sleep(0.01)

            self.assertIsNotNone(server.server)
            port = server.server.sockets[0].getsockname()[1]
            client = MeshWeaverClient(port=port)
            self.assertTrue(await client.connect())

            metrics = await client.update_metrics(cpu=25, ram=40)
            self.assertEqual(metrics["metrics"]["cpu_usage"], 25)
            self.assertEqual(metrics["metrics"]["memory_usage"], 40)

            submitted = await client.submit_task(
                "addition",
                {"a": 2, "b": 3}
            )
            task_id = submitted["task"]["task_id"]
            claimed = await client.claim_task()
            self.assertEqual(claimed["task"]["task_id"], task_id)

            completed = await client.complete_task(task_id, result=5)
            self.assertEqual(completed["status"], "success")
            self.assertEqual(
                (await client.queue_status())["pending_tasks"],
                0
            )
        finally:
            if client is not None:
                await client.disconnect()
            await server.stop()
            await asyncio.wait_for(server_task, timeout=1)


if __name__ == "__main__":
    unittest.main()
