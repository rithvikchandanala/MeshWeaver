
import asyncio
import json
import logging
import time
import uuid


HOST = "127.0.0.1"
PORT = 8765
MAX_MESSAGE_SIZE = 1024 * 1024


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaverServer")


class MeshWeaverServer:

    def __init__(self, host=HOST, port=PORT):
        self.host = host
        self.port = port

        self.server = None
        self.peers = {}
        self.metrics = {}
        self.tasks = {}
        self.task_queue = asyncio.Queue()

        self.running = False

    async def start(self):
        """Start the TCP server."""

        try:
            self.server = await asyncio.start_server(
                self.handle_client,
                self.host,
                self.port,
                limit=MAX_MESSAGE_SIZE
            )

            self.running = True

            logger.info(
                "MeshWeaver server running at %s:%s",
                self.host,
                self.port
            )

            async with self.server:
                await self.server.serve_forever()

        except OSError as error:
            logger.error("Server startup failed: %s", error)
            raise

        except asyncio.CancelledError:
            if self.running:
                logger.info("Server task cancelled")
                raise

        finally:
            if self.server is not None:
                self.server.close()
                await self.server.wait_closed()
                self.server = None

            self.running = False
            logger.info("Server stopped")

    async def stop(self):
        """Stop the server."""

        self.running = False

        if self.server:
            self.server.close()
            await self.server.wait_closed()
            self.server = None

        logger.info("MeshWeaver server stopped")

    async def handle_client(self, reader, writer):
        """Receive and process client requests."""

        address = writer.get_extra_info("peername")

        logger.info("Client connected: %s", address)

        try:
            while self.running:
                try:
                    data = await reader.readline()

                    if not data:
                        break

                    if len(data) > MAX_MESSAGE_SIZE:
                        await self.send_response(
                            writer,
                            {
                                "status": "error",
                                "message": "Message too large"
                            }
                        )
                        break

                    try:
                        request = json.loads(data.decode("utf-8"))
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        await self.send_response(
                            writer,
                            {
                                "status": "error",
                                "message": "Invalid JSON"
                            }
                        )
                        continue

                    response = await self.process_request(
                        request,
                        address
                    )

                    await self.send_response(writer, response)

                except (ConnectionError, asyncio.IncompleteReadError):
                    break

        except Exception:
            logger.exception("Client handling error")

        finally:
            writer.close()

            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

            logger.info("Client disconnected: %s", address)

    async def send_response(self, writer, response):
        """Send a JSON response."""

        message = json.dumps(response) + "\n"

        writer.write(message.encode("utf-8"))
        await writer.drain()

    async def process_request(self, request, address=None):
        """Handle supported operations."""

        if not isinstance(request, dict):
            return {
                "status": "error",
                "message": "Request must be a JSON object"
            }

        operation = request.get("operation")

        if operation == "ping":
            return {
                "status": "success",
                "message": "pong",
                "timestamp": time.time()
            }

        elif operation == "register_peer":
            return self.register_peer(request)

        elif operation == "get_peers":
            return self.get_peers()

        elif operation == "heartbeat":
            return self.handle_heartbeat(request, address)

        elif operation == "update_metrics":
            return self.update_metrics(request)

        elif operation == "get_metrics":
            return self.get_metrics()

        elif operation == "submit_task":
            return await self.submit_task(request)

        elif operation == "claim_task":
            return self.claim_task()

        elif operation == "queue_status":
            return self.get_queue_status()

        elif operation == "complete_task":
            return self.complete_task(request)

        else:
            return {
                "status": "error",
                "message": "Unknown operation"
            }

    def register_peer(self, request):
        """Register a peer node."""

        node_id = request.get("node_id")

        if not node_id:
            return {
                "status": "error",
                "message": "node_id is required"
            }

        peer = {
            "node_id": node_id,
            "host": request.get("host", HOST),
            "port": request.get("port", PORT),
            "status": "active",
            "last_seen": time.time()
        }

        self.peers[node_id] = peer

        logger.info("Peer registered: %s", node_id)

        return {
            "status": "success",
            "message": "Peer registered",
            "peer": peer
        }

    def get_peers(self):
        """Return all registered peers."""

        return {
            "status": "success",
            "peers": list(self.peers.values()),
            "count": len(self.peers)
        }

    def handle_heartbeat(self, request, address=None):
        """Receive heartbeat from a peer."""

        node_id = request.get("node_id")

        if not node_id:
            return {
                "status": "error",
                "message": "node_id is required"
            }

        peer = self.peers.get(node_id, {
            "node_id": node_id,
            "host": address[0] if address else HOST,
            "port": address[1] if address else PORT
        })

        peer["status"] = "active"
        peer["last_seen"] = time.time()

        self.peers[node_id] = peer

        logger.info("Heartbeat received from %s", node_id)

        return {
            "status": "success",
            "message": "Heartbeat received",
            "node_id": node_id,
            "timestamp": time.time()
        }

    def update_metrics(self, request):
        """Update node metrics."""

        node_id = request.get("node_id")

        if not node_id:
            return {
                "status": "error",
                "message": "node_id is required"
            }

        metrics = request.get("metrics", {})

        if not isinstance(metrics, dict):
            return {
                "status": "error",
                "message": "metrics must be a JSON object"
            }

        self.metrics[node_id] = {
            "cpu_usage": metrics.get(
                "cpu_usage",
                metrics.get("cpu", request.get("cpu_usage", 0))
            ),
            "memory_usage": metrics.get(
                "memory_usage",
                metrics.get("ram", request.get("memory_usage", 0))
            ),
            "active_tasks": metrics.get(
                "active_tasks",
                request.get("active_tasks", 0)
            ),
            "timestamp": time.time()
        }

        return {
            "status": "success",
            "message": "Metrics updated",
            "metrics": self.metrics[node_id]
        }

    def get_metrics(self):
        """Return stored node metrics."""

        return {
            "status": "success",
            "metrics": self.metrics
        }

    async def submit_task(self, request):
        """Add a task to the queue."""

        task_id = request.get("task_id", str(uuid.uuid4()))

        if not isinstance(task_id, str) or not task_id.strip():
            return {
                "status": "error",
                "message": "task_id must be a non-empty string"
            }

        if task_id in self.tasks:
            return {
                "status": "error",
                "message": "Task ID already exists"
            }

        task = {
            "task_id": task_id,
            "task_type": request.get("task_type", "general"),
            "payload": request.get("payload", {}),
            "status": "pending",
            "created_at": time.time()
        }

        if not isinstance(task["payload"], dict):
            return {
                "status": "error",
                "message": "Task payload must be a JSON object"
            }

        self.tasks[task_id] = task
        await self.task_queue.put(task_id)

        logger.info("Task submitted: %s", task_id)

        return {
            "status": "success",
            "message": "Task submitted",
            "task": task
        }

    def claim_task(self):
        """Remove the next queued task and mark it as running."""

        try:
            task_id = self.task_queue.get_nowait()
        except asyncio.QueueEmpty:
            return {
                "status": "success",
                "task": None
            }

        task = self.tasks.get(task_id)

        if task is None or task.get("status") != "pending":
            self.task_queue.task_done()
            return {
                "status": "error",
                "message": "Queued task is unavailable"
            }

        task["status"] = "running"
        task["started_at"] = time.time()

        return {
            "status": "success",
            "task": task
        }

    def get_queue_status(self):
        """Return task queue information."""

        return {
            "status": "success",
            "pending_tasks": self.task_queue.qsize(),
            "running_tasks": sum(
                task.get("status") == "running"
                for task in self.tasks.values()
            ),
            "total_tasks": len(self.tasks)
        }

    def complete_task(self, request):
        """Mark a task as completed."""

        task_id = request.get("task_id")

        if task_id not in self.tasks:
            return {
                "status": "error",
                "message": "Task not found"
            }

        task = self.tasks[task_id]

        if task["status"] != "running":
            return {
                "status": "error",
                "message": "Task must be claimed before it can be completed"
            }

        task["status"] = "completed"
        task["completed_at"] = time.time()

        if "result" in request:
            task["result"] = request["result"]

        self.task_queue.task_done()

        return {
            "status": "success",
            "message": "Task completed",
            "task_id": task_id
        }


async def main():
    server = MeshWeaverServer()

    try:
        await server.start()

    except KeyboardInterrupt:
        logger.info("Server interrupted")

    finally:
        await server.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nMeshWeaver server stopped.")
