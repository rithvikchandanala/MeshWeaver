
"""
MeshWeaver - Integrated Node Runtime

Features:
1. TCP server communication
2. Peer registration
3. Kademlia UDP discovery
4. Heartbeat monitoring
5. Node metrics
6. Multiple node support
7. Scheduler integration
8. DHT Registry integration
9. Asynchronous TaskWorker integration
10. Remote task submission and result retrieval

Run from the MeshWeaver project root.
"""

import argparse
import asyncio
import json
import logging
import secrets
import time

from network.peer import PeerManager
from reliability.heartbeat import HeartbeatManager
from discovery.kademlia import KademliaNode
from discovery.routing_table import is_valid_node_id

from scheduler.task_router import TaskRouter
from scheduler.dht_registry import DHTRegistry
from execution.worker import TaskWorker


# -----------------------------------------
# Logging configuration
# -----------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaverNode")


# =========================================
# MESHWEAVER NODE
# =========================================

class MeshWeaverNode:

    def __init__(
        self,
        host="127.0.0.1",
        port=9000,
        node_id=None,
        dht_port=None
    ):

        self.host = host
        self.port = int(port)

        # Generate a 40-character Kademlia node ID.
        self.node_id = node_id or secrets.token_hex(20)

        if not is_valid_node_id(self.node_id):
            raise ValueError(
                "Node ID must contain 40 hexadecimal characters"
            )

        # DHT uses UDP, separate from the TCP port.
        self.dht_port = int(
            dht_port if dht_port is not None
            else self.port + 1000
        )

        if not 1 <= self.dht_port <= 65535:
            raise ValueError("Invalid DHT port")

        # Initialize Kademlia.
        self.kademlia = KademliaNode(
            host=self.host,
            port=self.dht_port,
            node_id=self.node_id
        )

        # Initialize Scheduler.
        self.task_router = TaskRouter()

        # Initialize DHT Registry.
        self.dht_registry = DHTRegistry(
            dht_node=self.kademlia,
            task_router=self.task_router,
            tcp_host=self.host,
            tcp_port=self.port
        )

        # Initialize asynchronous TaskWorker.
        self.worker = TaskWorker(
            worker_id=f"mesh-worker-{self.port}",
            max_concurrent_tasks=3,
            task_timeout=30
        )

        # Initialize peer manager.
        self.peer_manager = PeerManager(
            node_id=self.node_id
        )

        # Initialize heartbeat manager.
        self.heartbeat_manager = HeartbeatManager(
            node_id=self.node_id,
            interval=5,
            timeout=3,
            max_missed=3,
            on_node_failed=self.on_peer_failed,
            on_node_recovered=self.on_peer_recovered
        )

        self.server = None
        self.running = False

        self.known_peers = {}

        self.metrics = {
            "cpu_usage": 0.0,
            "memory_usage": 0.0,
            "active_tasks": 0,
            "completed_tasks": 0,
            "failed_tasks": 0
        }

        logger.info(
            "Node created: %s | TCP: %s | DHT UDP: %s",
            self.node_id,
            self.port,
            self.dht_port
        )

    # =====================================
    # HEARTBEAT CALLBACKS
    # =====================================

    async def on_peer_failed(self, peer_id):
        logger.warning("Peer failed: %s", peer_id)

    async def on_peer_recovered(self, peer_id):
        logger.info("Peer recovered: %s", peer_id)

    # =====================================
    # HANDLE TCP CLIENT
    # =====================================

    async def handle_client(self, reader, writer):

        address = writer.get_extra_info("peername")

        try:
            while True:

                data = await reader.readline()

                if not data:
                    break

                try:
                    message = json.loads(
                        data.decode("utf-8")
                    )

                    if not isinstance(message, dict):
                        raise ValueError(
                            "Message must be a JSON object"
                        )

                    response = await self.process_message(
                        message
                    )

                except (
                    json.JSONDecodeError,
                    UnicodeDecodeError
                ):
                    response = {
                        "status": "error",
                        "message": "Invalid JSON message"
                    }

                except Exception as error:
                    logger.exception(
                        "Message processing failed"
                    )

                    response = {
                        "status": "error",
                        "message": str(error)
                    }

                writer.write(
                    (
                        json.dumps(response) + "\n"
                    ).encode("utf-8")
                )

                await writer.drain()

        except ConnectionError:
            logger.info(
                "Client disconnected: %s",
                address
            )

        finally:
            writer.close()

            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

    # =====================================
    # PROCESS INCOMING MESSAGES
    # =====================================

    async def process_message(self, message):

        operation = message.get("operation")

        if operation == "ping":

            return {
                "status": "success",
                "node_id": self.node_id,
                "message": "pong"
            }

        elif operation == "get_info":

            return {
                "status": "success",
                "node": self.get_node_info()
            }

        elif operation == "heartbeat":

            return {
                "status": "success",
                "node_id": self.node_id,
                "timestamp": time.time()
            }

        elif operation == "register_peer":

            peer_id = message.get("node_id")
            host = message.get("host")
            port = message.get("port")

            if not peer_id or not host or port is None:
                return {
                    "status": "error",
                    "message": "Missing peer information"
                }

            self.known_peers[peer_id] = {
                "node_id": peer_id,
                "host": host,
                "port": int(port)
            }

            return {
                "status": "success",
                "message": "Peer registered"
            }

        elif operation == "get_peers":

            return {
                "status": "success",
                "peers": list(
                    self.known_peers.values()
                )
            }

        elif operation == "update_metrics":

            received_metrics = message.get(
                "metrics",
                {}
            )

            self.metrics.update(received_metrics)

            return {
                "status": "success",
                "metrics": self.metrics
            }

        elif operation == "get_metrics":

            return {
                "status": "success",
                "metrics": self.metrics
            }

        # ---------------------------------
        # TASK WORKER OPERATIONS
        # ---------------------------------

        elif operation == "submit_task":

            task = message.get("task")

            if not isinstance(task, dict):
                return {
                    "status": "error",
                    "message": "Missing or invalid task"
                }

            task_id = await self.worker.submit_task(task)

            return {
                "status": "success",
                "message": "Task submitted successfully",
                "task_id": task_id,
                "task_status": "queued"
            }

        elif operation == "get_task_status":

            task_id = message.get("task_id")

            if not isinstance(task_id, str) or not task_id:
                return {
                    "status": "error",
                    "message": "Missing or invalid task_id"
                }

            status = self.worker.get_task_status(task_id)

            return {
                "status": "success",
                "task_id": task_id,
                "task_status": status
            }

        elif operation == "get_task_result":

            task_id = message.get("task_id")

            if not isinstance(task_id, str) or not task_id:
                return {
                    "status": "error",
                    "message": "Missing or invalid task_id"
                }

            result = self.worker.get_task_result(task_id)

            return {
                "status": "success",
                "task_id": task_id,
                "result": result
            }

        elif operation == "get_worker_statistics":

            return {
                "status": "success",
                "statistics": self.worker.get_statistics()
            }

        else:

            return {
                "status": "error",
                "message": "Unknown operation"
            }

    # =====================================
    # START TCP SERVER
    # =====================================

    async def start_server(self):

        self.server = await asyncio.start_server(
            self.handle_client,
            self.host,
            self.port
        )

        logger.info(
            "TCP server running at %s:%s",
            self.host,
            self.port
        )

    # =====================================
    # CONNECT TO TCP PEER
    # =====================================

    async def connect_to_peer(self, host, port):

        reader = None
        writer = None

        try:

            reader, writer = await asyncio.open_connection(
                host,
                int(port)
            )

            request = {
                "operation": "get_info"
            }

            writer.write(
                (
                    json.dumps(request) + "\n"
                ).encode("utf-8")
            )

            await writer.drain()

            response_data = await asyncio.wait_for(
                reader.readline(),
                timeout=5
            )

            if not response_data:
                raise ConnectionError(
                    "Empty peer response"
                )

            response = json.loads(
                response_data.decode("utf-8")
            )

            if response.get("status") != "success":
                raise ConnectionError(
                    "Could not retrieve peer info"
                )

            peer_info = response["node"]
            remote_id = peer_info["node_id"]

            if remote_id == self.node_id:
                logger.warning(
                    "Cannot connect to itself"
                )
                return False

            await self.peer_manager.add_peer(
                host=host,
                port=int(port),
                node_id=remote_id
            )

            self.known_peers[remote_id] = {
                "node_id": remote_id,
                "host": host,
                "port": int(port)
            }

            # Register this node at the remote peer.
            registration = {
                "operation": "register_peer",
                "node_id": self.node_id,
                "host": self.host,
                "port": self.port
            }

            writer.write(
                (
                    json.dumps(registration) + "\n"
                ).encode("utf-8")
            )

            await writer.drain()

            await asyncio.wait_for(
                reader.readline(),
                timeout=5
            )

            logger.info(
                "Connected to TCP peer %s at %s:%s",
                remote_id,
                host,
                port
            )

            return True

        except Exception as error:

            logger.error(
                "TCP connection failed to %s:%s - %s",
                host,
                port,
                error
            )

            return False

        finally:

            if writer is not None:
                writer.close()

                try:
                    await writer.wait_closed()
                except ConnectionError:
                    pass

    # =====================================
    # KADEMLIA DHT BOOTSTRAP
    # =====================================

    async def bootstrap_dht_peer(self, host, port):

        try:

            success = await self.kademlia.bootstrap(
                host,
                int(port)
            )

            if success:

                logger.info(
                    "DHT bootstrap successful: %s:%s",
                    host,
                    port
                )

                logger.info(
                    "DHT routing table peers: %s",
                    self.kademlia.get_node_count()
                )

            else:

                logger.warning(
                    "DHT bootstrap unsuccessful: %s:%s",
                    host,
                    port
                )

            return success

        except Exception:

            logger.exception(
                "DHT bootstrap failed"
            )

            return False

    # =====================================
    # NODE INFORMATION
    # =====================================

    def get_node_info(self):

        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "dht_port": self.dht_port,
            "status": (
                "running"
                if self.running
                else "starting"
            ),
            "peers": list(
                self.known_peers.values()
            ),
            "dht_peers": self.kademlia.get_nodes(),
            "metrics": self.metrics
        }

    # =====================================
    # START NODE
    # =====================================

    async def start(self):

        if self.running:
            return

        logger.info(
            "Starting MeshWeaver node..."
        )

        await self.kademlia.start()

        logger.info(
            "Kademlia DHT started on UDP port %s",
            self.dht_port
        )

        await self.start_server()

        # Start asynchronous task workers.
        await self.worker.start()

        await self.heartbeat_manager.start()

        self.running = True

        logger.info(
            "MeshWeaver node started successfully"
        )

        async with self.server:
            await self.server.serve_forever()

    # =====================================
    # STOP NODE
    # =====================================

    async def stop(self):

        logger.info(
            "Stopping MeshWeaver node..."
        )

        self.running = False

        # Stop workers and cancel tasks still in progress.
        await self.worker.stop(wait=False)

        await self.heartbeat_manager.stop()

        await self.peer_manager.disconnect_all()

        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
            self.server = None

        await self.kademlia.stop()

        logger.info(
            "MeshWeaver node stopped"
        )


# =========================================
# RUN NODE
# =========================================

async def run_node(args):

    node = MeshWeaverNode(
        host=args.host,
        port=args.port,
        dht_port=args.dht_port
    )

    startup_task = asyncio.create_task(node.start())

    try:

        # Wait for the TCP server to start.
        for _ in range(50):

            if node.server is not None:
                break

            if startup_task.done():
                await startup_task

            await asyncio.sleep(0.1)

        if node.server is None:
            raise RuntimeError("Node server did not start")

        # ---------------------------------
        # Connect to TCP peers
        # ---------------------------------

        for peer in args.peer:

            try:
                peer_host, peer_port = peer.rsplit(":", 1)

                await node.connect_to_peer(
                    peer_host,
                    int(peer_port)
                )

            except ValueError:
                logger.error(
                    "Invalid TCP peer address: %s",
                    peer
                )

        # ---------------------------------
        # Connect to Kademlia DHT peers
        # ---------------------------------

        for peer in args.dht_peer:

            try:
                peer_host, peer_port = peer.rsplit(":", 1)

                await node.bootstrap_dht_peer(
                    peer_host,
                    int(peer_port)
                )

            except ValueError:
                logger.error(
                    "Invalid DHT peer address: %s",
                    peer
                )

        # ---------------------------------
        # DHT Registry and Scheduler Sync
        # ---------------------------------

        logger.info(
            "Starting DHT Registry synchronization..."
        )

        registry_result = await node.dht_registry.sync()

        logger.info(
            "DHT Registry Sync Completed: %s",
            registry_result
        )

        # Keep the node running.
        await startup_task

    finally:

        # Stop the startup task if it is still running.
        if not startup_task.done():

            startup_task.cancel()

            try:
                await startup_task

            except asyncio.CancelledError:
                pass

        # Clean up node resources.
        await node.stop()


# =========================================
# ARGUMENT PARSER
# =========================================

def main():

    parser = argparse.ArgumentParser(
        description="MeshWeaver Integrated Node"
    )

    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Node host address"
    )

    parser.add_argument(
        "--port",
        type=int,
        default=9000,
        help="Node TCP listening port"
    )

    parser.add_argument(
        "--peer",
        action="append",
        default=[],
        help="TCP peer address in host:port format"
    )

    parser.add_argument(
        "--dht-port",
        type=int,
        default=None,
        help="Kademlia UDP listening port"
    )

    parser.add_argument(
        "--dht-peer",
        action="append",
        default=[],
        help="DHT peer address in host:port format"
    )

    args = parser.parse_args()

    try:
        asyncio.run(run_node(args))

    except KeyboardInterrupt:
        logger.info("MeshWeaver stopped by user")


# =========================================
# MAIN ENTRY POINT
# =========================================

if __name__ == "__main__":
    main()
