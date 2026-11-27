
"""
MeshWeaver - Gossip Engine

Features:
1. Asynchronous gossip communication
2. Peer management
3. Periodic state broadcasting
4. Message deduplication
5. Peer status updates
6. Network state synchronization

Python standard library only.
"""

import asyncio
import json
import logging
import time
import uuid
from collections import OrderedDict


# Configuration
GOSSIP_INTERVAL = 5
GOSSIP_TIMEOUT = 3
MAX_MESSAGE_HISTORY = 1000
MAX_PEERS_PER_GOSSIP = 3
MAX_MESSAGE_SIZE = 65536


class GossipEngine:

    def __init__(
        self,
        node_id,
        host="127.0.0.1",
        port=9000,
        gossip_interval=GOSSIP_INTERVAL
    ):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.gossip_interval = gossip_interval

        # Known peers
        self.peers = {}

        # Local node information
        self.node_state = {
            "node_id": node_id,
            "host": host,
            "port": port,
            "status": "active",
            "last_seen": time.time(),
            "metrics": {}
        }

        # Store recently received message IDs
        self.message_history = OrderedDict()

        # Running state
        self.running = False

        # Async tasks
        self.server = None
        self.gossip_task = None

        # Async lock for shared state
        self.lock = asyncio.Lock()

        # Logger
        self.logger = logging.getLogger(
            f"MeshWeaver.Gossip.{node_id}"
        )

        self.logger.setLevel(logging.INFO)

    # --------------------------------------------------
    # PEER MANAGEMENT
    # --------------------------------------------------

    async def add_peer(self, node_id, host, port):
        """Add a peer to the gossip network."""

        if node_id == self.node_id:
            return False

        if not isinstance(host, str) or not host.strip():
            return False

        if not isinstance(port, int) or isinstance(port, bool):
            return False

        if not 1 <= port <= 65535:
            return False

        async with self.lock:

            self.peers[node_id] = {
                "node_id": node_id,
                "host": host,
                "port": port,
                "status": "active",
                "last_seen": time.time()
            }

        self.logger.info("Peer added: %s", node_id)

        return True

    async def remove_peer(self, node_id):
        """Remove a peer from the network."""

        async with self.lock:

            if node_id in self.peers:
                del self.peers[node_id]

                self.logger.info(
                    "Peer removed: %s",
                    node_id
                )

                return True

        return False

    async def get_peers(self):
        """Return a copy of all known peers."""

        async with self.lock:
            return [
                peer.copy()
                for peer in self.peers.values()
            ]

    # --------------------------------------------------
    # NODE STATE
    # --------------------------------------------------

    async def update_node_state(self, metrics=None, status=None):
        """Update the local node state."""

        async with self.lock:

            if metrics is not None:
                self.node_state["metrics"] = metrics.copy()

            if status is not None:
                self.node_state["status"] = status

            self.node_state["last_seen"] = time.time()

    async def get_node_state(self):
        """Return local node information."""

        async with self.lock:
            return self.node_state.copy()

    # --------------------------------------------------
    # MESSAGE CREATION
    # --------------------------------------------------

    def create_gossip_message(self):
        """Create a gossip message containing node information."""

        message = {
            "type": "GOSSIP",
            "message_id": str(uuid.uuid4()),
            "sender": self.node_id,
            "timestamp": time.time(),
            "state": self.node_state.copy(),
            "peers": [
                peer.copy()
                for peer in self.peers.values()
            ]
        }

        return message

    # --------------------------------------------------
    # MESSAGE DEDUPLICATION
    # --------------------------------------------------

    def is_duplicate(self, message_id):
        """Check whether a message was already received."""

        return message_id in self.message_history

    def remember_message(self, message_id):
        """Store a message ID and limit history size."""

        self.message_history[message_id] = time.time()

        self.message_history.move_to_end(message_id)

        while len(self.message_history) > MAX_MESSAGE_HISTORY:
            self.message_history.popitem(last=False)

    # --------------------------------------------------
    # MESSAGE PROCESSING
    # --------------------------------------------------

    async def process_gossip_message(self, message, address):
        """Process an incoming gossip message."""

        if not isinstance(message, dict):
            return False

        if message.get("type") != "GOSSIP":
            return False

        message_id = message.get("message_id")
        sender_id = message.get("sender")

        if not isinstance(message_id, str):
            return False

        if not isinstance(sender_id, str):
            return False

        if sender_id == self.node_id:
            return False

        if self.is_duplicate(message_id):
            return False

        self.remember_message(message_id)

        # Register the sender using the actual UDP source address
        sender_host, sender_port = address

        await self.add_peer(
            sender_id,
            sender_host,
            sender_port
        )

        # Update sender status
        state = message.get("state", {})

        if isinstance(state, dict):
            async with self.lock:

                if sender_id in self.peers:
                    self.peers[sender_id]["status"] = state.get(
                        "status",
                        "active"
                    )

                    self.peers[sender_id]["last_seen"] = time.time()

        # Learn about other peers
        received_peers = message.get("peers", [])

        if isinstance(received_peers, list):

            for peer in received_peers:

                if not isinstance(peer, dict):
                    continue

                peer_id = peer.get("node_id")
                peer_host = peer.get("host")
                peer_port = peer.get("port")

                if (
                    isinstance(peer_id, str)
                    and isinstance(peer_host, str)
                    and isinstance(peer_port, int)
                    and not isinstance(peer_port, bool)
                    and 1 <= peer_port <= 65535
                ):
                    await self.add_peer(
                        peer_id,
                        peer_host,
                        peer_port
                    )

        self.logger.info(
            "Gossip received from %s",
            sender_id
        )

        return True

    # --------------------------------------------------
    # UDP SERVER
    # --------------------------------------------------

    class GossipProtocol(asyncio.DatagramProtocol):

        def __init__(self, engine):
            self.engine = engine
            self.transport = None

        def connection_made(self, transport):
            self.transport = transport

            self.engine.logger.info(
                "Gossip UDP server started"
            )

        def datagram_received(self, data, address):

            if len(data) > MAX_MESSAGE_SIZE:
                return

            try:
                message = json.loads(data.decode("utf-8"))

            except (UnicodeDecodeError, json.JSONDecodeError):
                self.engine.logger.warning(
                    "Invalid gossip message received"
                )
                return

            asyncio.create_task(
                self.engine.process_gossip_message(
                    message,
                    address
                )
            )

        def error_received(self, exc):
            self.engine.logger.error(
                "UDP error: %s",
                exc
            )

        def connection_lost(self, exc):
            self.engine.logger.info(
                "Gossip UDP server stopped"
            )

    # --------------------------------------------------
    # START SERVER
    # --------------------------------------------------

    async def start_server(self):
        """Start the UDP gossip server."""

        loop = asyncio.get_running_loop()

        self.transport, self.protocol = (
            await loop.create_datagram_endpoint(
                lambda: self.GossipProtocol(self),
                local_addr=(self.host, self.port)
            )
        )

        self.server = self.transport

        self.logger.info(
            "Gossip server listening on %s:%s",
            self.host,
            self.port
        )

    # --------------------------------------------------
    # SEND GOSSIP
    # --------------------------------------------------

    async def send_gossip(self, peer):
        """Send gossip information to one peer."""

        if self.transport is None:
            return False

        message = self.create_gossip_message()

        try:
            data = json.dumps(message).encode("utf-8")

            if len(data) > MAX_MESSAGE_SIZE:
                self.logger.warning(
                    "Gossip message is too large"
                )
                return False

            self.transport.sendto(
                data,
                (peer["host"], peer["port"])
            )

            self.logger.info(
                "Gossip sent to %s",
                peer["node_id"]
            )

            return True

        except (OSError, TypeError, ValueError) as exc:

            self.logger.error(
                "Gossip sending failed: %s",
                exc
            )

            return False

    # --------------------------------------------------
    # GOSSIP BROADCAST
    # --------------------------------------------------

    async def broadcast_gossip(self):
        """Send gossip to a limited number of known peers."""

        peers = await self.get_peers()

        if not peers:
            return

        selected_peers = peers[:MAX_PEERS_PER_GOSSIP]

        for peer in selected_peers:
            await self.send_gossip(peer)

    # --------------------------------------------------
    # PERIODIC GOSSIP
    # --------------------------------------------------

    async def gossip_loop(self):
        """Continuously exchange gossip messages."""

        self.logger.info("Gossip loop started")

        while self.running:

            try:
                await self.broadcast_gossip()

                await asyncio.sleep(
                    self.gossip_interval
                )

            except asyncio.CancelledError:
                break

            except Exception as exc:

                self.logger.exception(
                    "Gossip loop error: %s",
                    exc
                )

                await asyncio.sleep(
                    self.gossip_interval
                )

        self.logger.info("Gossip loop stopped")

    # --------------------------------------------------
    # START ENGINE
    # --------------------------------------------------

    async def start(self):
        """Start the gossip engine."""

        if self.running:
            return

        await self.start_server()

        self.running = True

        self.gossip_task = asyncio.create_task(
            self.gossip_loop()
        )

        self.logger.info(
            "MeshWeaver Gossip Engine started"
        )

    # --------------------------------------------------
    # STOP ENGINE
    # --------------------------------------------------

    async def stop(self):
        """Stop the gossip engine safely."""

        self.running = False

        if self.gossip_task is not None:

            self.gossip_task.cancel()

            try:
                await self.gossip_task

            except asyncio.CancelledError:
                pass

            self.gossip_task = None

        if self.transport is not None:

            self.transport.close()

            self.transport = None
            self.server = None

        self.logger.info(
            "MeshWeaver Gossip Engine stopped"
        )


# ------------------------------------------------------
# TEST PROGRAM
# ------------------------------------------------------

async def main():

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s"
    )

    node = GossipEngine(
        node_id="node_001",
        host="127.0.0.1",
        port=9100,
        gossip_interval=5
    )

    await node.start()

    await node.update_node_state(
        metrics={
            "cpu_usage": 25,
            "memory_usage": 40,
            "active_tasks": 2
        },
        status="active"
    )

    print("\nMeshWeaver Gossip Engine Running")
    print("Node ID:", node.node_id)
    print("Host:", node.host)
    print("Port:", node.port)

    try:
        await asyncio.Event().wait()

    except asyncio.CancelledError:
        pass

    finally:
        await node.stop()


if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nGossip Engine stopped.")
