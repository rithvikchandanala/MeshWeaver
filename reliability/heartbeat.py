
"""
MeshWeaver - Heartbeat Manager

Monitors peer nodes using periodic heartbeat messages.

Features:
1. Register and remove peer nodes.
2. Send periodic heartbeat messages.
3. Track last heartbeat time.
4. Detect inactive nodes.
5. Mark unavailable nodes.
6. Restore nodes when they respond again.

Python standard library only.
"""

import asyncio
import json
import time
import uuid
import logging

from dataclasses import dataclass, field
from typing import Dict, Optional, Callable, Any


# --------------------------------------------------
# LOGGING
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaver.Heartbeat")


# --------------------------------------------------
# PEER INFORMATION
# --------------------------------------------------

@dataclass
class PeerHeartbeat:
    """Stores heartbeat information about a peer."""

    node_id: str
    host: str
    port: int

    last_seen: float = field(default_factory=time.time)

    is_alive: bool = True
    missed_heartbeats: int = 0

    total_heartbeats_sent: int = 0
    total_heartbeats_received: int = 0

    def update_heartbeat(self):
        """Update the peer's last heartbeat time."""

        self.last_seen = time.time()
        self.is_alive = True
        self.missed_heartbeats = 0
        self.total_heartbeats_received += 1

    def mark_missed(self):
        """Record a missed heartbeat."""

        self.missed_heartbeats += 1

    def to_dict(self):
        """Convert peer information to dictionary."""

        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "last_seen": self.last_seen,
            "is_alive": self.is_alive,
            "missed_heartbeats": self.missed_heartbeats,
            "total_heartbeats_sent": self.total_heartbeats_sent,
            "total_heartbeats_received": self.total_heartbeats_received
        }


# --------------------------------------------------
# HEARTBEAT MANAGER
# --------------------------------------------------

class HeartbeatManager:
    """
    Manages heartbeat monitoring for MeshWeaver peers.

    Heartbeat messages use the existing TCP JSON-line
    protocol from network/server.py.
    """

    def __init__(
        self,
        node_id: Optional[str] = None,
        interval: float = 5.0,
        timeout: float = 3.0,
        max_missed: int = 3,
        on_node_failed: Optional[Callable] = None,
        on_node_recovered: Optional[Callable] = None
    ):

        if interval <= 0:
            raise ValueError("Heartbeat interval must be positive.")

        if timeout <= 0:
            raise ValueError("Heartbeat timeout must be positive.")

        if max_missed < 1:
            raise ValueError("max_missed must be at least 1.")

        self.node_id = node_id or str(uuid.uuid4())

        self.interval = interval
        self.timeout = timeout
        self.max_missed = max_missed

        self.peers: Dict[str, PeerHeartbeat] = {}

        self.on_node_failed = on_node_failed
        self.on_node_recovered = on_node_recovered

        self.running = False
        self.monitor_task = None

        self.lock = asyncio.Lock()

        self.total_checks = 0
        self.total_failures = 0
        self.total_recoveries = 0

    # --------------------------------------------------
    # PEER MANAGEMENT
    # --------------------------------------------------

    async def register_peer(
        self,
        node_id: str,
        host: str,
        port: int
    ) -> bool:
        """Register a peer for heartbeat monitoring."""

        if not node_id:
            raise ValueError("Node ID cannot be empty.")

        if not host:
            raise ValueError("Host cannot be empty.")

        if not 1 <= int(port) <= 65535:
            raise ValueError("Port must be between 1 and 65535.")

        async with self.lock:

            if node_id in self.peers:
                peer = self.peers[node_id]
                peer.host = host
                peer.port = int(port)
                peer.last_seen = time.time()
                peer.is_alive = True
                peer.missed_heartbeats = 0

                logger.info("Updated peer: %s", node_id)
                return True

            self.peers[node_id] = PeerHeartbeat(
                node_id=node_id,
                host=host,
                port=int(port)
            )

            logger.info("Registered peer: %s", node_id)

            return True

    async def remove_peer(self, node_id: str) -> bool:
        """Remove a peer."""

        async with self.lock:

            if node_id not in self.peers:
                return False

            del self.peers[node_id]

            logger.info("Removed peer: %s", node_id)

            return True

    async def get_peer(self, node_id: str):
        """Get one peer's heartbeat information."""

        async with self.lock:
            peer = self.peers.get(node_id)

            return peer.to_dict() if peer else None

    async def get_all_peers(self):
        """Get all registered peers."""

        async with self.lock:
            return [
                peer.to_dict()
                for peer in self.peers.values()
            ]

    # --------------------------------------------------
    # HEARTBEAT MESSAGE
    # --------------------------------------------------

    async def send_heartbeat(self, peer: PeerHeartbeat) -> bool:
        """
        Send a heartbeat request to a peer.

        The remote server must support the 'heartbeat'
        operation and return a successful JSON response.
        """

        reader = None
        writer = None

        message = {
            "operation": "heartbeat",
            "node_id": self.node_id,
            "timestamp": time.time()
        }

        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(peer.host, peer.port),
                timeout=self.timeout
            )

            data = json.dumps(message).encode("utf-8") + b"\n"

            writer.write(data)

            await asyncio.wait_for(
                writer.drain(),
                timeout=self.timeout
            )

            response_data = await asyncio.wait_for(
                reader.readline(),
                timeout=self.timeout
            )

            if not response_data:
                raise ConnectionError("Empty heartbeat response.")

            response = json.loads(response_data.decode("utf-8"))

            if response.get("status") != "success":
                raise ConnectionError("Peer rejected heartbeat.")

            peer.total_heartbeats_sent += 1

            return True

        except (
            asyncio.TimeoutError,
            ConnectionError,
            OSError,
            json.JSONDecodeError
        ) as error:

            logger.warning(
                "Heartbeat failed for %s: %s",
                peer.node_id,
                error
            )

            return False

        finally:

            if writer is not None:
                writer.close()

                try:
                    await writer.wait_closed()
                except OSError:
                    pass

    # --------------------------------------------------
    # HEARTBEAT CHECKING
    # --------------------------------------------------

    async def check_peer(self, node_id: str) -> bool:
        """Check whether one peer is alive."""

        async with self.lock:
            peer = self.peers.get(node_id)

        if peer is None:
            return False

        self.total_checks += 1

        success = await self.send_heartbeat(peer)

        if success:

            was_dead = not peer.is_alive

            peer.update_heartbeat()

            if was_dead:
                self.total_recoveries += 1

                logger.info(
                    "Peer recovered: %s",
                    node_id
                )

                await self._call_callback(
                    self.on_node_recovered,
                    node_id
                )

            return True

        peer.mark_missed()

        if peer.missed_heartbeats >= self.max_missed:
            if peer.is_alive:

                peer.is_alive = False
                self.total_failures += 1

                logger.error(
                    "Peer marked unavailable: %s",
                    node_id
                )

                await self._call_callback(
                    self.on_node_failed,
                    node_id
                )

        return False

    # --------------------------------------------------
    # CALLBACK HANDLING
    # --------------------------------------------------

    async def _call_callback(self, callback, node_id):
        """Run optional sync or async callbacks safely."""

        if callback is None:
            return

        try:
            result = callback(node_id)

            if asyncio.iscoroutine(result):
                await result

        except Exception:
            logger.exception(
                "Heartbeat callback failed for %s",
                node_id
            )

    # --------------------------------------------------
    # MONITOR LOOP
    # --------------------------------------------------

    async def monitor_loop(self):
        """Continuously monitor all registered peers."""

        logger.info("Heartbeat monitoring started.")

        while self.running:

            async with self.lock:
                peer_ids = list(self.peers.keys())

            if peer_ids:
                await asyncio.gather(
                    *[
                        self.check_peer(node_id)
                        for node_id in peer_ids
                    ],
                    return_exceptions=True
                )

            await asyncio.sleep(self.interval)

        logger.info("Heartbeat monitoring stopped.")

    # --------------------------------------------------
    # START AND STOP
    # --------------------------------------------------

    async def start(self):
        """Start heartbeat monitoring."""

        if self.running:
            logger.warning("Heartbeat manager is already running.")
            return

        self.running = True

        self.monitor_task = asyncio.create_task(
            self.monitor_loop()
        )

        logger.info(
            "Heartbeat manager started for node %s",
            self.node_id
        )

    async def stop(self):
        """Stop heartbeat monitoring."""

        if not self.running:
            return

        self.running = False

        if self.monitor_task:

            self.monitor_task.cancel()

            try:
                await self.monitor_task
            except asyncio.CancelledError:
                pass

            self.monitor_task = None

        logger.info("Heartbeat manager stopped.")

    # --------------------------------------------------
    # STATUS AND STATISTICS
    # --------------------------------------------------

    async def get_alive_peers(self):
        """Return peers currently marked alive."""

        async with self.lock:
            return [
                peer.to_dict()
                for peer in self.peers.values()
                if peer.is_alive
            ]

    async def get_dead_peers(self):
        """Return peers marked unavailable."""

        async with self.lock:
            return [
                peer.to_dict()
                for peer in self.peers.values()
                if not peer.is_alive
            ]

    async def get_statistics(self):
        """Return heartbeat monitoring statistics."""

        async with self.lock:

            alive = sum(
                1 for peer in self.peers.values()
                if peer.is_alive
            )

            dead = len(self.peers) - alive

            return {
                "node_id": self.node_id,
                "total_peers": len(self.peers),
                "alive_peers": alive,
                "dead_peers": dead,
                "total_checks": self.total_checks,
                "total_failures": self.total_failures,
                "total_recoveries": self.total_recoveries,
                "monitoring": self.running
            }


# --------------------------------------------------
# DEMONSTRATION
# --------------------------------------------------

async def main():

    print("\n===== MeshWeaver Heartbeat Demo =====")

    manager = HeartbeatManager(
        node_id="meshweaver-node-1",
        interval=3,
        timeout=2,
        max_missed=2
    )

    # Register a peer.
    await manager.register_peer(
        node_id="meshweaver-node-2",
        host="127.0.0.1",
        port=8765
    )

    # Start monitoring.
    await manager.start()

    try:
        # Allow a few heartbeat checks.
        await asyncio.sleep(10)

        print("\nAll Peers:")
        print(await manager.get_all_peers())

        print("\nAlive Peers:")
        print(await manager.get_alive_peers())

        print("\nDead Peers:")
        print(await manager.get_dead_peers())

        print("\nStatistics:")
        print(await manager.get_statistics())

    finally:
        await manager.stop()


if __name__ == "__main__":
    asyncio.run(main())
