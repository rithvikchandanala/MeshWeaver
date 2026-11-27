
"""
MeshWeaver - Failure Detection Module

Features:
1. Peer failure detection
2. Heartbeat monitoring
3. Peer recovery detection
4. Failure history
5. Failure statistics
6. Callback notifications

Uses Python standard library only.
"""

import asyncio
import inspect
import logging
import time
from dataclasses import dataclass, field


# --------------------------------------------------
# LOGGING CONFIGURATION
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaverFailureDetector")


# --------------------------------------------------
# FAILURE RECORD
# --------------------------------------------------

@dataclass
class FailureRecord:
    """Stores information about a detected peer failure."""

    node_id: str
    host: str
    port: int

    detected_at: float = field(default_factory=time.time)
    missed_heartbeats: int = 0

    reason: str = "Heartbeat timeout"
    is_recovered: bool = False
    recovered_at: float = None

    def to_dict(self):
        """Convert failure record into dictionary."""

        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "detected_at": self.detected_at,
            "missed_heartbeats": self.missed_heartbeats,
            "reason": self.reason,
            "is_recovered": self.is_recovered,
            "recovered_at": self.recovered_at
        }


# --------------------------------------------------
# FAILURE DETECTOR
# --------------------------------------------------

class FailureDetector:
    """
    Detects failed peers using HeartbeatManager information.
    """

    def __init__(
        self,
        heartbeat_manager,
        check_interval=2,
        failure_threshold=3,
        on_failure=None,
        on_recovery=None
    ):

        if check_interval <= 0:
            raise ValueError("Check interval must be positive.")

        if failure_threshold < 1:
            raise ValueError("Failure threshold must be at least 1.")

        self.heartbeat_manager = heartbeat_manager

        self.check_interval = check_interval
        self.failure_threshold = failure_threshold

        self.on_failure = on_failure
        self.on_recovery = on_recovery

        self.failures = {}
        self.failure_history = []

        self.running = False
        self.monitor_task = None

        self.total_checks = 0
        self.total_failures = 0
        self.total_recoveries = 0

    # --------------------------------------------------
    # GET PEER VALUE
    # --------------------------------------------------

    @staticmethod
    def get_peer_value(peer, key, default=None):
        """Read a value from either a dictionary or an object."""

        if isinstance(peer, dict):
            return peer.get(key, default)

        return getattr(peer, key, default)

    # --------------------------------------------------
    # CHECK SINGLE PEER
    # --------------------------------------------------

    async def check_peer(self, peer):
        """Check whether an individual peer has failed."""

        node_id = self.get_peer_value(peer, "node_id")

        if not node_id:
            logger.warning("Peer without node_id ignored")
            return

        host = self.get_peer_value(
            peer, "host", "127.0.0.1"
        )

        port = self.get_peer_value(
            peer, "port", 8765
        )

        missed = self.get_peer_value(
            peer, "missed_heartbeats", 0
        )

        is_alive = self.get_peer_value(
            peer, "is_alive", None
        )

        try:
            missed = int(missed)
        except (TypeError, ValueError):
            missed = 0

        self.total_checks += 1

        # Determine peer status.
        is_failed = (
            (is_alive is not None and not bool(is_alive))
            or missed >= self.failure_threshold
        )

        # ------------------------------------------
        # FAILURE DETECTION
        # ------------------------------------------

        if is_failed:

            record = self.failures.get(node_id)

            if record is None:
                record = FailureRecord(
                    node_id=node_id,
                    host=host,
                    port=port,
                    missed_heartbeats=missed
                )

                self.failures[node_id] = record
                self.failure_history.append(record)

                self.total_failures += 1

                logger.warning(
                    "PEER FAILURE DETECTED: %s (%s:%s)",
                    node_id,
                    host,
                    port
                )

                if self.on_failure:

                    result = self.on_failure(
                        record.to_dict()
                    )

                    if inspect.isawaitable(result):
                        await result

            else:
                record.missed_heartbeats = missed

        # ------------------------------------------
        # RECOVERY DETECTION
        # ------------------------------------------

        else:

            if node_id in self.failures:

                record = self.failures.pop(node_id)

                record.is_recovered = True
                record.recovered_at = time.time()

                self.total_recoveries += 1

                logger.info(
                    "PEER RECOVERED: %s",
                    node_id
                )

                if self.on_recovery:

                    result = self.on_recovery(
                        record.to_dict()
                    )

                    if inspect.isawaitable(result):
                        await result

    # --------------------------------------------------
    # CHECK ALL PEERS
    # --------------------------------------------------
    async def check_all_peers(self):
        """Check all peers registered with HeartbeatManager."""

        peers = self.heartbeat_manager.get_all_peers()

        if inspect.isawaitable(peers):
            peers = await peers

        for peer in peers:
            await self.check_peer(peer)

    # --------------------------------------------------
    # MONITOR LOOP
    # --------------------------------------------------

    async def monitor_loop(self):
        """Continuously monitor peer status."""

        logger.info("Failure detection monitoring started")

        while self.running:

            try:

                await self.check_all_peers()

                await asyncio.sleep(self.check_interval)

            except asyncio.CancelledError:
                break

            except Exception:

                logger.exception(
                    "Error during failure detection"
                )

                await asyncio.sleep(self.check_interval)

        logger.info("Failure detection monitoring stopped")

    # --------------------------------------------------
    # START DETECTOR
    # --------------------------------------------------

    async def start(self):
        """Start the failure detector."""

        if self.running:
            logger.warning("Failure detector already running")
            return

        self.running = True

        self.monitor_task = asyncio.create_task(
            self.monitor_loop()
        )

        logger.info("Failure detector started")

    # --------------------------------------------------
    # STOP DETECTOR
    # --------------------------------------------------

    async def stop(self):
        """Stop the failure detector."""

        self.running = False

        if self.monitor_task:

            self.monitor_task.cancel()

            try:
                await self.monitor_task

            except asyncio.CancelledError:
                pass

            self.monitor_task = None

        logger.info("Failure detector stopped")

    # --------------------------------------------------
    # GET FAILED PEERS
    # --------------------------------------------------

    def get_failed_peers(self):
        """Return currently failed peers."""

        return [
            record.to_dict()
            for record in self.failures.values()
        ]

    # --------------------------------------------------
    # GET FAILURE HISTORY
    # --------------------------------------------------

    def get_failure_history(self):
        """Return all recorded failures."""

        return [
            record.to_dict()
            for record in self.failure_history
        ]

    # --------------------------------------------------
    # CHECK PEER FAILURE
    # --------------------------------------------------

    def is_peer_failed(self, node_id):
        """Check whether a particular peer has failed."""

        return node_id in self.failures

    # --------------------------------------------------
    # GET STATISTICS
    # --------------------------------------------------

    def get_statistics(self):
        """Return failure detector statistics."""

        return {
            "monitoring": self.running,
            "total_checks": self.total_checks,
            "total_failures": self.total_failures,
            "total_recoveries": self.total_recoveries,
            "currently_failed": len(self.failures),
            "failure_threshold": self.failure_threshold
        }


# --------------------------------------------------
# CALLBACK FUNCTIONS
# --------------------------------------------------

async def handle_failure(record):

    logger.warning(
        "CALLBACK: Node %s is unavailable",
        record["node_id"]
    )


async def handle_recovery(record):

    logger.info(
        "CALLBACK: Node %s is available again",
        record["node_id"]
    )


# --------------------------------------------------
# MAIN DEMO
# --------------------------------------------------

async def main():

    print(
        "\n===== MeshWeaver Failure Detection Demo =====\n",
        flush=True
    )

    if __package__:
        from .heartbeat import HeartbeatManager
    else:
        from heartbeat import HeartbeatManager

    # Create heartbeat manager.
    manager = HeartbeatManager(
        node_id="meshweaver-node-1",
        interval=2,
        timeout=2,
        max_missed=3
    )

    # Register a peer.
    await manager.register_peer(
        node_id="meshweaver-node-2",
        host="127.0.0.1",
        port=8765
    )

    # Create failure detector.
    detector = FailureDetector(
        heartbeat_manager=manager,
        check_interval=2,
        failure_threshold=3,
        on_failure=handle_failure,
        on_recovery=handle_recovery
    )

    try:

        print("Starting heartbeat manager...")

        await manager.start()

        print("Starting failure detector...")

        await detector.start()

        print("\nMonitoring peers for 15 seconds...\n")

        await asyncio.sleep(15)

    except KeyboardInterrupt:

        print("\nDemo interrupted by user")

    finally:

        await detector.stop()
        await manager.stop()

    # Display results.
    print("\n========== FAILED PEERS ==========")

    print(detector.get_failed_peers())

    print("\n========== FAILURE HISTORY ==========")

    print(detector.get_failure_history())

    print("\n========== STATISTICS ==========")

    print(detector.get_statistics())

    print("\nFailure detection demo completed.")


# --------------------------------------------------
# PROGRAM ENTRY POINT
# --------------------------------------------------

if __name__ == "__main__":

    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("\nProgram stopped by user.")
