
import asyncio
import json
import logging
import time
import uuid


class Peer:
    """Stores information about a connected MeshWeaver peer."""

    def __init__(self, node_id, host, port):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.status = "disconnected"
        self.last_seen = None
        self.reader = None
        self.writer = None

    def to_dict(self):
        """Convert peer information into a dictionary."""
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "status": self.status,
            "last_seen": self.last_seen
        }


class PeerManager:
    """Manages connections with other MeshWeaver nodes."""

    def __init__(self, node_id=None):
        self.node_id = node_id or str(uuid.uuid4())
        self.peers = {}

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s - %(levelname)s - %(message)s"
        )

        self.logger = logging.getLogger("MeshWeaver.PeerManager")

    async def add_peer(self, host, port, node_id=None):
        """Connect to another peer and add it to the peer list."""

        peer_id = node_id or str(uuid.uuid4())

        if peer_id == self.node_id:
            self.logger.warning("Cannot connect to this node itself.")
            return False

        if peer_id in self.peers:
            self.logger.warning("Peer already exists: %s", peer_id)
            return False

        peer = Peer(peer_id, host, port)

        try:
            self.logger.info("Connecting to peer %s at %s:%s",
                             peer_id, host, port)

            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=10
            )

            peer.reader = reader
            peer.writer = writer
            peer.status = "connected"
            peer.last_seen = time.time()

            self.peers[peer_id] = peer

            self.logger.info("Peer connected successfully: %s", peer_id)
            return True

        except (OSError, asyncio.TimeoutError) as error:
            self.logger.error("Peer connection failed: %s", error)
            return False

    async def remove_peer(self, node_id):
        """Remove a peer and close its connection."""

        peer = self.peers.get(node_id)

        if peer is None:
            self.logger.warning("Peer not found: %s", node_id)
            return False

        if peer.writer:
            peer.writer.close()

            try:
                await peer.writer.wait_closed()
            except (OSError, ConnectionError):
                pass

        peer.status = "disconnected"
        del self.peers[node_id]

        self.logger.info("Peer removed: %s", node_id)
        return True

    async def send_message(self, node_id, message):
        """Send a JSON message to a connected peer."""

        peer = self.peers.get(node_id)

        if peer is None or peer.writer is None:
            self.logger.warning("Peer is not connected: %s", node_id)
            return None

        try:
            data = json.dumps(message) + "\n"

            peer.writer.write(data.encode("utf-8"))
            await peer.writer.drain()

            response_data = await asyncio.wait_for(
                peer.reader.readline(),
                timeout=10
            )

            if not response_data:
                raise ConnectionError("Peer closed the connection.")

            peer.last_seen = time.time()

            return json.loads(response_data.decode("utf-8"))

        except (OSError, asyncio.TimeoutError, ConnectionError,
                json.JSONDecodeError) as error:

            self.logger.error("Message sending failed: %s", error)
            peer.status = "disconnected"
            return None

    def get_peer(self, node_id):
        """Get information about one peer."""

        peer = self.peers.get(node_id)

        if peer:
            return peer.to_dict()

        return None

    def get_all_peers(self):
        """Return information about all known peers."""

        return [
            peer.to_dict()
            for peer in self.peers.values()
        ]

    def get_connected_peers(self):
        """Return only currently connected peers."""

        return [
            peer.to_dict()
            for peer in self.peers.values()
            if peer.status == "connected"
        ]

    def peer_count(self):
        """Return the total number of stored peers."""

        return len(self.peers)

    def connected_peer_count(self):
        """Return the number of connected peers."""

        return sum(
            1 for peer in self.peers.values()
            if peer.status == "connected"
        )

    async def disconnect_all(self):
        """Close all peer connections."""

        for node_id in list(self.peers.keys()):
            await self.remove_peer(node_id)

        self.logger.info("All peer connections closed.")


async def main():
    """Simple demonstration of PeerManager."""

    manager = PeerManager()

    print("\n========== MESHWEAVER PEER MANAGER ==========")
    print("Local Node ID:", manager.node_id)

    # Connect to a server running on port 8765.
    # The server must be running before this test.
    success = await manager.add_peer(
        host="127.0.0.1",
        port=8765,
        node_id="demo-peer-1"
    )

    if success:
        print("\nPeer connected!")

        print("\nConnected Peers:")
        for peer in manager.get_connected_peers():
            print(peer)

        # Send a ping request using the server protocol.
        response = await manager.send_message(
            "demo-peer-1",
            {"operation": "ping"}
        )

        print("\nServer Response:", response)

    else:
        print("\nCould not connect. Check whether server.py is running.")

    print("\nTotal Peers:", manager.peer_count())
    print("Connected Peers:", manager.connected_peer_count())

    await manager.disconnect_all()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nPeer manager stopped.")
