
"""
MeshWeaver - Kademlia Distributed Hash Table
Python standard library only.

Features:
- 160-bit node IDs
- XOR-distance routing
- 160 K-buckets
- UDP RPC communication
- Bootstrap and peer discovery
- Iterative FIND_NODE
- Distributed STORE and FIND_VALUE
"""

import asyncio
import hashlib
import json
import logging
import secrets
import time
import uuid

from discovery.routing_table import (
    NodeInfo,
    RoutingTable,
    is_valid_node_id,
    xor_distance,
)

ID_BITS = 160
BUCKET_SIZE = 8
ALPHA = 3
RPC_TIMEOUT = 3.0
MAX_DATAGRAM_SIZE = 60000


def generate_node_id():
    return secrets.token_hex(20)


def generate_key_id(key):
    return hashlib.sha1(str(key).encode("utf-8")).hexdigest()


class KademliaProtocol(asyncio.DatagramProtocol):
    def __init__(self, node):
        self.node = node

    def connection_made(self, transport):
        self.node.transport = transport
        self.node.logger.info(
            "Kademlia UDP listening on %s:%s",
            self.node.host,
            self.node.port,
        )

    def datagram_received(self, data, address):
        asyncio.create_task(
            self.node.handle_datagram(data, address)
        )

    def error_received(self, error):
        self.node.logger.warning("UDP error: %s", error)

    def connection_lost(self, error):
        self.node.logger.info("Kademlia UDP transport closed")


class KademliaNode:
    def __init__(
        self,
        host="127.0.0.1",
        port=10000,
        node_id=None,
    ):
        self.host = host
        self.port = int(port)

        self.node_id = node_id or generate_node_id()

        if not is_valid_node_id(self.node_id):
            raise ValueError(
                "Kademlia node ID must contain 40 hexadecimal characters"
            )

        if not 1 <= self.port <= 65535:
            raise ValueError("Invalid UDP port")

        self.routing_table = RoutingTable(self.node_id)

        self.storage = {}
        self.pending_requests = {}
        self.transport = None

        self.logger = logging.getLogger("MeshWeaver.Kademlia")

    # --------------------------------------------------
    # NODE LIFECYCLE
    # --------------------------------------------------

    async def start(self):
        if self.transport is not None:
            return

        loop = asyncio.get_running_loop()

        await loop.create_datagram_endpoint(
            lambda: KademliaProtocol(self),
            local_addr=(self.host, self.port),
        )

    async def stop(self):
        if self.transport is not None:
            self.transport.close()
            self.transport = None

        for future in list(self.pending_requests.values()):
            if not future.done():
                future.cancel()

        self.pending_requests.clear()

    # --------------------------------------------------
    # PEER INFORMATION
    # --------------------------------------------------

    def get_self_info(self):
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
        }

    def _add_peer(self, peer, source_address=None):
        if not isinstance(peer, dict):
            return False

        try:
            node_id = peer["node_id"]
            host = peer.get("host")
            port = peer.get("port")

            if source_address is not None:
                host, port = source_address

            if not is_valid_node_id(node_id):
                return False

            if not isinstance(host, str) or not host:
                return False

            port = int(port)

            if not 1 <= port <= 65535:
                return False

            info = NodeInfo(
                node_id=node_id,
                host=host,
                port=port,
            )

            return self.routing_table.add_node(info)

        except (KeyError, TypeError, ValueError):
            return False

    def get_nodes(self):
        return [
            node.to_dict()
            for node in self.routing_table.get_all_nodes()
        ]

    def get_node_count(self):
        return self.routing_table.get_node_count()

    # --------------------------------------------------
    # UDP MESSAGE SENDING
    # --------------------------------------------------

    def send_datagram(self, message, address):
        if self.transport is None:
            raise RuntimeError("Kademlia node is not running")

        data = json.dumps(message).encode("utf-8")

        if len(data) > MAX_DATAGRAM_SIZE:
            raise ValueError("Kademlia message is too large")

        self.transport.sendto(data, address)

    # --------------------------------------------------
    # RECEIVE UDP MESSAGE
    # --------------------------------------------------

    async def handle_datagram(self, data, address):
        try:
            if len(data) > MAX_DATAGRAM_SIZE:
                return

            message = json.loads(data.decode("utf-8"))

            if not isinstance(message, dict):
                return

            message_type = message.get("type")

            # Handle RPC response
            if message_type == "response":
                request_id = message.get("request_id")
                future = self.pending_requests.get(request_id)

                if future is not None and not future.done():
                    sender = message.get("sender")

                    if isinstance(sender, dict):
                        self._add_peer(sender, address)

                    future.set_result(message.get("result", {}))

                return

            # Handle RPC request
            if message_type != "request":
                return

            request_id = message.get("request_id")
            sender = message.get("sender")
            operation = message.get("operation")
            payload = message.get("payload", {})

            if not isinstance(request_id, str):
                return

            if not isinstance(sender, dict):
                return

            if not isinstance(payload, dict):
                return

            sender_id = sender.get("node_id")

            if not is_valid_node_id(sender_id):
                return

            if sender_id == self.node_id:
                return

            self._add_peer(sender, address)

            result = await self.process_request(
                operation,
                payload,
            )

            response = {
                "type": "response",
                "request_id": request_id,
                "sender": self.get_self_info(),
                "result": result,
            }

            self.send_datagram(response, address)

        except (
            json.JSONDecodeError,
            UnicodeDecodeError,
            TypeError,
            ValueError,
            OSError,
            RuntimeError,
        ) as error:
            self.logger.warning("Invalid UDP message: %s", error)

    # --------------------------------------------------
    # PROCESS DHT REQUESTS
    # --------------------------------------------------

    async def process_request(self, operation, payload):
        if operation == "PING":
            return {"status": "PONG"}

        if operation == "FIND_NODE":
            target_id = payload.get("target_id")

            if not is_valid_node_id(target_id):
                return {"error": "Invalid target ID"}

            nodes = self.routing_table.find_closest_nodes(
                target_id,
                BUCKET_SIZE,
            )

            return {
                "nodes": [node.to_dict() for node in nodes]
            }

        if operation == "STORE":
            key = payload.get("key")
            value = payload.get("value")

            if not isinstance(key, str) or not key:
                return {"error": "Invalid key"}

            try:
                json.dumps(value)
            except (TypeError, ValueError):
                return {"error": "Value must be JSON serializable"}

            self.storage[key] = {
                "value": value,
                "stored_at": time.time(),
            }

            return {"status": "STORED"}

        if operation == "FIND_VALUE":
            key = payload.get("key")

            if not isinstance(key, str) or not key:
                return {"error": "Invalid key"}

            if key in self.storage:
                return {
                    "found": True,
                    "value": self.storage[key]["value"],
                }

            closest = self.routing_table.find_closest_nodes(
                generate_key_id(key),
                BUCKET_SIZE,
            )

            return {
                "found": False,
                "nodes": [node.to_dict() for node in closest],
            }

        return {"error": "Unknown operation"}

    # --------------------------------------------------
    # RPC
    # --------------------------------------------------

    async def rpc(self, peer, operation, payload=None):
        if self.transport is None:
            return None

        if not isinstance(peer, dict):
            return None

        host = peer.get("host")
        port = peer.get("port")
        peer_id = peer.get("node_id")

        if not isinstance(host, str) or not host:
            return None

        try:
            port = int(port)
        except (TypeError, ValueError):
            return None

        if not 1 <= port <= 65535:
            return None

        request_id = str(uuid.uuid4())
        future = asyncio.get_running_loop().create_future()

        self.pending_requests[request_id] = future

        request = {
            "type": "request",
            "request_id": request_id,
            "sender": self.get_self_info(),
            "operation": operation,
            "payload": payload or {},
        }

        try:
            self.send_datagram(request, (host, port))

            return await asyncio.wait_for(
                future,
                timeout=RPC_TIMEOUT,
            )

        except asyncio.TimeoutError:
            self.logger.warning(
                "DHT peer timeout: %s:%s",
                host,
                port,
            )

            if is_valid_node_id(peer_id):
                self.routing_table.remove_node(peer_id)

            return None

        except (OSError, RuntimeError, ValueError) as error:
            self.logger.warning("DHT RPC failed: %s", error)
            return None

        finally:
            self.pending_requests.pop(request_id, None)

    # --------------------------------------------------
    # BOOTSTRAP
    # --------------------------------------------------

    async def bootstrap(self, host, port):
        if self.transport is None:
            raise RuntimeError("Start Kademlia before bootstrapping")

        bootstrap_peer = {
            "host": host,
            "port": int(port),
        }

        response = await self.rpc(bootstrap_peer, "PING")

        if not response or response.get("status") != "PONG":
            self.logger.error(
                "Could not bootstrap from %s:%s",
                host,
                port,
            )
            return False

        self.logger.info(
            "Bootstrap successful: %s:%s",
            host,
            port,
        )

        # The PING response has already added the remote peer.
        # Never assume the routing table has an entry without checking.
        await self.find_node(self.node_id)

        return True

    # --------------------------------------------------
    # ITERATIVE FIND_NODE
    # --------------------------------------------------

    async def find_node(self, target_id):
        if not is_valid_node_id(target_id):
            raise ValueError("Invalid target node ID")

        known = {
            node.node_id: node.to_dict()
            for node in self.routing_table.find_closest_nodes(
                target_id,
                BUCKET_SIZE,
            )
        }

        queried = set()

        while True:
            candidates = [
                peer for peer in known.values()
                if peer["node_id"] not in queried
            ]

            candidates.sort(
                key=lambda peer: xor_distance(
                    peer["node_id"],
                    target_id,
                )
            )

            batch = candidates[:ALPHA]

            if not batch:
                break

            for peer in batch:
                queried.add(peer["node_id"])

            results = await asyncio.gather(
                *[
                    self.rpc(
                        peer,
                        "FIND_NODE",
                        {"target_id": target_id},
                    )
                    for peer in batch
                ],
                return_exceptions=True,
            )

            for result in results:
                if not isinstance(result, dict):
                    continue

                for peer in result.get("nodes", []):
                    if not isinstance(peer, dict):
                        continue

                    peer_id = peer.get("node_id")

                    if not is_valid_node_id(peer_id):
                        continue

                    if peer_id == self.node_id:
                        continue

                    if self._add_peer(peer):
                        known[peer_id] = peer
                    elif self.routing_table.get_node(peer_id):
                        known[peer_id] = peer

        closest = sorted(
            known.values(),
            key=lambda peer: xor_distance(
                peer["node_id"],
                target_id,
            ),
        )

        return closest[:BUCKET_SIZE]

    # --------------------------------------------------
    # STORE VALUE
    # --------------------------------------------------

    async def store(self, key, value):
        if not isinstance(key, str) or not key:
            raise ValueError("Key must be a non-empty string")

        try:
            json.dumps(value)
        except (TypeError, ValueError) as error:
            raise ValueError(
                "Value must be JSON serializable"
            ) from error

        # Always retain a local copy.
        self.storage[key] = {
            "value": value,
            "stored_at": time.time(),
        }

        if self.transport is None:
            return True

        key_id = generate_key_id(key)
        peers = await self.find_node(key_id)

        if not peers:
            return True

        results = await asyncio.gather(
            *[
                self.rpc(
                    peer,
                    "STORE",
                    {"key": key, "value": value},
                )
                for peer in peers
            ],
            return_exceptions=True,
        )

        # Local storage succeeded; remote replication is best effort.
        return True

    # --------------------------------------------------
    # FIND VALUE
    # --------------------------------------------------

    async def find_value(self, key):
        if not isinstance(key, str) or not key:
            raise ValueError("Key must be a non-empty string")

        if key in self.storage:
            return self.storage[key]["value"]

        if self.transport is None:
            return None

        key_id = generate_key_id(key)

        known = {
            node.node_id: node.to_dict()
            for node in self.routing_table.find_closest_nodes(
                key_id,
                BUCKET_SIZE,
            )
        }

        queried = set()

        while True:
            candidates = [
                peer for peer in known.values()
                if peer["node_id"] not in queried
            ]

            candidates.sort(
                key=lambda peer: xor_distance(
                    peer["node_id"],
                    key_id,
                )
            )

            batch = candidates[:ALPHA]

            if not batch:
                break

            for peer in batch:
                queried.add(peer["node_id"])

            results = await asyncio.gather(
                *[
                    self.rpc(
                        peer,
                        "FIND_VALUE",
                        {"key": key},
                    )
                    for peer in batch
                ],
                return_exceptions=True,
            )

            for result in results:
                if not isinstance(result, dict):
                    continue

                if result.get("found"):
                    value = result.get("value")

                    self.storage[key] = {
                        "value": value,
                        "stored_at": time.time(),
                    }

                    return value

                for peer in result.get("nodes", []):
                    if not isinstance(peer, dict):
                        continue

                    peer_id = peer.get("node_id")

                    if (
                        is_valid_node_id(peer_id)
                        and peer_id != self.node_id
                    ):
                        if self._add_peer(peer):
                            known[peer_id] = peer
                        elif self.routing_table.get_node(peer_id):
                            known[peer_id] = peer

        return None


# --------------------------------------------------
# STANDALONE TEST
# --------------------------------------------------

async def main():
    logging.basicConfig(level=logging.INFO)

    node = KademliaNode(
        host="127.0.0.1",
        port=10000,
    )

    await node.start()

    print("Kademlia node is running")
    print("Node ID:", node.node_id)
    print("UDP port:", node.port)

    try:
        await asyncio.Event().wait()
    finally:
        await node.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nKademlia stopped.")
