
"""
MeshWeaver - Kademlia Routing Table

Manages known peers using Kademlia XOR distance.
Uses only Python standard library.
"""

import time
from dataclasses import dataclass, field
from typing import List, Optional


# Kademlia configuration
ID_BITS = 160
K_BUCKET_SIZE = 8


def is_valid_node_id(node_id: str) -> bool:
    """Check whether a node ID is a valid 160-bit hexadecimal ID."""
    if not isinstance(node_id, str) or len(node_id) != 40:
        return False

    try:
        int(node_id, 16)
        return True
    except ValueError:
        return False


def xor_distance(node_id1: str, node_id2: str) -> int:
    """Calculate XOR distance between two node IDs."""
    if not is_valid_node_id(node_id1):
        raise ValueError("Invalid first node ID")

    if not is_valid_node_id(node_id2):
        raise ValueError("Invalid second node ID")

    return int(node_id1, 16) ^ int(node_id2, 16)


def get_bucket_index(local_id: str, remote_id: str) -> int:
    """
    Find the Kademlia bucket index.

    Returns:
        0 to 159 for valid different node IDs.
        -1 if both IDs are identical.
    """
    distance = xor_distance(local_id, remote_id)

    if distance == 0:
        return -1

    return distance.bit_length() - 1


@dataclass
class NodeInfo:
    """Information about a peer in the network."""

    node_id: str
    host: str
    port: int
    last_seen: float = field(default_factory=time.time)

    def __post_init__(self):
        if not is_valid_node_id(self.node_id):
            raise ValueError("Node ID must be 40 hexadecimal characters")

        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("Host cannot be empty")

        if not isinstance(self.port, int) or isinstance(self.port, bool):
            raise ValueError("Port must be an integer")

        if not 1 <= self.port <= 65535:
            raise ValueError("Port must be between 1 and 65535")

    def update_last_seen(self):
        """Update the last-seen timestamp."""
        self.last_seen = time.time()

    def to_dict(self):
        """Convert node information into a dictionary."""
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "last_seen": self.last_seen
        }

    @classmethod
    def from_dict(cls, data):
        """Create NodeInfo from a dictionary."""
        return cls(
            node_id=data["node_id"],
            host=data["host"],
            port=data["port"],
            last_seen=data.get("last_seen", time.time())
        )


class KBucket:
    """
    Stores up to K_BUCKET_SIZE nodes.

    New nodes are added at the end.
    Existing nodes are moved to the end when they are seen again.
    """

    def __init__(self, k=K_BUCKET_SIZE):
        if not isinstance(k, int) or k < 1:
            raise ValueError("Bucket size must be a positive integer")

        self.k = k
        self.nodes: List[NodeInfo] = []

    def add_node(self, node: NodeInfo) -> bool:
        """Add or refresh a node in this bucket."""

        if not isinstance(node, NodeInfo):
            raise TypeError("Expected a NodeInfo object")

        # Refresh an existing node
        for existing in self.nodes:
            if existing.node_id == node.node_id:
                existing.host = node.host
                existing.port = node.port
                existing.update_last_seen()

                self.nodes.remove(existing)
                self.nodes.append(existing)
                return True

        # Do not exceed bucket capacity
        if len(self.nodes) >= self.k:
            return False

        node.update_last_seen()
        self.nodes.append(node)
        return True

    def remove_node(self, node_id: str) -> bool:
        """Remove a node using its ID."""

        for node in self.nodes:
            if node.node_id == node_id:
                self.nodes.remove(node)
                return True

        return False

    def get_nodes(self) -> List[NodeInfo]:
        """Return all nodes in the bucket."""
        return list(self.nodes)

    def get_node(self, node_id: str) -> Optional[NodeInfo]:
        """Find a node by its ID."""

        for node in self.nodes:
            if node.node_id == node_id:
                return node

        return None

    def is_full(self) -> bool:
        """Check whether the bucket is full."""
        return len(self.nodes) >= self.k

    def size(self) -> int:
        """Return the number of nodes."""
        return len(self.nodes)

    def clear(self):
        """Remove all nodes from the bucket."""
        self.nodes.clear()


class RoutingTable:
    """
    Kademlia routing table.

    Maintains 160 K-buckets based on XOR distance
    from the local node ID.
    """

    def __init__(self, local_node_id: str, k=K_BUCKET_SIZE):
        if not is_valid_node_id(local_node_id):
            raise ValueError("Invalid local node ID")

        self.local_node_id = local_node_id
        self.k = k

        self.buckets = [
            KBucket(k)
            for _ in range(ID_BITS)
        ]

    def add_node(self, node: NodeInfo) -> bool:
        """Add a peer to the correct Kademlia bucket."""

        if not isinstance(node, NodeInfo):
            raise TypeError("Expected a NodeInfo object")

        # Never add the local node
        if node.node_id == self.local_node_id:
            return False

        index = get_bucket_index(
            self.local_node_id,
            node.node_id
        )

        if index < 0:
            return False

        return self.buckets[index].add_node(node)

    def remove_node(self, node_id: str) -> bool:
        """Remove a peer from its bucket."""

        if not is_valid_node_id(node_id):
            return False

        if node_id == self.local_node_id:
            return False

        index = get_bucket_index(
            self.local_node_id,
            node_id
        )

        if index < 0:
            return False

        return self.buckets[index].remove_node(node_id)

    def get_node(self, node_id: str) -> Optional[NodeInfo]:
        """Find a peer by its node ID."""

        if not is_valid_node_id(node_id):
            return None

        if node_id == self.local_node_id:
            return None

        index = get_bucket_index(
            self.local_node_id,
            node_id
        )

        if index < 0:
            return None

        return self.buckets[index].get_node(node_id)

    def get_all_nodes(self) -> List[NodeInfo]:
        """Return all known peers."""

        result = []

        for bucket in self.buckets:
            result.extend(bucket.get_nodes())

        return result

    def find_closest_nodes(
        self,
        target_id: str,
        count=None
    ) -> List[NodeInfo]:
        """
        Find the closest known peers to a target ID
        using XOR distance.
        """

        if not is_valid_node_id(target_id):
            raise ValueError("Invalid target node ID")

        if count is None:
            count = self.k

        if not isinstance(count, int) or count < 0:
            raise ValueError("Count must be a non-negative integer")

        nodes = self.get_all_nodes()

        nodes.sort(
            key=lambda node: xor_distance(
                node.node_id,
                target_id
            )
        )

        return nodes[:count]

    def get_bucket(self, index: int) -> Optional[KBucket]:
        """Get a bucket using its index."""

        if not isinstance(index, int) or not 0 <= index < ID_BITS:
            return None

        return self.buckets[index]

    def get_bucket_sizes(self) -> List[int]:
        """Return the number of nodes in each bucket."""

        return [
            bucket.size()
            for bucket in self.buckets
        ]

    def get_node_count(self) -> int:
        """Return the total number of known peers."""

        return sum(
            bucket.size()
            for bucket in self.buckets
        )

    def clear(self):
        """Clear all routing table buckets."""

        for bucket in self.buckets:
            bucket.clear()

    def __len__(self):
        return self.get_node_count()

    def __repr__(self):
        return (
            f"RoutingTable("
            f"local_node_id={self.local_node_id}, "
            f"nodes={self.get_node_count()})"
        )


# Simple standalone test
if __name__ == "__main__":

    local_id = "0000000000000000000000000000000000000001"

    peer1 = NodeInfo(
        node_id="0000000000000000000000000000000000000002",
        host="127.0.0.1",
        port=9001
    )

    peer2 = NodeInfo(
        node_id="0000000000000000000000000000000000000003",
        host="127.0.0.1",
        port=9002
    )

    routing_table = RoutingTable(local_id)

    print("\n===== MeshWeaver Routing Table Test =====")

    print("Adding peer 1:", routing_table.add_node(peer1))
    print("Adding peer 2:", routing_table.add_node(peer2))

    print("\nTotal peers:", routing_table.get_node_count())

    print("\nKnown peers:")

    for peer in routing_table.get_all_nodes():
        print(peer.to_dict())

    target_id = "0000000000000000000000000000000000000002"

    print("\nClosest peers:")

    for peer in routing_table.find_closest_nodes(target_id):
        print(peer.node_id, peer.host, peer.port)

    print("\nRemoving peer 1:")
    print(routing_table.remove_node(peer1.node_id))

    print("\nRemaining peers:", routing_table.get_node_count())
