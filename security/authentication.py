
"""
MeshWeaver - Node Authentication Module

Provides:
1. Shared-secret authentication
2. HMAC-SHA256 message signing
3. Message signature verification
4. Timestamp validation
5. Secure token generation

Uses Python standard library only.
"""

import hashlib
import hmac
import json
import secrets
import time
import logging
from typing import Any, Dict, Optional


# -------------------------------------------------
# Logging Configuration
# -------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger("MeshWeaver.Authentication")


# -------------------------------------------------
# Custom Authentication Exception
# -------------------------------------------------

class AuthenticationError(Exception):
    """Raised when node authentication fails."""
    pass


# -------------------------------------------------
# Authentication Manager
# -------------------------------------------------

class AuthenticationManager:
    """
    Authenticates MeshWeaver nodes using a shared secret.

    All nodes participating in the same demo network
    must be configured with the same secret.
    """

    def __init__(
        self,
        shared_secret: str,
        allowed_clock_skew: int = 60
    ):
        if not isinstance(shared_secret, str) or len(shared_secret) < 16:
            raise ValueError(
                "Shared secret must be a string of at least 16 characters."
            )

        if allowed_clock_skew < 0:
            raise ValueError("Clock skew cannot be negative.")

        self.shared_secret = shared_secret.encode("utf-8")
        self.allowed_clock_skew = allowed_clock_skew

        self.authenticated_nodes = set()

        logger.info("Authentication manager initialized.")

    # -------------------------------------------------
    # Generate Message Signature
    # -------------------------------------------------

    def generate_signature(
        self,
        message: Dict[str, Any]
    ) -> str:
        """
        Generate an HMAC-SHA256 signature for a message.
        """

        if not isinstance(message, dict):
            raise ValueError("Message must be a dictionary.")

        message_data = json.dumps(
            message,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False
        ).encode("utf-8")

        signature = hmac.new(
            self.shared_secret,
            message_data,
            hashlib.sha256
        ).hexdigest()

        return signature

    # -------------------------------------------------
    # Sign Message
    # -------------------------------------------------

    def sign_message(
        self,
        message: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Add timestamp and HMAC signature to a message.
        """

        if not isinstance(message, dict):
            raise ValueError("Message must be a dictionary.")

        signed_message = dict(message)

        # Remove an old signature before signing.
        signed_message.pop("signature", None)

        signed_message["timestamp"] = time.time()

        signature = self.generate_signature(signed_message)

        signed_message["signature"] = signature

        return signed_message

    # -------------------------------------------------
    # Verify Message Signature
    # -------------------------------------------------

    def verify_signature(
        self,
        signed_message: Dict[str, Any]
    ) -> bool:
        """
        Verify the HMAC signature of a received message.
        """

        try:
            if not isinstance(signed_message, dict):
                return False

            received_signature = signed_message.get("signature")

            if not isinstance(received_signature, str):
                return False

            message = dict(signed_message)
            message.pop("signature", None)

            expected_signature = self.generate_signature(message)

            return hmac.compare_digest(
                received_signature,
                expected_signature
            )

        except (TypeError, ValueError, UnicodeError):
            logger.warning("Signature verification failed.")
            return False

    # -------------------------------------------------
    # Verify Message Timestamp
    # -------------------------------------------------

    def verify_timestamp(
        self,
        signed_message: Dict[str, Any]
    ) -> bool:
        """
        Reject messages with timestamps outside the
        configured clock-skew window.
        """

        timestamp = signed_message.get("timestamp")

        if isinstance(timestamp, bool) or not isinstance(
            timestamp, (int, float)
        ):
            return False

        current_time = time.time()

        difference = abs(current_time - timestamp)

        return difference <= self.allowed_clock_skew

    # -------------------------------------------------
    # Authenticate Node
    # -------------------------------------------------

    def authenticate_node(
        self,
        node_id: str,
        signed_message: Dict[str, Any]
    ) -> bool:
        """
        Authenticate a node using its signed message.
        """

        if not isinstance(node_id, str) or not node_id.strip():
            logger.warning("Invalid node ID.")
            return False

        if not self.verify_timestamp(signed_message):
            logger.warning(
                "Authentication rejected: invalid timestamp."
            )
            return False

        if not self.verify_signature(signed_message):
            logger.warning(
                "Authentication rejected for node %s: invalid signature.",
                node_id
            )
            return False

        message_node_id = signed_message.get("node_id")

        if message_node_id != node_id:
            logger.warning("Node ID mismatch.")
            return False

        self.authenticated_nodes.add(node_id)

        logger.info("Node authenticated: %s", node_id)

        return True

    # -------------------------------------------------
    # Check Authentication Status
    # -------------------------------------------------

    def is_authenticated(self, node_id: str) -> bool:
        """Check whether a node has authenticated."""

        return node_id in self.authenticated_nodes

    # -------------------------------------------------
    # Remove Authenticated Node
    # -------------------------------------------------

    def remove_node(self, node_id: str) -> bool:
        """Remove a node from the authenticated-node set."""

        if node_id in self.authenticated_nodes:
            self.authenticated_nodes.remove(node_id)
            logger.info("Node removed: %s", node_id)
            return True

        return False

    # -------------------------------------------------
    # Get Authenticated Nodes
    # -------------------------------------------------

    def get_authenticated_nodes(self) -> list:
        """Return all authenticated node IDs."""

        return sorted(self.authenticated_nodes)

    # -------------------------------------------------
    # Generate Secure Token
    # -------------------------------------------------

    @staticmethod
    def generate_token(length: int = 32) -> str:
        """
        Generate a cryptographically secure random token.

        Length is measured in bytes before hex encoding.
        """

        if length < 16:
            raise ValueError("Token length must be at least 16 bytes.")

        return secrets.token_hex(length)

    # -------------------------------------------------
    # Clear Authentication Data
    # -------------------------------------------------

    def clear(self):
        """Remove all authenticated nodes."""

        self.authenticated_nodes.clear()
        logger.info("Authentication records cleared.")


# -------------------------------------------------
# Demo / Testing
# -------------------------------------------------

def main():

    print("\n===================================")
    print(" MeshWeaver Authentication Demo")
    print("===================================\n")

    # Use the same secret on every trusted demo node.
    # Do not commit real secrets to Git.
    shared_secret = AuthenticationManager.generate_token()

    auth_manager = AuthenticationManager(shared_secret)

    node_id = "meshweaver-node-1"

    # Create a message.
    message = {
        "node_id": node_id,
        "operation": "register_peer",
        "host": "127.0.0.1",
        "port": 8765
    }

    # Sign the message.
    signed_message = auth_manager.sign_message(message)

    print("Original Message:")
    print(message)

    print("\nSigned Message:")
    print(json.dumps(signed_message, indent=4))

    # Authenticate the node.
    result = auth_manager.authenticate_node(
        node_id,
        signed_message
    )

    print("\nAuthentication Result:", result)

    # Check node status.
    print(
        "Is Node Authenticated:",
        auth_manager.is_authenticated(node_id)
    )

    # Show authenticated nodes.
    print(
        "Authenticated Nodes:",
        auth_manager.get_authenticated_nodes()
    )

    # Test modified message.
    modified_message = dict(signed_message)
    modified_message["operation"] = "delete_task"

    print(
        "\nModified Message Verification:",
        auth_manager.verify_signature(modified_message)
    )

    # Remove node.
    auth_manager.remove_node(node_id)

    print(
        "After Removal:",
        auth_manager.is_authenticated(node_id)
    )

    print("\nAuthentication Demo Completed.")


if __name__ == "__main__":
    main()
