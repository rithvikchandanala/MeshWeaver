
import json
import uuid
import time
from enum import Enum


class MessageType(Enum):
    """Types of messages supported by MeshWeaver."""

    PING = "ping"
    PONG = "pong"

    REGISTER_PEER = "register_peer"
    GET_PEERS = "get_peers"

    HEARTBEAT = "heartbeat"

    UPDATE_METRICS = "update_metrics"
    GET_METRICS = "get_metrics"

    SUBMIT_TASK = "submit_task"
    TASK_ACCEPTED = "task_accepted"
    TASK_COMPLETED = "task_completed"
    TASK_FAILED = "task_failed"

    GET_QUEUE_STATUS = "queue_status"

    PEER_JOINED = "peer_joined"
    PEER_LEFT = "peer_left"

    ERROR = "error"


class Message:
    """Represents a standard MeshWeaver network message."""

    PROTOCOL_VERSION = "1.0"

    def __init__(
        self,
        message_type,
        sender_id,
        payload=None,
        receiver_id=None,
        message_id=None,
        timestamp=None
    ):
        self.message_id = message_id or str(uuid.uuid4())
        self.message_type = self._get_message_type(message_type)
        self.sender_id = sender_id
        self.receiver_id = receiver_id
        self.payload = payload or {}
        self.timestamp = timestamp or time.time()
        self.protocol_version = self.PROTOCOL_VERSION

    @staticmethod
    def _get_message_type(message_type):
        """Convert a message type into a string."""

        if isinstance(message_type, MessageType):
            return message_type.value

        if isinstance(message_type, str) and message_type:
            return message_type

        raise ValueError("Invalid message type")

    def to_dict(self):
        """Convert the message into a dictionary."""

        return {
            "message_id": self.message_id,
            "message_type": self.message_type,
            "sender_id": self.sender_id,
            "receiver_id": self.receiver_id,
            "payload": self.payload,
            "timestamp": self.timestamp,
            "protocol_version": self.protocol_version
        }

    def to_json(self):
        """Convert the message into JSON format."""

        return json.dumps(self.to_dict())

    def to_bytes(self):
        """Convert the message into UTF-8 bytes."""

        return self.to_json().encode("utf-8")

    @classmethod
    def from_dict(cls, data):
        """Create a Message object from a dictionary."""

        required_fields = [
            "message_type",
            "sender_id",
            "payload"
        ]

        for field in required_fields:
            if field not in data:
                raise ValueError(f"Missing required field: {field}")

        if not isinstance(data["payload"], dict):
            raise ValueError("Message payload must be a dictionary")

        version = data.get("protocol_version", cls.PROTOCOL_VERSION)

        if version != cls.PROTOCOL_VERSION:
            raise ValueError(f"Unsupported protocol version: {version}")

        return cls(
            message_type=data["message_type"],
            sender_id=data["sender_id"],
            receiver_id=data.get("receiver_id"),
            payload=data["payload"],
            message_id=data.get("message_id"),
            timestamp=data.get("timestamp")
        )

    @classmethod
    def from_json(cls, json_data):
        """Create a Message object from a JSON string."""

        try:
            data = json.loads(json_data)
        except json.JSONDecodeError as error:
            raise ValueError("Invalid JSON message") from error

        if not isinstance(data, dict):
            raise ValueError("Message must be a JSON object")

        return cls.from_dict(data)

    @classmethod
    def from_bytes(cls, byte_data):
        """Create a Message object from UTF-8 bytes."""

        try:
            json_data = byte_data.decode("utf-8")
        except UnicodeDecodeError as error:
            raise ValueError("Message must use UTF-8 encoding") from error

        return cls.from_json(json_data)


class MessageFactory:
    """Creates commonly used MeshWeaver messages."""

    @staticmethod
    def create_ping(sender_id, receiver_id=None):
        return Message(
            MessageType.PING,
            sender_id,
            payload={"message": "Are you alive?"},
            receiver_id=receiver_id
        )

    @staticmethod
    def create_pong(sender_id, receiver_id=None):
        return Message(
            MessageType.PONG,
            sender_id,
            payload={"message": "PONG"},
            receiver_id=receiver_id
        )

    @staticmethod
    def create_heartbeat(sender_id, metrics=None):
        return Message(
            MessageType.HEARTBEAT,
            sender_id,
            payload={"metrics": metrics or {}}
        )

    @staticmethod
    def create_peer_registration(sender_id, host, port):
        return Message(
            MessageType.REGISTER_PEER,
            sender_id,
            payload={
                "host": host,
                "port": port
            }
        )

    @staticmethod
    def create_task(sender_id, task_type, task_payload):
        return Message(
            MessageType.SUBMIT_TASK,
            sender_id,
            payload={
                "task_type": task_type,
                "task_payload": task_payload
            }
        )

    @staticmethod
    def create_error(sender_id, error_message, receiver_id=None):
        return Message(
            MessageType.ERROR,
            sender_id,
            payload={"error": error_message},
            receiver_id=receiver_id
        )


def encode_message(message):
    """Encode a Message object for network transmission."""

    if not isinstance(message, Message):
        raise TypeError("Expected a Message object")

    return message.to_bytes() + b"\n"


def decode_message(data):
    """Decode a network message."""

    if isinstance(data, str):
        data = data.encode("utf-8")

    # Remove the newline used by TCP message framing.
    data = data.rstrip(b"\r\n")

    return Message.from_bytes(data)


def main():
    """Test the MeshWeaver communication protocol."""

    print("\n========== MESHWEAVER PROTOCOL TEST ==========")

    node_id = str(uuid.uuid4())

    # Create a ping message.
    message = MessageFactory.create_ping(
        sender_id=node_id,
        receiver_id="node-002"
    )

    print("\nOriginal Message:")
    print(message.to_dict())

    # Convert message to JSON.
    json_message = message.to_json()

    print("\nJSON Message:")
    print(json_message)

    # Convert JSON back into a Message object.
    decoded_message = Message.from_json(json_message)

    print("\nDecoded Message:")
    print(decoded_message.to_dict())

    # Test network encoding and decoding.
    encoded = encode_message(message)
    decoded = decode_message(encoded)

    print("\nNetwork Encoding Test:")
    print("Encoded successfully:", isinstance(encoded, bytes))
    print("Decoded message type:", decoded.message_type)

    print("\nProtocol test completed successfully!")


if __name__ == "__main__":
    main()
