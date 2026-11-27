
"""
MeshWeaver - Task Serializer
----------------------------
Handles task creation, validation, JSON serialization,
deserialization, status updates, and SHA-256 checksums.

Uses only Python standard-library modules.
"""

import json
import uuid
import hashlib
import hmac
import time
from datetime import datetime, timezone


class SerializationError(Exception):
    """Raised when task serialization fails."""
    pass


class DeserializationError(Exception):
    """Raised when task deserialization fails."""
    pass


class TaskValidationError(Exception):
    """Raised when task data is invalid."""
    pass


class TaskSerializer:
    """Serializes and deserializes MeshWeaver tasks."""

    FORMAT = "MESHWEAVER_TASK"
    VERSION = "1.0"

    MAX_TASK_SIZE = 1024 * 1024  # 1 MB
    VALID_STATUSES = {
        "pending",
        "queued",
        "running",
        "completed",
        "failed",
        "cancelled"
    }

    def create_task(
        self,
        task_type,
        payload,
        sender_id="local",
        priority=5,
        timeout=30
    ):
        """Create a new task dictionary."""

        task = {
            "task_id": str(uuid.uuid4()),
            "task_type": task_type,
            "payload": payload,
            "sender_id": sender_id,
            "priority": priority,
            "timeout": timeout,
            "status": "pending",
            "created_at": time.time(),
            "updated_at": time.time()
        }

        self.validate_task(task)
        return task

    def validate_task(self, task):
        """Validate task structure and field values."""

        if not isinstance(task, dict):
            raise TaskValidationError(
                "Task must be a dictionary."
            )

        required_fields = [
            "task_id",
            "task_type",
            "payload",
            "sender_id",
            "priority",
            "timeout",
            "status"
        ]

        for field in required_fields:
            if field not in task:
                raise TaskValidationError(
                    f"Missing required field: {field}"
                )

        if not isinstance(task["task_id"], str):
            raise TaskValidationError(
                "task_id must be a string."
            )

        try:
            uuid.UUID(task["task_id"])
        except (ValueError, AttributeError):
            raise TaskValidationError(
                "task_id must be a valid UUID."
            )

        if not isinstance(task["task_type"], str):
            raise TaskValidationError(
                "task_type must be a string."
            )

        if not task["task_type"].strip():
            raise TaskValidationError(
                "task_type cannot be empty."
            )

        if not isinstance(task["payload"], dict):
            raise TaskValidationError(
                "payload must be a dictionary."
            )

        if not isinstance(task["sender_id"], str):
            raise TaskValidationError(
                "sender_id must be a string."
            )

        priority = task["priority"]

        if (
            isinstance(priority, bool)
            or not isinstance(priority, int)
            or not 1 <= priority <= 10
        ):
            raise TaskValidationError(
                "Priority must be an integer between 1 and 10."
            )

        timeout = task["timeout"]

        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or timeout <= 0
        ):
            raise TaskValidationError(
                "Timeout must be a positive number."
            )

        if task["status"] not in self.VALID_STATUSES:
            raise TaskValidationError(
                "Invalid task status."
            )

        for field in ("created_at", "updated_at"):
            if field in task:
                value = task[field]

                if (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or value < 0
                ):
                    raise TaskValidationError(
                        f"{field} must be a non-negative timestamp."
                    )

        try:
            encoded = json.dumps(
                task,
                allow_nan=False
            ).encode("utf-8")
        except (TypeError, ValueError) as error:
            raise TaskValidationError(
                f"Task contains unsupported JSON data: {error}"
            )

        if len(encoded) > self.MAX_TASK_SIZE:
            raise TaskValidationError(
                "Task exceeds the maximum allowed size."
            )

        return True

    def serialize(self, task):
        """Convert a task dictionary into a JSON string."""

        try:
            self.validate_task(task)

            envelope = {
                "format": self.FORMAT,
                "version": self.VERSION,
                "task": task
            }

            serialized = json.dumps(
                envelope,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False
            )

            if len(serialized.encode("utf-8")) > self.MAX_TASK_SIZE:
                raise SerializationError(
                    "Serialized task exceeds maximum size."
                )

            return serialized

        except TaskValidationError:
            raise

        except (TypeError, ValueError) as error:
            raise SerializationError(
                f"Could not serialize task: {error}"
            ) from error

    def deserialize(self, serialized_data):
        """Convert JSON text or bytes back into a task."""

        if isinstance(serialized_data, bytes):
            try:
                serialized_data = serialized_data.decode("utf-8")
            except UnicodeDecodeError as error:
                raise DeserializationError(
                    "Input is not valid UTF-8."
                ) from error

        if not isinstance(serialized_data, str):
            raise DeserializationError(
                "Serialized data must be a string or bytes."
            )

        if len(serialized_data.encode("utf-8")) > self.MAX_TASK_SIZE:
            raise DeserializationError(
                "Serialized data exceeds maximum size."
            )

        try:
            envelope = json.loads(serialized_data)

        except (json.JSONDecodeError, ValueError) as error:
            raise DeserializationError(
                f"Invalid JSON data: {error}"
            ) from error

        if not isinstance(envelope, dict):
            raise DeserializationError(
                "Invalid message format."
            )

        if envelope.get("format") != self.FORMAT:
            raise DeserializationError(
                "Unknown serialization format."
            )

        if envelope.get("version") != self.VERSION:
            raise DeserializationError(
                "Unsupported serialization version."
            )

        task = envelope.get("task")

        try:
            self.validate_task(task)
        except TaskValidationError as error:
            raise DeserializationError(
                f"Invalid task data: {error}"
            ) from error

        return task

    def update_status(self, task, status):
        """Update a task's status and timestamp."""

        if status not in self.VALID_STATUSES:
            raise TaskValidationError(
                f"Invalid status: {status}"
            )

        if not isinstance(task, dict):
            raise TaskValidationError(
                "Task must be a dictionary."
            )

        task["status"] = status
        task["updated_at"] = time.time()

        self.validate_task(task)
        return task

    def create_result(
        self,
        task_id,
        status,
        result=None,
        error=None
    ):
        """Create a standard task result dictionary."""

        if status not in {"completed", "failed", "cancelled"}:
            raise TaskValidationError(
                "Result status must be completed, failed, or cancelled."
            )

        return {
            "task_id": task_id,
            "status": status,
            "result": result,
            "error": error,
            "completed_at": time.time()
        }

    def generate_checksum(self, data):
        """Generate SHA-256 checksum for a task or string."""

        try:
            if isinstance(data, dict):
                content = json.dumps(
                    data,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False
                ).encode("utf-8")

            elif isinstance(data, str):
                content = data.encode("utf-8")

            elif isinstance(data, bytes):
                content = data

            else:
                raise TypeError(
                    "Checksum input must be a dictionary, string, or bytes."
                )

            return hashlib.sha256(content).hexdigest()

        except (TypeError, ValueError) as error:
            raise SerializationError(
                f"Could not generate checksum: {error}"
            ) from error

    def verify_checksum(self, data, checksum):
        """Verify a SHA-256 checksum safely."""

        if not isinstance(checksum, str):
            return False

        expected_checksum = self.generate_checksum(data)

        return hmac.compare_digest(
            expected_checksum,
            checksum
        )

    def get_task_summary(self, task):
        """Return a short summary of a task."""

        self.validate_task(task)

        return {
            "task_id": task["task_id"],
            "task_type": task["task_type"],
            "sender_id": task["sender_id"],
            "priority": task["priority"],
            "status": task["status"],
            "created_at": datetime.fromtimestamp(
                task["created_at"],
                tz=timezone.utc
            ).isoformat()
        }


# -------------------------------------------------
# Standalone testing
# -------------------------------------------------

def main():
    serializer = TaskSerializer()

    print("\n===== MeshWeaver Serializer Test =====")

    # Create a task
    task = serializer.create_task(
        task_type="addition",
        payload={
            "a": 10,
            "b": 20
        },
        sender_id="node_001",
        priority=5,
        timeout=30
    )

    print("\n1. Original Task:")
    print(json.dumps(task, indent=4))

    # Serialize
    serialized = serializer.serialize(task)

    print("\n2. Serialized Task:")
    print(serialized)

    # Generate checksum
    checksum = serializer.generate_checksum(serialized)

    print("\n3. SHA-256 Checksum:")
    print(checksum)

    # Verify checksum
    valid = serializer.verify_checksum(
        serialized,
        checksum
    )

    print("\n4. Checksum Valid:")
    print(valid)

    # Deserialize
    restored_task = serializer.deserialize(serialized)

    print("\n5. Deserialized Task:")
    print(json.dumps(restored_task, indent=4))

    # Update status
    serializer.update_status(
        restored_task,
        "completed"
    )

    print("\n6. Updated Task Status:")
    print(restored_task["status"])

    # Create result
    result = serializer.create_result(
        task_id=restored_task["task_id"],
        status="completed",
        result=30
    )

    print("\n7. Task Result:")
    print(json.dumps(result, indent=4))

    # Task summary
    summary = serializer.get_task_summary(restored_task)

    print("\n8. Task Summary:")
    print(json.dumps(summary, indent=4))

    print("\n===== Serializer Test Completed =====")


if __name__ == "__main__":
    main()
