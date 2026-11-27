
"""
MeshWeaver - Application Logging Module

Centralized logging for the MeshWeaver project.
Uses Python standard-library modules only.
"""

import logging
from pathlib import Path
from logging.handlers import RotatingFileHandler


# ==========================================
# PATH CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

LOG_DIR = BASE_DIR / "logs"
LOG_FILE = LOG_DIR / "meshweaver.log"

# Create log directory if it does not exist
LOG_DIR.mkdir(parents=True, exist_ok=True)


# ==========================================
# LOG FORMAT
# ==========================================

LOG_FORMAT = (
    "%(asctime)s - "
    "%(name)s - "
    "%(levelname)s - "
    "%(message)s"
)

DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


# ==========================================
# LOGGER CONFIGURATION
# ==========================================

def setup_logger(
    name="MeshWeaver",
    level=logging.DEBUG
):
    """
    Create and configure a logger.

    Args:
        name: Logger name.
        level: Logging level.

    Returns:
        Configured logger object.
    """

    logger = logging.getLogger(name)

    logger.setLevel(level)
    logger.propagate = False

    # Avoid duplicate handlers
    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        LOG_FORMAT,
        datefmt=DATE_FORMAT
    )

    # --------------------------------------
    # File Handler with log rotation
    # --------------------------------------

    file_handler = RotatingFileHandler(
        LOG_FILE,
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8"
    )

    file_handler.setLevel(logging.DEBUG)
    file_handler.setFormatter(formatter)

    # --------------------------------------
    # Console Handler
    # --------------------------------------

    console_handler = logging.StreamHandler()

    console_handler.setLevel(logging.INFO)
    console_handler.setFormatter(formatter)

    # Attach handlers
    logger.addHandler(file_handler)
    logger.addHandler(console_handler)

    return logger


# ==========================================
# MAIN LOGGER
# ==========================================

logger = setup_logger()


# ==========================================
# APPLICATION LOG FUNCTIONS
# ==========================================

def log_info(message):
    """Record normal application activity."""
    logger.info(message)


def log_warning(message):
    """Record warning messages."""
    logger.warning(message)


def log_error(message):
    """Record error messages."""
    logger.error(message)


def log_debug(message):
    """Record debugging information."""
    logger.debug(message)


def log_exception(message):
    """Record an error with exception details."""
    logger.exception(message)


# ==========================================
# SPECIALIZED LOG FUNCTIONS
# ==========================================

def log_node_connected(node_id, host, port):
    logger.info(
        "Node connected: ID=%s, Address=%s:%s",
        node_id,
        host,
        port
    )


def log_node_disconnected(node_id):
    logger.warning(
        "Node disconnected: ID=%s",
        node_id
    )


def log_task_submitted(task_id, task_type):
    logger.info(
        "Task submitted: ID=%s, Type=%s",
        task_id,
        task_type
    )


def log_task_completed(task_id):
    logger.info(
        "Task completed successfully: ID=%s",
        task_id
    )


def log_task_failed(task_id, reason):
    logger.error(
        "Task failed: ID=%s, Reason=%s",
        task_id,
        reason
    )


def log_heartbeat(node_id):
    logger.debug(
        "Heartbeat received from node: %s",
        node_id
    )


def log_recovery(node_id, task_id):
    logger.warning(
        "Recovery initiated for node=%s, task=%s",
        node_id,
        task_id
    )


# ==========================================
# READ LOG FILE
# ==========================================

def read_logs(limit=100):
    """
    Read the most recent log entries.

    Args:
        limit: Maximum number of lines.

    Returns:
        List of log lines.
    """

    if not LOG_FILE.exists():
        return []

    try:
        with LOG_FILE.open(
            "r",
            encoding="utf-8"
        ) as file:

            lines = file.readlines()

        return [
            line.rstrip("\n")
            for line in lines[-limit:]
        ]

    except OSError:
        logger.exception("Unable to read log file.")
        return []


# ==========================================
# CLEAR LOG FILE
# ==========================================

def clear_logs():
    """
    Clear the current log file.
    """

    try:
        for handler in logger.handlers:

            if isinstance(handler, RotatingFileHandler):

                handler.acquire()

                try:
                    handler.stream.seek(0)
                    handler.stream.truncate()
                    handler.flush()

                finally:
                    handler.release()

        logger.info("Log file cleared.")

    except OSError:
        logger.exception("Unable to clear log file.")


# ==========================================
# TEST APPLICATION
# ==========================================

def main():

    logger.info("=" * 50)
    logger.info("MeshWeaver Logging System Started")
    logger.info("=" * 50)

    log_info("Application initialized successfully.")

    log_node_connected(
        "node-001",
        "127.0.0.1",
        8765
    )

    log_task_submitted(
        "task-001",
        "addition"
    )

    log_task_completed("task-001")

    log_heartbeat("node-001")

    log_recovery(
        "node-002",
        "task-002"
    )

    log_warning("This is a sample warning.")

    log_error("This is a sample error.")

    logger.info("Logging system test completed.")

    print("\nRecent log entries:")

    for line in read_logs(20):
        print(line)

    print("\nLog file location:")
    print(LOG_FILE)


# ==========================================
# RUN APPLICATION
# ==========================================

if __name__ == "__main__":
    main()
