
"""
MeshWeaver - Logging Configuration

Central configuration for application logging.
Uses Python standard-library modules only.
"""

import logging
from pathlib import Path
from logging.handlers import RotatingFileHandler


# ==========================================
# DIRECTORY CONFIGURATION
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

LOG_DIR = BASE_DIR / "logs"

LOG_FILE = LOG_DIR / "meshweaver.log"

# Create logs directory automatically
LOG_DIR.mkdir(parents=True, exist_ok=True)


# ==========================================
# LOGGING SETTINGS
# ==========================================

LOG_LEVEL = logging.DEBUG

LOG_FORMAT = (
    "%(asctime)s - "
    "%(name)s - "
    "%(levelname)s - "
    "%(message)s"
)

DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


# ==========================================
# LOG ROTATION SETTINGS
# ==========================================

MAX_LOG_SIZE = 5 * 1024 * 1024

BACKUP_COUNT = 3

FILE_ENCODING = "utf-8"


# ==========================================
# CREATE FORMATTER
# ==========================================

def create_formatter():

    return logging.Formatter(
        fmt=LOG_FORMAT,
        datefmt=DATE_FORMAT
    )


# ==========================================
# CREATE FILE HANDLER
# ==========================================

def create_file_handler():

    handler = RotatingFileHandler(
        filename=LOG_FILE,
        maxBytes=MAX_LOG_SIZE,
        backupCount=BACKUP_COUNT,
        encoding=FILE_ENCODING
    )

    handler.setLevel(LOG_LEVEL)

    handler.setFormatter(
        create_formatter()
    )

    return handler


# ==========================================
# CREATE CONSOLE HANDLER
# ==========================================

def create_console_handler():

    handler = logging.StreamHandler()

    handler.setLevel(logging.INFO)

    handler.setFormatter(
        create_formatter()
    )

    return handler


# ==========================================
# CONFIGURE LOGGER
# ==========================================

def configure_logger(name="MeshWeaver"):

    logger = logging.getLogger(name)

    logger.setLevel(LOG_LEVEL)

    logger.propagate = False

    # Prevent duplicate handlers
    if logger.handlers:
        return logger

    file_handler = create_file_handler()

    console_handler = create_console_handler()

    logger.addHandler(file_handler)

    logger.addHandler(console_handler)

    return logger


# ==========================================
# MAIN LOGGER
# ==========================================

logger = configure_logger()


# ==========================================
# DISPLAY CONFIGURATION
# ==========================================

def display_config():

    print("\n")
    print("=" * 45)
    print("     MeshWeaver Logging Configuration")
    print("=" * 45)

    print("Log Directory :", LOG_DIR)

    print("Log File      :", LOG_FILE)

    print("Log Level     :", logging.getLevelName(LOG_LEVEL))

    print("Maximum Size  :", MAX_LOG_SIZE // (1024 * 1024), "MB")

    print("Backup Files  :", BACKUP_COUNT)

    print("Encoding      :", FILE_ENCODING)

    print("=" * 45)


# ==========================================
# TEST CONFIGURATION
# ==========================================

if __name__ == "__main__":

    display_config()

    logger.info("Logging configuration loaded.")

    logger.debug("Debug logging is enabled.")

    logger.warning("Sample warning message.")

    logger.error("Sample error message.")

    print("\nLogging configuration test completed.")
