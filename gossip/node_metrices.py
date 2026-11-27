
"""
MeshWeaver - Node Metrics

Collects system and node performance information
using Python standard library only.

Metrics:
1. CPU usage
2. Memory usage
3. Available memory
4. System uptime
5. Active tasks
6. Node status
7. Network information
"""

import os
import time
import socket
import platform
import threading
from datetime import datetime


class NodeMetrics:

    def __init__(self, node_id="node_001"):
        self.node_id = node_id

        self.start_time = time.time()
        self.active_tasks = 0
        self.completed_tasks = 0
        self.failed_tasks = 0

        self.node_status = "active"

        self.lock = threading.Lock()

        # CPU measurement information
        self.previous_cpu_times = None

        # Memory information
        self.page_size = self._get_page_size()

    # --------------------------------------------------
    # CPU INFORMATION
    # --------------------------------------------------

    def _read_cpu_times(self):
        """
        Read CPU time information from /proc/stat.

        Available on Linux systems.
        Returns None on unsupported systems.
        """

        if platform.system() != "Linux":
            return None

        try:
            with open("/proc/stat", "r", encoding="utf-8") as file:
                line = file.readline()

            values = line.split()

            if not values or values[0] != "cpu":
                return None

            times = [int(value) for value in values[1:]]

            idle = times[3]

            if len(times) > 4:
                idle += times[4]

            total = sum(times)

            return total, idle

        except (OSError, ValueError, IndexError):
            return None

    def get_cpu_usage(self):
        """
        Calculate CPU usage percentage.

        On Linux, compares two CPU readings.
        On other systems, returns None.
        """

        current = self._read_cpu_times()

        if current is None:
            return None

        if self.previous_cpu_times is None:
            self.previous_cpu_times = current
            return None

        previous_total, previous_idle = self.previous_cpu_times
        current_total, current_idle = current

        total_difference = current_total - previous_total
        idle_difference = current_idle - previous_idle

        self.previous_cpu_times = current

        if total_difference <= 0:
            return 0.0

        usage = (
            (total_difference - idle_difference)
            / total_difference
        ) * 100

        return round(max(0.0, min(100.0, usage)), 2)

    # --------------------------------------------------
    # MEMORY INFORMATION
    # --------------------------------------------------

    def _get_page_size(self):
        """Get operating system memory page size."""

        try:
            return os.sysconf("SC_PAGE_SIZE")
        except (ValueError, OSError, AttributeError):
            return None

    def get_memory_usage(self):
        """
        Get memory information.

        Linux:
            Reads /proc/meminfo.

        Windows:
            Uses standard-library ctypes with
            GlobalMemoryStatusEx.

        macOS:
            Returns None because no portable standard-library
            memory API is provided here.
        """

        system = platform.system()

        if system == "Linux":
            return self._get_linux_memory()

        if system == "Windows":
            return self._get_windows_memory()

        return None

    def _get_linux_memory(self):

        try:
            memory = {}

            with open("/proc/meminfo", "r", encoding="utf-8") as file:
                for line in file:

                    parts = line.split()

                    if len(parts) >= 2:
                        key = parts[0].rstrip(":")
                        value = int(parts[1])

                        memory[key] = value

            total = memory.get("MemTotal")
            available = memory.get("MemAvailable")

            if total is None or available is None or total <= 0:
                return None

            used = total - available

            return {
                "total_mb": round(total / 1024, 2),
                "used_mb": round(used / 1024, 2),
                "available_mb": round(available / 1024, 2),
                "usage_percent": round(
                    (used / total) * 100,
                    2
                )
            }

        except (OSError, ValueError):
            return None

    def _get_windows_memory(self):
        """Read physical memory usage on Windows."""

        try:
            import ctypes

            class MEMORYSTATUSEX(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            status = MEMORYSTATUSEX()
            status.dwLength = ctypes.sizeof(MEMORYSTATUSEX)

            success = ctypes.windll.kernel32.GlobalMemoryStatusEx(
                ctypes.byref(status)
            )

            if not success or status.ullTotalPhys <= 0:
                return None

            total = status.ullTotalPhys
            available = status.ullAvailPhys
            used = total - available

            mb = 1024 * 1024

            return {
                "total_mb": round(total / mb, 2),
                "used_mb": round(used / mb, 2),
                "available_mb": round(available / mb, 2),
                "usage_percent": round(
                    (used / total) * 100,
                    2
                )
            }

        except (OSError, AttributeError, TypeError):
            return None

    # --------------------------------------------------
    # TASK INFORMATION
    # --------------------------------------------------

    def task_started(self):
        """Increase active task count."""

        with self.lock:
            self.active_tasks += 1

    def task_completed(self):
        """Record a completed task."""

        with self.lock:
            if self.active_tasks > 0:
                self.active_tasks -= 1

            self.completed_tasks += 1

    def task_failed(self):
        """Record a failed task."""

        with self.lock:
            if self.active_tasks > 0:
                self.active_tasks -= 1

            self.failed_tasks += 1

    def set_active_tasks(self, count):
        """Set the current active task count."""

        if not isinstance(count, int) or isinstance(count, bool):
            raise ValueError("Task count must be an integer")

        if count < 0:
            raise ValueError("Task count cannot be negative")

        with self.lock:
            self.active_tasks = count

    # --------------------------------------------------
    # UPTIME INFORMATION
    # --------------------------------------------------

    def get_uptime(self):
        """Calculate how long this node has been running."""

        uptime = time.time() - self.start_time

        return round(uptime, 2)

    def get_uptime_formatted(self):
        """Return uptime in hours, minutes and seconds."""

        seconds = int(self.get_uptime())

        days, seconds = divmod(seconds, 86400)
        hours, seconds = divmod(seconds, 3600)
        minutes, seconds = divmod(seconds, 60)

        return (
            f"{days} days, "
            f"{hours} hours, "
            f"{minutes} minutes, "
            f"{seconds} seconds"
        )

    # --------------------------------------------------
    # NETWORK INFORMATION
    # --------------------------------------------------

    def get_network_info(self):
        """Get basic network information for this machine."""

        try:
            hostname = socket.gethostname()

            try:
                ip_address = socket.gethostbyname(hostname)
            except socket.gaierror:
                ip_address = "127.0.0.1"

            return {
                "hostname": hostname,
                "ip_address": ip_address
            }

        except OSError:
            return {
                "hostname": "unknown",
                "ip_address": "unknown"
            }

    # --------------------------------------------------
    # NODE STATUS
    # --------------------------------------------------

    def set_status(self, status):
        """Update node status."""

        allowed_statuses = [
            "active",
            "busy",
            "idle",
            "offline",
            "failed"
        ]

        if status not in allowed_statuses:
            raise ValueError("Invalid node status")

        with self.lock:
            self.node_status = status

    def get_status(self):
        """Get current node status."""

        with self.lock:
            return self.node_status

    # --------------------------------------------------
    # COMPLETE METRICS
    # --------------------------------------------------

    def get_metrics(self):
        """
        Collect all available node metrics.

        CPU usage may be None on the first Linux reading
        and on unsupported operating systems.
        """

        cpu_usage = self.get_cpu_usage()
        memory = self.get_memory_usage()
        network = self.get_network_info()

        with self.lock:
            task_data = {
                "active_tasks": self.active_tasks,
                "completed_tasks": self.completed_tasks,
                "failed_tasks": self.failed_tasks
            }

            status = self.node_status

        return {
            "node_id": self.node_id,
            "timestamp": time.time(),
            "readable_time": datetime.now().isoformat(
                timespec="seconds"
            ),
            "status": status,
            "cpu_usage_percent": cpu_usage,
            "memory": memory,
            "uptime_seconds": self.get_uptime(),
            "uptime": self.get_uptime_formatted(),
            "tasks": task_data,
            "network": network,
            "platform": platform.platform()
        }

    # --------------------------------------------------
    # PRINT METRICS
    # --------------------------------------------------

    def display_metrics(self):
        """Display node metrics in the terminal."""

        metrics = self.get_metrics()

        print("\n========== MESHWEAVER NODE METRICS ==========")

        print("Node ID:", metrics["node_id"])
        print("Status:", metrics["status"])

        print(
            "CPU Usage:",
            metrics["cpu_usage_percent"],
            "%"
        )

        print("Memory:", metrics["memory"])

        print("Uptime:", metrics["uptime"])

        print("Tasks:", metrics["tasks"])

        print("Network:", metrics["network"])

        print("Platform:", metrics["platform"])

        print("==============================================")


# ------------------------------------------------------
# TEST PROGRAM
# ------------------------------------------------------

if __name__ == "__main__":

    metrics = NodeMetrics("node_001")

    print("\nMeshWeaver Node Metrics Started")

    # Simulate task activity
    metrics.task_started()
    metrics.task_started()

    metrics.task_completed()

    metrics.set_status("active")

    # Take two readings so Linux CPU usage can be calculated
    print("\nCollecting initial metrics...")
    metrics.display_metrics()

    time.sleep(1)

    print("\nCollecting updated metrics...")
    metrics.display_metrics()

    # Simulate a failed task
    metrics.task_started()
    metrics.task_failed()

    print("\nFinal node metrics:")
    metrics.display_metrics()
