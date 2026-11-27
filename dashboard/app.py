
"""
MeshWeaver - Dashboard Server
Provides dashboard pages and database APIs.
"""

import json
import logging
import uuid

from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

from database.database import DatabaseManager


BASE_DIR = Path(__file__).resolve().parent.parent
DASHBOARD_DIR = Path(__file__).resolve().parent

TEMPLATE_DIR = DASHBOARD_DIR / "templates"
STATIC_DIR = DASHBOARD_DIR / "static"
INDEX_FILE = TEMPLATE_DIR / "index.html"

HOST = "127.0.0.1"
PORT = 8000

db = DatabaseManager()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("MeshWeaverDashboard")


def seed_sample_data():
    """Insert demo records once, without duplicating them."""

    existing_nodes = {
        node["node_id"] for node in db.get_all_nodes()
    }

    sample_nodes = [
        ("demo-node-001", "127.0.0.1", 8765, "active", 24, 40),
        ("demo-node-002", "127.0.0.1", 8766, "active", 35, 55),
        ("demo-node-003", "127.0.0.1", 8767, "inactive", 0, 0)
    ]

    for node_id, host, port, status, cpu, memory in sample_nodes:
        if node_id not in existing_nodes:
            db.add_node(
                node_id, host, port, status,
                cpu, memory
            )

    existing_tasks = {
        task["task_id"] for task in db.get_all_tasks()
    }

    sample_tasks = [
        ("demo-task-001", "addition", {"a": 10, "b": 20}, "completed", 1),
        ("demo-task-002", "multiplication", {"a": 5, "b": 6}, "completed", 2),
        ("demo-task-003", "uppercase", {"text": "meshweaver"}, "pending", 3),
        ("demo-task-004", "subtraction", {"a": 50, "b": 15}, "running", 4)
    ]

    for task_id, task_type, payload, status, priority in sample_tasks:
        if task_id not in existing_tasks:
            db.add_task(
                task_id=task_id,
                task_type=task_type,
                payload=payload,
                status=status,
                priority=priority,
                sender_id="demo-user"
            )

    # Add results only for sample tasks that have no result yet.
    existing_results = {
        result["task_id"] for result in db.get_all_results()
    }

    sample_results = [
        ("demo-task-001", 30, 0.02),
        ("demo-task-002", 30, 0.03)
    ]

    for task_id, result, duration in sample_results:
        if task_id not in existing_results:
            db.save_task_result(
                task_id, result, "completed", duration
            )

    # Add sample log entries only once.
    existing_logs = db.get_logs(limit=1000)
    has_sample_log = any(
        log["message"] == "MeshWeaver demo data loaded."
        for log in existing_logs
    )

    if not has_sample_log:
        db.add_log(
            "INFO",
            "MeshWeaver demo data loaded."
        )

    return db.get_statistics()


class MeshWeaverDashboard(BaseHTTPRequestHandler):

    def log_message(self, format_string, *args):
        logger.info(
            "%s - %s",
            self.address_string(),
            format_string % args
        )

    def send_json(self, data, status=200):
        content = json.dumps(data, default=str).encode("utf-8")

        self.send_response(status)
        self.send_header(
            "Content-Type",
            "application/json; charset=utf-8"
        )
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(content)

    def read_json(self):
        length = int(self.headers.get("Content-Length", "0"))

        if length <= 0 or length > 100_000:
            raise ValueError("Invalid request body size.")

        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))

        if not isinstance(data, dict):
            raise ValueError("Request must contain a JSON object.")

        return data

    @staticmethod
    def required_text(data, key, max_length=200):
        value = str(data.get(key, "")).strip()

        if not value:
            raise ValueError(f"{key} is required.")

        if len(value) > max_length:
            raise ValueError(f"{key} is too long.")

        return value

    # ---------------- GET ----------------

    def do_GET(self):
        path = unquote(self.path.split("?")[0])

        routes = {
            "/": self.serve_dashboard,
            "/index.html": self.serve_dashboard,
            "/api/overview": self.api_overview,
            "/api/statistics": self.api_overview,
            "/api/nodes": self.api_nodes,
            "/api/tasks": self.api_tasks,
            "/api/results": self.api_results,
            "/api/logs": self.api_logs,
            "/health": self.api_health
        }

        if path in routes:
            try:
                routes[path]()
            except Exception:
                logger.exception("GET request failed: %s", path)
                self.send_json(
                    {"status": "error", "message": "Request failed."},
                    500
                )
            return

        if path.startswith("/static/"):
            self.serve_static(path)
            return

        self.send_error(404, "Page not found")

    def serve_dashboard(self):
        if not INDEX_FILE.is_file():
            self.send_error(404, "Dashboard index.html not found")
            return

        content = INDEX_FILE.read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def serve_static(self, path):
        relative = path[len("/static/"):]
        requested = (STATIC_DIR / relative).resolve()

        try:
            requested.relative_to(STATIC_DIR.resolve())
        except ValueError:
            self.send_error(403, "Access denied")
            return

        if not requested.is_file():
            self.send_error(404, "Static file not found")
            return

        content = requested.read_bytes()
        content_type = (
            "text/css; charset=utf-8"
            if requested.suffix == ".css"
            else "application/javascript; charset=utf-8"
            if requested.suffix == ".js"
            else "application/octet-stream"
        )

        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        self.wfile.write(content)

    def api_overview(self):
        self.send_json({
            "status": "success",
            "statistics": db.get_statistics()
        })

    def api_nodes(self):
        self.send_json({
            "status": "success",
            "nodes": db.get_all_nodes()
        })

    def api_tasks(self):
        self.send_json({
            "status": "success",
            "tasks": db.get_all_tasks()
        })

    def api_results(self):
        self.send_json({
            "status": "success",
            "results": db.get_all_results()
        })

    def api_logs(self):
        self.send_json({
            "status": "success",
            "logs": db.get_logs(100)
        })

    def api_health(self):
        self.send_json({
            "status": "success",
            "application": "MeshWeaver",
            "dashboard": "running",
            "database": "available"
        })

    # ---------------- POST ----------------

    def do_POST(self):
        path = unquote(self.path.split("?")[0])

        try:
            data = self.read_json()

            if path == "/api/nodes":
                self.add_node(data)

            elif path == "/api/tasks":
                self.add_task(data)

            elif path == "/api/results":
                self.add_result(data)

            elif path == "/api/logs":
                self.add_log(data)

            elif path == "/api/sample-data":
                statistics = seed_sample_data()
                self.send_json({
                    "status": "success",
                    "message": "Sample data loaded.",
                    "statistics": statistics
                })

            else:
                self.send_json({
                    "status": "error",
                    "message": "Endpoint not found."
                }, 404)

        except (ValueError, TypeError, json.JSONDecodeError) as error:
            self.send_json({
                "status": "error",
                "message": str(error)
            }, 400)

        except Exception:
            logger.exception("POST request failed: %s", path)
            self.send_json({
                "status": "error",
                "message": "Unable to save data. Check server logs."
            }, 500)

    def add_node(self, data):
        node_id = self.required_text(data, "node_id", 100)
        host = self.required_text(data, "host", 255)

        try:
            port = int(data.get("port"))
            cpu = float(data.get("cpu_usage", 0))
            memory = float(data.get("memory_usage", 0))
        except (TypeError, ValueError):
            raise ValueError("Port, CPU and memory must be numbers.")

        status = str(data.get("status", "active")).lower()

        if not 1 <= port <= 65535:
            raise ValueError("Port must be between 1 and 65535.")

        if not 0 <= cpu <= 100 or not 0 <= memory <= 100:
            raise ValueError("CPU and memory must be between 0 and 100.")

        if status not in ("active", "inactive", "offline"):
            raise ValueError("Invalid node status.")

        db.add_node(
            node_id, host, port, status, cpu, memory
        )
        db.add_log("INFO", f"Node {node_id} added.")

        self.send_json({
            "status": "success",
            "message": "Node added successfully."
        }, 201)

    def add_task(self, data):
        task_type = self.required_text(data, "task_type", 100)

        try:
            priority = int(data.get("priority", 5))
        except (TypeError, ValueError):
            raise ValueError("Priority must be a number.")

        if not 1 <= priority <= 10:
            raise ValueError("Priority must be between 1 and 10.")

        task_status = str(data.get("status", "pending")).lower()

        if task_status not in (
            "pending", "running", "completed", "failed"
        ):
            raise ValueError("Invalid task status.")

        payload = data.get("payload", {})

        if not isinstance(payload, dict):
            raise ValueError("Payload must be a JSON object.")

        task_id = str(uuid.uuid4())

        db.add_task(
            task_id=task_id,
            task_type=task_type,
            payload=payload,
            status=task_status,
            priority=priority,
            sender_id="dashboard"
        )

        db.add_log(
            "INFO",
            f"Task {task_id} submitted from dashboard.",
            task_id=task_id
        )

        self.send_json({
            "status": "success",
            "message": "Task added successfully.",
            "task_id": task_id
        }, 201)

    def add_result(self, data):
        task_id = self.required_text(data, "task_id", 100)

        task_ids = {
            task["task_id"] for task in db.get_all_tasks()
        }

        if task_id not in task_ids:
            raise ValueError("Task ID does not exist.")

        result = data.get("result")

        if result is None:
            raise ValueError("Result is required.")

        status = str(data.get("status", "completed")).lower()

        if status not in ("completed", "failed"):
            raise ValueError("Result status must be completed or failed.")

        try:
            execution_time = float(data.get("execution_time", 0))
        except (TypeError, ValueError):
            raise ValueError("Execution time must be a number.")

        if execution_time < 0:
            raise ValueError("Execution time cannot be negative.")

        db.save_task_result(
            task_id, result, status, execution_time
        )

        db.add_log(
            "INFO",
            f"Result saved for task {task_id}.",
            task_id=task_id
        )

        self.send_json({
            "status": "success",
            "message": "Result saved successfully."
        }, 201)

    def add_log(self, data):
        level = str(data.get("level", "INFO")).upper()

        if level not in ("INFO", "WARNING", "ERROR", "DEBUG"):
            raise ValueError("Invalid log level.")

        message = self.required_text(data, "message", 2000)

        db.add_log(
            level,
            message,
            data.get("node_id") or None,
            data.get("task_id") or None
        )

        self.send_json({
            "status": "success",
            "message": "Log added successfully."
        }, 201)

    def do_PUT(self):
        self.send_json({
            "status": "error",
            "message": "PUT requests are not supported."
        }, 405)

    def do_DELETE(self):
        self.send_json({
            "status": "error",
            "message": "DELETE requests are not supported."
        }, 405)


def start_dashboard():
    server = ThreadingHTTPServer(
        (HOST, PORT),
        MeshWeaverDashboard
    )

    print("=" * 45)
    print("       MeshWeaver Web Dashboard")
    print("=" * 45)
    print(f"Dashboard: http://{HOST}:{PORT}")
    print(f"Health:    http://{HOST}:{PORT}/health")
    print("Press CTRL+C to stop.")
    print("=" * 45)

    logger.info("Dashboard started at http://%s:%s", HOST, PORT)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping dashboard...")
    finally:
        server.server_close()
        logger.info("Dashboard stopped.")


if __name__ == "__main__":
    start_dashboard()
