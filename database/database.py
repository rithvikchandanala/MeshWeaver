
"""
MeshWeaver - SQLite Database Manager
"""

import json
import sqlite3
from pathlib import Path
from datetime import datetime, timezone


BASE_DIR = Path(__file__).resolve().parent.parent
DB_FILE = BASE_DIR / "database" / "meshweaver.db"


class DatabaseManager:

    def __init__(self, db_path=None):
        self.db_path = Path(db_path) if db_path else DB_FILE
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize_database()

    def get_connection(self):
        connection = sqlite3.connect(self.db_path, timeout=10)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    @staticmethod
    def now():
        return datetime.now(timezone.utc).isoformat(timespec="seconds")

    @staticmethod
    def encode(value):
        return json.dumps(value, default=str)

    @staticmethod
    def decode(value):
        try:
            return json.loads(value)
        except (TypeError, ValueError):
            return value

    def initialize_database(self):
        with self.get_connection() as conn:
            conn.executescript("""
                CREATE TABLE IF NOT EXISTS nodes (
                    node_id TEXT PRIMARY KEY,
                    host TEXT NOT NULL,
                    port INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    cpu_usage REAL DEFAULT 0,
                    memory_usage REAL DEFAULT 0,
                    metrics TEXT,
                    last_seen TEXT,
                    created_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    task_type TEXT NOT NULL,
                    payload TEXT,
                    status TEXT NOT NULL DEFAULT 'pending',
                    priority INTEGER NOT NULL DEFAULT 5,
                    sender_id TEXT,
                    assigned_node TEXT,
                    result TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS task_results (
                    result_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL UNIQUE,
                    result TEXT,
                    status TEXT NOT NULL,
                    execution_time REAL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY(task_id) REFERENCES tasks(task_id)
                        ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS system_logs (
                    log_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    level TEXT NOT NULL,
                    message TEXT NOT NULL,
                    node_id TEXT,
                    task_id TEXT,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_tasks_status
                    ON tasks(status);

                CREATE INDEX IF NOT EXISTS idx_logs_created
                    ON system_logs(created_at);
            """)

    # ---------------- NODES ----------------

    def add_node(
        self, node_id, host, port, status="active",
        cpu_usage=0, memory_usage=0, metrics=None
    ):
        now = self.now()

        with self.get_connection() as conn:
            conn.execute("""
                INSERT INTO nodes
                (node_id, host, port, status, cpu_usage,
                 memory_usage, metrics, last_seen, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(node_id) DO UPDATE SET
                    host=excluded.host,
                    port=excluded.port,
                    status=excluded.status,
                    cpu_usage=excluded.cpu_usage,
                    memory_usage=excluded.memory_usage,
                    metrics=excluded.metrics,
                    last_seen=excluded.last_seen
            """, (
                node_id, host, port, status, cpu_usage,
                memory_usage, self.encode(metrics or {}),
                now, now
            ))

        return True

    def get_all_nodes(self):
        with self.get_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM nodes ORDER BY created_at DESC"
            ).fetchall()

        return [dict(row) for row in rows]

    # ---------------- TASKS ----------------

    def add_task(
        self, task_id, task_type, payload=None,
        status="pending", priority=5, sender_id=None,
        assigned_node=None
    ):
        now = self.now()

        with self.get_connection() as conn:
            conn.execute("""
                INSERT INTO tasks
                (task_id, task_type, payload, status, priority,
                 sender_id, assigned_node, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                task_id, task_type, self.encode(payload or {}),
                status, priority, sender_id, assigned_node,
                now, now
            ))

        return True

    def get_all_tasks(self):
        with self.get_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM tasks ORDER BY created_at DESC"
            ).fetchall()

        tasks = []

        for row in rows:
            item = dict(row)
            item["payload"] = self.decode(item["payload"])
            item["result"] = self.decode(item["result"])
            tasks.append(item)

        return tasks

    def update_task_status(
        self, task_id, status, result=None,
        error=None, assigned_node=None
    ):
        with self.get_connection() as conn:
            cursor = conn.execute("""
                UPDATE tasks
                SET status = ?,
                    result = ?,
                    error = ?,
                    assigned_node = COALESCE(?, assigned_node),
                    updated_at = ?
                WHERE task_id = ?
            """, (
                status,
                self.encode(result) if result is not None else None,
                error,
                assigned_node,
                self.now(),
                task_id
            ))

        return cursor.rowcount > 0

    # ---------------- RESULTS ----------------

    def save_task_result(
        self, task_id, result,
        status="completed", execution_time=0
    ):
        now = self.now()

        with self.get_connection() as conn:
            conn.execute("""
                INSERT INTO task_results
                (task_id, result, status, execution_time, created_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    result=excluded.result,
                    status=excluded.status,
                    execution_time=excluded.execution_time,
                    created_at=excluded.created_at
            """, (
                task_id, self.encode(result),
                status, execution_time, now
            ))

            conn.execute("""
                UPDATE tasks
                SET status=?, result=?, updated_at=?
                WHERE task_id=?
            """, (
                status, self.encode(result), now, task_id
            ))

        return True

    def get_all_results(self):
        with self.get_connection() as conn:
            rows = conn.execute("""
                SELECT * FROM task_results
                ORDER BY created_at DESC
            """).fetchall()

        results = []

        for row in rows:
            item = dict(row)
            item["result"] = self.decode(item["result"])
            results.append(item)

        return results

    # ---------------- LOGS ----------------

    def add_log(
        self, level, message,
        node_id=None, task_id=None
    ):
        with self.get_connection() as conn:
            conn.execute("""
                INSERT INTO system_logs
                (level, message, node_id, task_id, created_at)
                VALUES (?, ?, ?, ?, ?)
            """, (
                level.upper(), message,
                node_id, task_id, self.now()
            ))

        return True

    def get_logs(self, limit=100):
        limit = max(1, min(int(limit), 1000))

        with self.get_connection() as conn:
            rows = conn.execute("""
                SELECT * FROM system_logs
                ORDER BY log_id DESC
                LIMIT ?
            """, (limit,)).fetchall()

        return [dict(row) for row in rows]

    # ---------------- STATISTICS ----------------

    def get_statistics(self):
        with self.get_connection() as conn:
            total_nodes = conn.execute(
                "SELECT COUNT(*) FROM nodes"
            ).fetchone()[0]

            total_tasks = conn.execute(
                "SELECT COUNT(*) FROM tasks"
            ).fetchone()[0]

            total_results = conn.execute(
                "SELECT COUNT(*) FROM task_results"
            ).fetchone()[0]

            total_logs = conn.execute(
                "SELECT COUNT(*) FROM system_logs"
            ).fetchone()[0]

            rows = conn.execute("""
                SELECT status, COUNT(*) AS count
                FROM tasks
                GROUP BY status
            """).fetchall()

        task_counts = {
            row["status"]: row["count"]
            for row in rows
        }

        return {
            "total_nodes": total_nodes,
            "total_tasks": total_tasks,
            "total_results": total_results,
            "total_logs": total_logs,
            "tasks_by_status": task_counts
        }


if __name__ == "__main__":
    database = DatabaseManager()
    print("MeshWeaver database initialized.")
    print("Database:", database.db_path)
    print("Statistics:", database.get_statistics())
