
"use strict";

const API = {
    overview: "/api/overview",
    nodes: "/api/nodes",
    tasks: "/api/tasks",
    results: "/api/results",
    logs: "/api/logs",
    sampleData: "/api/sample-data"
};

const $ = id => document.getElementById(id);

function escapeHTML(value) {
    return String(value ?? "").replace(/[&<>"']/g, char => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    })[char]);
}

async function request(url, options = {}) {
    const response = await fetch(url, {
        ...options,
        headers: {
            "Content-Type": "application/json",
            ...(options.headers || {})
        }
    });

    const data = await response.json();

    if (!response.ok || data.status === "error") {
        throw new Error(data.message || "Request failed.");
    }

    return data;
}

function showMessage(id, message, success = true) {
    const element = $(id);
    if (!element) return;

    element.textContent = message;
    element.style.color = success ? "#22c55e" : "#ef4444";
}

function badge(status) {
    const value = String(status || "unknown");
    const css = value.toLowerCase().replace(/[^a-z0-9_-]/g, "");

    return `<span class="status-badge status-${css}">${escapeHTML(value)}</span>`;
}

function formatDate(value) {
    if (!value) return "—";

    const date = new Date(value);

    return Number.isNaN(date.getTime())
        ? String(value)
        : date.toLocaleString();
}

function formatValue(value) {
    if (value === null || value === undefined) return "—";

    return typeof value === "object"
        ? JSON.stringify(value)
        : String(value);
}

function setText(id, value) {
    if ($(id)) $(id).textContent = String(value ?? 0);
}

function showEmpty(id, message, columns) {
    const table = $(id);

    if (table) {
        table.innerHTML = `
            <tr>
                <td colspan="${columns}">${escapeHTML(message)}</td>
            </tr>
        `;
    }
}

// ========================================
// LOAD OVERVIEW
// ========================================

async function loadOverview() {
    const data = await request(API.overview);
    const stats = data.statistics || {};
    const counts = stats.tasks_by_status || {};

    setText("totalNodes", stats.total_nodes);
    setText("totalTasks", stats.total_tasks);
    setText("totalResults", stats.total_results);
    setText("totalLogs", stats.total_logs);

    setText("pendingTasks", counts.pending);
    setText("runningTasks", counts.running);
    setText("completedTasks", counts.completed);
    setText("failedTasks", counts.failed);

    setText("lastUpdated", new Date().toLocaleTimeString());
}

// ========================================
// LOAD NODES
// ========================================

async function loadNodes() {
    const data = await request(API.nodes);
    const nodes = data.nodes || [];

    setText("nodeCount", nodes.length);

    if (!nodes.length) {
        showEmpty("nodesTable", "No nodes added yet.", 6);
        return;
    }

    $("nodesTable").innerHTML = nodes.map(node => `
        <tr>
            <td>${escapeHTML(node.node_id)}</td>
            <td>${escapeHTML(node.host)}</td>
            <td>${escapeHTML(node.port)}</td>
            <td>${badge(node.status)}</td>
            <td>${escapeHTML(node.cpu_usage)}%</td>
            <td>${escapeHTML(node.memory_usage)}%</td>
        </tr>
    `).join("");
}

// ========================================
// LOAD TASKS
// ========================================

async function loadTasks() {
    const data = await request(API.tasks);
    const tasks = data.tasks || [];

    setText("taskCount", tasks.length);

    if (!tasks.length) {
        showEmpty("tasksTable", "No tasks added yet.", 6);
    } else {
        $("tasksTable").innerHTML = tasks.map(task => `
            <tr>
                <td>${escapeHTML(task.task_id)}</td>
                <td>${escapeHTML(task.task_type)}</td>
                <td>${badge(task.status)}</td>
                <td>${escapeHTML(task.priority)}</td>
                <td>${escapeHTML(task.assigned_node || "Not assigned")}</td>
                <td>${escapeHTML(formatDate(task.created_at))}</td>
            </tr>
        `).join("");
    }

    updateTaskDropdown(tasks);
}

function updateTaskDropdown(tasks) {
    const select = $("resultTaskId");
    if (!select) return;

    const previous = select.value;

    select.innerHTML = `
        <option value="">Select a task</option>
        ${tasks.map(task => `
            <option value="${escapeHTML(task.task_id)}">
                ${escapeHTML(task.task_type)} - ${escapeHTML(task.task_id)}
            </option>
        `).join("")}
    `;

    if (tasks.some(task => task.task_id === previous)) {
        select.value = previous;
    }
}

// ========================================
// LOAD RESULTS
// ========================================

async function loadResults() {
    const data = await request(API.results);
    const results = data.results || [];

    if (!results.length) {
        showEmpty("resultsTable", "No results available yet.", 5);
        return;
    }

    $("resultsTable").innerHTML = results.map(result => `
        <tr>
            <td>${escapeHTML(result.task_id)}</td>
            <td>${escapeHTML(formatValue(result.result))}</td>
            <td>${badge(result.status)}</td>
            <td>${escapeHTML(result.execution_time)}</td>
            <td>${escapeHTML(formatDate(result.created_at))}</td>
        </tr>
    `).join("");
}

// ========================================
// LOAD LOGS
// ========================================

async function loadLogs() {
    const data = await request(API.logs);
    const logs = data.logs || [];

    if (!logs.length) {
        showEmpty("logsTable", "No logs available yet.", 5);
        return;
    }

    $("logsTable").innerHTML = logs.map(log => `
        <tr>
            <td>${badge(log.level)}</td>
            <td>${escapeHTML(log.message)}</td>
            <td>${escapeHTML(log.node_id || "—")}</td>
            <td>${escapeHTML(log.task_id || "—")}</td>
            <td>${escapeHTML(formatDate(log.created_at))}</td>
        </tr>
    `).join("");
}

// ========================================
// REFRESH DASHBOARD
// ========================================

let refreshing = false;

async function refreshDashboard() {
    if (refreshing) return;

    refreshing = true;

    const button = $("refreshBtn");

    if (button) {
        button.disabled = true;
        button.textContent = "Refreshing...";
    }

    try {
        await Promise.all([
            loadOverview(),
            loadNodes(),
            loadTasks(),
            loadResults(),
            loadLogs()
        ]);

        const status = document.querySelector(".live-status");

        if (status) {
            status.textContent = "● Live";
            status.classList.remove("offline");
            status.classList.add("online");
        }

    } catch (error) {
        console.error("Dashboard refresh failed:", error);

        const status = document.querySelector(".live-status");

        if (status) {
            status.textContent = "● API Error";
            status.classList.remove("online");
            status.classList.add("offline");
        }

    } finally {
        refreshing = false;

        if (button) {
            button.disabled = false;
            button.textContent = "Refresh";
        }
    }
}

// ========================================
// ADD NODE FORM
// ========================================

$("nodeForm").addEventListener("submit", async event => {
    event.preventDefault();

    try {
        await request(API.nodes, {
            method: "POST",
            body: JSON.stringify({
                node_id: $("nodeId").value.trim(),
                host: $("nodeHost").value.trim(),
                port: Number($("nodePort").value),
                status: $("nodeStatus").value,
                cpu_usage: Number($("nodeCpu").value),
                memory_usage: Number($("nodeMemory").value)
            })
        });

        showMessage("nodeMessage", "Node added successfully!");
        event.target.reset();

        await refreshDashboard();

    } catch (error) {
        showMessage("nodeMessage", error.message, false);
    }
});

// ========================================
// ADD TASK FORM
// ========================================

$("taskForm").addEventListener("submit", async event => {
    event.preventDefault();

    try {
        const payload = JSON.parse($("taskPayload").value);

        if (
            payload === null ||
            Array.isArray(payload) ||
            typeof payload !== "object"
        ) {
            throw new Error("Payload must be a JSON object.");
        }

        const data = await request(API.tasks, {
            method: "POST",
            body: JSON.stringify({
                task_type: $("taskType").value,
                payload,
                priority: Number($("taskPriority").value),
                status: $("taskStatus").value
            })
        });

        showMessage(
            "taskMessage",
            `Task added! ID: ${data.task_id}`
        );

        event.target.reset();

        await refreshDashboard();

    } catch (error) {
        showMessage("taskMessage", error.message, false);
    }
});

// ========================================
// ADD RESULT FORM
// ========================================

$("resultForm").addEventListener("submit", async event => {
    event.preventDefault();

    try {
        const rawResult = $("resultValue").value.trim();

        let result;

        try {
            result = JSON.parse(rawResult);
        } catch {
            result = rawResult;
        }

        await request(API.results, {
            method: "POST",
            body: JSON.stringify({
                task_id: $("resultTaskId").value,
                result,
                status: $("resultStatus").value,
                execution_time: Number($("executionTime").value)
            })
        });

        showMessage("resultMessage", "Result saved successfully!");

        event.target.reset();

        await refreshDashboard();

    } catch (error) {
        showMessage("resultMessage", error.message, false);
    }
});

// ========================================
// ADD LOG FORM
// ========================================

$("logForm").addEventListener("submit", async event => {
    event.preventDefault();

    try {
        await request(API.logs, {
            method: "POST",
            body: JSON.stringify({
                level: $("logLevel").value,
                message: $("logMessageInput").value.trim(),
                node_id: $("logNodeId").value.trim(),
                task_id: $("logTaskId").value.trim()
            })
        });

        showMessage("logMessage", "Log added successfully!");

        event.target.reset();

        await refreshDashboard();

    } catch (error) {
        showMessage("logMessage", error.message, false);
    }
});

// ========================================
// LOAD SAMPLE DATA
// ========================================

$("sampleDataBtn").addEventListener("click", async () => {
    const button = $("sampleDataBtn");

    button.disabled = true;
    button.textContent = "Loading...";

    try {
        const data = await request(API.sampleData, {
            method: "POST",
            body: JSON.stringify({})
        });

        showMessage(
            "sampleMessage",
            data.message || "Sample data loaded successfully!"
        );

        await refreshDashboard();

    } catch (error) {
        showMessage("sampleMessage", error.message, false);

    } finally {
        button.disabled = false;
        button.textContent = "Load Sample Data";
    }
});

// ========================================
// BUTTONS AND INITIALIZATION
// ========================================

$("refreshBtn").addEventListener("click", refreshDashboard);

$("logsRefreshBtn").addEventListener("click", async () => {
    try {
        await loadLogs();
    } catch (error) {
        console.error(error);
    }
});

document.addEventListener("DOMContentLoaded", refreshDashboard);

// Refresh data every 5 seconds.
window.setInterval(refreshDashboard, 5000);
