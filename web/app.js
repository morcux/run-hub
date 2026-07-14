"use strict";

const $ = (id) => document.getElementById(id);

const state = {
  url: localStorage.getItem("hubUrl") || "",
  token: localStorage.getItem("hubToken") || "",
  connected: false,
  selectedTask: null,
  streamAbort: null,
  pollTimer: null,
};

// ---------- API ----------

function api(path, opts = {}) {
  const headers = { ...(opts.headers || {}) };
  if (state.token) headers["Authorization"] = "Bearer " + state.token;
  return fetch(state.url + path, { ...opts, headers }).then((res) => {
    if (!res.ok) return res.json().catch(() => ({})).then((body) => {
      throw new Error(body.error || res.status + " " + res.statusText);
    });
    return res;
  });
}

const getJSON = (path) => api(path).then((r) => r.json());

// Reads an SSE response via fetch so the Authorization header works
// (EventSource can't set headers).
async function streamEvents(path, signal, onEvent) {
  const res = await api(path, { signal });
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    let sep;
    while ((sep = buf.indexOf("\n\n")) >= 0) {
      const chunk = buf.slice(0, sep);
      buf = buf.slice(sep + 2);
      let event = "message", data = "";
      for (const line of chunk.split("\n")) {
        if (line.startsWith("event: ")) event = line.slice(7);
        else if (line.startsWith("data: ")) data += line.slice(6);
      }
      if (data) onEvent(event, JSON.parse(data));
    }
  }
}

// ---------- Polling ----------

async function refresh() {
  try {
    const [workers, tasks] = await Promise.all([
      getJSON("/api/workers"),
      getJSON("/api/tasks?limit=100"),
    ]);
    setConnected(true);
    renderWorkers(workers);
    renderTasks(tasks);
  } catch (err) {
    setConnected(false, err.message);
  }
}

function startPolling() {
  clearInterval(state.pollTimer);
  refresh();
  state.pollTimer = setInterval(refresh, 3000);
}

function setConnected(ok, err) {
  state.connected = ok;
  const dot = $("conn-status");
  dot.classList.toggle("ok", ok);
  dot.title = ok ? "connected" : "disconnected: " + (err || "");
  if (!ok) {
    $("workers").innerHTML = `<li class="empty">${esc(err || "Not connected")}</li>`;
    $("tasks").innerHTML = `<tr class="empty-row"><td colspan="7" class="empty">${esc(err || "Not connected")}</td></tr>`;
  }
}

// ---------- Rendering ----------

function esc(s) {
  return String(s).replace(/[&<>"']/g, (c) =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

function renderWorkers(workers) {
  $("worker-count").textContent = workers.length || "";
  const select = $("run-client");
  const current = select.value;
  select.innerHTML = workers.map((w) =>
    `<option value="${esc(w.clientId)}">${esc(w.clientId)}</option>`).join("");
  if (workers.some((w) => w.clientId === current)) select.value = current;

  if (!workers.length) {
    $("workers").innerHTML = `<li class="empty">No workers connected</li>`;
    return;
  }
  $("workers").innerHTML = workers.map((w) => `
    <li>
      <span>${esc(w.clientId)}</span>
      <span class="meta">${w.runningTasks ? w.runningTasks + " running · " : ""}seen ${ago(w.lastSeen)}</span>
    </li>`).join("");
}

function renderTasks(tasks) {
  $("task-count").textContent = tasks.length || "";
  if (!tasks.length) {
    $("tasks").innerHTML = `<tr class="empty-row"><td colspan="7" class="empty">No tasks yet</td></tr>`;
    return;
  }
  $("tasks").innerHTML = tasks.map((t) => `
    <tr data-id="${esc(t.requestId)}" class="${t.requestId === state.selectedTask ? "selected" : ""}">
      <td><span class="badge ${t.status}">${t.status}</span></td>
      <td class="id">${esc(t.requestId)}</td>
      <td>${esc(t.clientId)}</td>
      <td class="action">${esc(t.action)}</td>
      <td>${t.exitCode ?? ""}</td>
      <td title="${t.startedAt}">${ago(t.startedAt)}</td>
      <td>${duration(t)}</td>
    </tr>`).join("");

  for (const row of $("tasks").querySelectorAll("tr[data-id]")) {
    row.onclick = () => openTask(row.dataset.id);
  }
}

function ago(iso) {
  const s = Math.max(0, (Date.now() - new Date(iso)) / 1000);
  if (s < 60) return Math.floor(s) + "s ago";
  if (s < 3600) return Math.floor(s / 60) + "m ago";
  if (s < 86400) return Math.floor(s / 3600) + "h ago";
  return Math.floor(s / 86400) + "d ago";
}

function duration(t) {
  const end = t.finishedAt ? new Date(t.finishedAt) : new Date();
  const s = (end - new Date(t.startedAt)) / 1000;
  if (s < 1) return "<1s";
  if (s < 60) return s.toFixed(s < 10 ? 1 : 0) + "s";
  return Math.floor(s / 60) + "m " + Math.floor(s % 60) + "s";
}

// ---------- Task detail ----------

async function openTask(id) {
  closeStream();
  state.selectedTask = id;
  history.replaceState(null, "", "#task=" + encodeURIComponent(id));
  $("detail").classList.remove("hidden");
  $("detail-title").textContent = id;
  $("detail-logs").textContent = "";

  let task;
  try {
    task = await getJSON("/api/tasks/" + id);
  } catch (err) {
    $("detail-meta").innerHTML = `<span class="badge error">${esc(err.message)}</span>`;
    return;
  }
  renderMeta(task);

  // Replay history and follow live output through one SSE stream.
  const ctrl = new AbortController();
  state.streamAbort = ctrl;
  const logs = $("detail-logs");
  streamEvents(`/api/tasks/${id}/events`, ctrl.signal, (event, ev) => {
    const line = document.createElement("span");
    if (event === "log") {
      line.className = ev.stream === "stderr" ? "stderr" : "";
      line.textContent = ev.text + "\n";
    } else {
      line.className = "terminal" + (event === "error" ? " error" : "");
      const exit = ev.exitCode !== undefined && ev.exitCode !== null ? ` (exit ${ev.exitCode})` : "";
      line.textContent = `— ${ev.text || event}${exit}\n`;
      getJSON("/api/tasks/" + id).then(renderMeta).catch(() => {});
    }
    const follow = logs.scrollTop + logs.clientHeight >= logs.scrollHeight - 8;
    logs.appendChild(line);
    if (follow) logs.scrollTop = logs.scrollHeight;
  }).catch(() => {});
}

function renderMeta(task) {
  $("detail-meta").innerHTML = `
    <span><span class="badge ${task.status}">${task.status}</span></span>
    <span>worker <code>${esc(task.clientId)}</code></span>
    <span>action <code>${esc(task.action)}</code></span>
    ${task.payload ? `<span>payload <code>${esc(task.payload)}</code></span>` : ""}
    ${task.exitCode !== undefined && task.exitCode !== null ? `<span>exit <code>${task.exitCode}</code></span>` : ""}
    <span>started <code>${new Date(task.startedAt).toLocaleString()}</code></span>
    ${task.message ? `<span>message <code>${esc(task.message)}</code></span>` : ""}`;
}

function closeStream() {
  if (state.streamAbort) state.streamAbort.abort();
  state.streamAbort = null;
}

// ---------- Forms ----------

$("settings-form").onsubmit = (e) => {
  e.preventDefault();
  state.url = $("hub-url").value.replace(/\/+$/, "");
  state.token = $("hub-token").value;
  localStorage.setItem("hubUrl", state.url);
  localStorage.setItem("hubToken", state.token);
  startPolling();
};

$("run-form").onsubmit = async (e) => {
  e.preventDefault();
  try {
    const res = await api("/api/run", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        clientId: $("run-client").value,
        action: $("run-action").value,
        payload: $("run-payload").value,
        timeoutSec: Number($("run-timeout").value) || 300,
      }),
    }).then((r) => r.json());
    refresh();
    openTask(res.requestId);
  } catch (err) {
    alert("Failed to run task: " + err.message);
  }
};

$("detail-close").onclick = () => {
  closeStream();
  state.selectedTask = null;
  history.replaceState(null, "", location.pathname + location.search);
  $("detail").classList.add("hidden");
};

// ---------- Init ----------

// Optional ?hub=...&token=... for local development; note that tokens in
// URLs end up in browser history.
const params = new URLSearchParams(location.search);
if (params.get("hub")) {
  state.url = params.get("hub").replace(/\/+$/, "");
  if (params.get("token")) state.token = params.get("token");
  localStorage.setItem("hubUrl", state.url);
  localStorage.setItem("hubToken", state.token);
}

$("hub-url").value = state.url;
$("hub-token").value = state.token;
if (!state.url) $("hub-url").value = location.origin.startsWith("http") ? "http://localhost:8080" : "";
if (state.url) {
  startPolling();
  const taskLink = location.hash.match(/^#task=(.+)$/);
  if (taskLink) openTask(decodeURIComponent(taskLink[1]));
}
