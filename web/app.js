const byId = (id) => document.getElementById(id);
const state = { overview: null, endpoints: [], deliveries: [], logs: [] };

async function getJSON(path) {
  const response = await fetch(path, { headers: { Accept: "application/json" } });
  if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
  return response.json();
}

function text(value) { return document.createTextNode(String(value ?? "")); }
function node(tag, className, value) {
  const element = document.createElement(tag);
  if (className) element.className = className;
  if (value !== undefined) element.appendChild(text(value));
  return element;
}

function renderOverview() {
  const o = state.overview;
  byId("queue-depth").textContent = o?.queue_depth ?? "-";
  byId("endpoint-count").textContent = o?.endpoints ?? "-";
  byId("succeeded-count").textContent = o?.states?.succeeded ?? 0;
  byId("failed-count").textContent = o?.states?.failed ?? 0;
  byId("inflight-count").textContent = o?.limiter?.in_use ?? 0;
}

function renderDeliveries() {
  const body = byId("delivery-rows");
  body.replaceChildren();
  if (!state.deliveries.length) {
    const row = document.createElement("tr");
    const cell = node("td", "empty", "No deliveries match the current filter");
    cell.colSpan = 5; row.appendChild(cell); body.appendChild(row); return;
  }
  for (const item of state.deliveries) {
    const row = document.createElement("tr");
    row.appendChild(node("td", "mono", item.id));
    row.appendChild(node("td", "", item.endpoint_id));
    const status = document.createElement("td");
    status.appendChild(node("span", `badge ${item.state}`, item.state));
    row.appendChild(status);
    row.appendChild(node("td", "", item.attempts?.length ?? 0));
    row.appendChild(node("td", "", relativeTime(item.updated_at)));
    body.appendChild(row);
  }
}

function renderEndpoints() {
  const list = byId("endpoint-list"); list.replaceChildren();
  for (const endpoint of state.endpoints) {
    const item = node("div", "endpoint");
    const top = node("div", "endpoint-top");
    top.appendChild(node("strong", "", endpoint.name));
    top.appendChild(node("span", endpoint.enabled ? "enabled" : "disabled", endpoint.enabled ? "Active" : "Disabled"));
    item.appendChild(top);
    item.appendChild(node("small", "mono", endpoint.id));
    item.appendChild(node("small", "", `${endpoint.topics.join(", ")} · ${endpoint.max_concurrent} concurrent`));
    list.appendChild(item);
  }
}

function renderLogs() {
  const list = byId("log-list"); list.replaceChildren();
  for (const entry of state.logs) {
    const item = node("div", "log");
    item.appendChild(node("span", `log-level ${entry.level}`, entry.level));
    const detail = node("div", "");
    detail.appendChild(node("div", "", entry.message));
    detail.appendChild(node("small", "", `${relativeTime(entry.at)}${entry.endpoint_id ? ` · ${entry.endpoint_id}` : ""}`));
    item.appendChild(detail); list.appendChild(item);
  }
}

function relativeTime(value) {
  const date = new Date(value); if (Number.isNaN(date.valueOf())) return "-";
  const seconds = Math.round((Date.now() - date.valueOf()) / 1000);
  if (Math.abs(seconds) < 60) return `${Math.max(0, seconds)}s ago`;
  const minutes = Math.round(seconds / 60); if (minutes < 60) return `${minutes}m ago`;
  return date.toLocaleString();
}

async function refresh() {
  const filter = byId("state-filter").value;
  try {
    const [overview, endpoints, deliveries, logs] = await Promise.all([
      getJSON("/api/overview"), getJSON("/api/endpoints"),
      getJSON(`/api/deliveries?limit=100${filter ? `&state=${encodeURIComponent(filter)}` : ""}`),
      getJSON("/api/logs?limit=40")
    ]);
    state.overview = overview; state.endpoints = endpoints.items ?? [];
    state.deliveries = deliveries.items ?? []; state.logs = logs.items ?? [];
    byId("health-dot").className = "ok"; byId("health-text").textContent = "Operational";
    renderOverview(); renderDeliveries(); renderEndpoints(); renderLogs();
  } catch (error) {
    byId("health-dot").className = "bad"; byId("health-text").textContent = "Unavailable";
    console.error(error);
  }
}

byId("refresh").addEventListener("click", refresh);
byId("state-filter").addEventListener("change", refresh);
refresh();
setInterval(refresh, 3000);
