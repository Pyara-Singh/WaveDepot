"use strict";

const element = (id) => document.getElementById(id);
const feedback = element("feedback");
let token = "";
let timer;
let refreshing = false;

function formatBytes(bytes) {
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let value = bytes;
  let index = 0;
  while (value >= 1024 && index < units.length - 1) {
    value /= 1024;
    index++;
  }
  return `${value.toFixed(index === 0 ? 0 : 1)} ${units[index]}`;
}

async function request(path, method = "GET") {
  const response = await fetch(`/api/${path}`, {
    method,
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok) {
    const message = response.status === 401 ? "Check the coordinator admin token." : `Coordinator returned HTTP ${response.status}.`;
    throw new Error(message);
  }
  return response.json();
}

function render(status) {
  element("artifact").textContent = status.release.name;
  element("phase").textContent = status.phase === "pilot" ? "Pilot ring" : "All rings";
  element("details").textContent = `${formatBytes(status.release.size)} · ${status.chunk_count} chunks · ${status.release.id.slice(0, 12)}`;
  element("promote").hidden = status.phase !== "pilot";
  element("online").textContent = `${status.nodes.filter((node) => node.online).length} / ${status.nodes.length}`;
  element("staged").textContent = status.nodes.filter((node) => node.state === "staged").length;
  element("origin").textContent = formatBytes(status.origin_bytes);
  element("peers").textContent = formatBytes(status.nodes.reduce((total, node) => total + node.peer_bytes, 0));
  element("empty").hidden = status.nodes.length > 0;
  element("fleet-table").hidden = status.nodes.length === 0;

  const rows = status.nodes.map((node) => {
    const row = document.createElement("tr");
    const state = node.online ? node.state : "offline";
    const labels = ["id", "site", "ring"].map((property) => node[property]);
    const values = [...labels, state, `${node.ready} / ${status.chunk_count}`, formatBytes(node.peer_bytes), node.peer_failures];
    for (const value of values) {
      const cell = row.insertCell();
      cell.textContent = value;
    }
    row.cells[3].className = state;
    return row;
  });
  element("nodes").replaceChildren(...rows);
}

async function refresh() {
  if (refreshing) return;
  refreshing = true;
  try {
    render(await request("status"));
    element("rollout").hidden = false;
    element("connect").hidden = true;
    feedback.textContent = "";
  } catch (error) {
    feedback.textContent = error.message;
  } finally {
    refreshing = false;
  }
}

element("connect").addEventListener("submit", async (event) => {
  event.preventDefault();
  token = element("token").value.trim();
  await refresh();
  if (!element("rollout").hidden) {
    element("token").value = "";
    clearInterval(timer);
    timer = setInterval(refresh, 1500);
  }
});

element("promote").addEventListener("click", async (event) => {
  const button = event.currentTarget;
  button.disabled = true;
  try {
    await request("promote", "POST");
    await refresh();
  } catch (error) {
    feedback.textContent = error.message;
  } finally {
    button.disabled = false;
  }
});
