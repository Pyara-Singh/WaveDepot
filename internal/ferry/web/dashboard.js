"use strict";

const element = (id) => document.getElementById(id);
const search = element("search");
const ringFilter = element("ring-filter");
const promotionDialog = element("promotion-dialog");
const promotionButton = element("promote");
const confirmPromotion = element("confirm-promotion");
const cancelPromotion = element("cancel-promotion");
let session;
let status;
let demoAvailable;
let startingDemo = false;
let endingDemo = false;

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

function message(id, text = "") {
  const banner = element(id);
  banner.textContent = text;
  banner.hidden = !text;
}

function setConnection(state, label) {
  const connection = element("connection");
  connection.dataset.state = state;
  connection.textContent = label;
}

function showRollout(connected) {
  const demo = session?.mode === "demo";
  element("access").hidden = connected || demoAvailable !== false;
  element("demo-landing").hidden = connected || demoAvailable !== true;
  element("demo-context").hidden = !connected || !demo;
  for (const id of ["rollout", "disconnect", "navigation"]) {
    element(id).hidden = !connected;
  }
  element("disconnect").textContent = demo ? "End demo" : "Disconnect";
  element("disconnect").disabled = demo && (startingDemo || endingDemo);
}

async function request(path, token, method = "GET") {
  const response = await fetch(`/api/${path}`, {
    method,
    headers: { Authorization: `Bearer ${token}` },
    cache: "no-store",
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok) {
    if (response.status === 401) {
      throw new Error("Check the coordinator admin token.");
    }
    if (path === "promote" && response.status === 409) {
      throw new Error((await response.text()).trim());
    }
    throw new Error(`Coordinator returned HTTP ${response.status}.`);
  }
  return response.json();
}

async function demoRequest(path = "", method = "GET") {
  const response = await fetch(`/api/demo${path}`, {
    method, credentials: "same-origin", cache: "no-store", signal: AbortSignal.timeout(12000),
  });
  if (!response.ok) {
    const detail = response.headers.get("Content-Type")?.startsWith("text/plain")
      ? (await response.text()).trim() : "";
    const error = new Error(detail || "The demo is temporarily unavailable. Try again shortly.");
    error.status = response.status;
    throw error;
  }
  if (response.status !== 204) return response.json();
}

function render(next) {
  status = next;
  const { release, phase, nodes, origin_bytes: originBytes, chunk_count: chunks } = status;
  const peerBytes = nodes.reduce((total, node) => total + node.peer_bytes, 0);
  const cacheBytes = nodes.reduce((total, node) => total + (node.cache_bytes ?? 0), 0);
  const staged = nodes.filter((node) => node.state === "staged" && node.online);
  const online = nodes.filter((node) => node.online).length;
  const demo = session?.mode === "demo";
  const expected = demo ? next.expected_agents : nodes.length;

  element("artifact").textContent = release.name;
  const wavesEnabled = next.sites?.some((site) => site.wave_size > 0);
  element("phase").textContent = phase === "pilot" ? "Pilot ring" : wavesEnabled ? "Stable rollout" : "All rings";
  element("promotion-description").textContent = wavesEnabled
    ? "After you confirm, each site will stage a seed before releasing its stable agents in waves."
    : "Stable agents can begin downloading this update as soon as you confirm.";
  element("release-size").textContent = formatBytes(release.size);
  element("release-chunks").textContent = `${chunks} ${chunks === 1 ? "chunk" : "chunks"}`;
  element("release-id").textContent = release.id.slice(0, 12);
  element("release-id").title = release.id;
  renderPromotion();
  element("online").textContent = `${online} / ${expected}`;
  element("staged").textContent = `${staged.length} / ${expected}`;
  element("origin").textContent = formatBytes(originBytes);
  element("peers").textContent = formatBytes(peerBytes);
  element("peer-card-label").textContent = demo ? "Loopback peers delivered" : "LAN peers delivered";
  element("peer-legend-label").textContent = demo ? "Loopback peers" : "LAN peers";

  const total = originBytes + peerBytes;
  const share = total ? (peerBytes / total) * 100 : 0;
  const meter = element("transfer-bar");
  meter.hidden = !total;
  meter.value = share;
  meter.setAttribute("aria-label", `Percentage delivered by ${demo ? "loopback" : "LAN"} peers`);
  element("transfer-summary").textContent = total
    ? `${Math.round(share)}% of transferred bytes came from ${demo ? "loopback" : "LAN"} peers.`
    : cacheBytes ? "No network transfers yet." : "Waiting for the first transfer.";
  message("cache-summary", cacheBytes ? `${formatBytes(cacheBytes)} reused from verified local chunks.` : "");
  element("transfer-origin").textContent = formatBytes(originBytes);
  element("transfer-peers").textContent = formatBytes(peerBytes);
  if (demo) {
    session.deadline = performance.now() + next.seconds_left * 1000;
    renderCountdown();
    renderDemoResult(staged.length);
  }

  for (const ring of ["pilot", "stable"]) {
    const count = demo
      ? (ring === "pilot" ? next.expected_pilots : expected - next.expected_pilots)
      : nodes.filter((node) => node.ring === ring).length;
    const ready = staged.filter((node) => node.ring === ring).length;
    const progress = element(`${ring}-progress`);
    progress.max = Math.max(1, count);
    progress.value = ready;
    element(`${ring}-count`).textContent = `${ready} / ${count} staged`;
  }
  renderSites(next.sites ?? []);
  renderFleet();
}

function renderCountdown() {
  const seconds = Math.max(0, Math.ceil((session.deadline - performance.now()) / 1000));
  const clock = `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}`;
  element("demo-expiry").textContent = seconds ? `Session expires in ${clock}` : "Session expired";
}

function renderDemoResult(staged) {
  const complete = status.phase === "all" && staged === status.expected_agents;
  const step = element("demo-step");
  if (complete) {
    step.textContent = `Complete · all ${staged} agents verified and staged the update.`;
  } else if (status.phase === "all") {
    step.textContent = "Site seeds and stable waves are downloading and verifying their chunks.";
  } else if (status.promotion.allowed) {
    step.textContent = "Pilot verified. Release to the stable ring to continue.";
  } else {
    step.textContent = "The pilot is downloading and verifying the update.";
  }
  const baseline = status.expected_agents * status.release.size;
  const avoided = baseline - status.origin_bytes;
  const savings = avoided >= 0
    ? `${formatBytes(avoided)} less (${Math.round(100 * avoided / baseline)}% reduction)`
    : `${formatBytes(-avoided)} more`;
  message("demo-savings", complete ? `Origin sent ${savings} versus ${formatBytes(baseline)} for direct downloads.` : "");
}

function renderSites(sites) {
  element("site-rollout").hidden = sites.length === 0;
  const rows = sites.map((site) => {
    const row = document.createElement("tr");
    const seedState = site.seed_ready ? "ready" : site.seed_online ? "warming" : "offline";
    const seed = site.seed ? `${site.seed} (${seedState})` : "—";
    const streams = site.origin_limit ? `${site.origin_in_flight} / ${site.origin_limit}` : site.origin_in_flight;
    const values = [site.site, seed, site.wave || "—", site.queued, streams, site.origin_peak, formatBytes(site.origin_bytes)];
    values.forEach((value, index) => {
      const cell = row.insertCell();
      cell.textContent = value;
      if (index >= 3) cell.className = "numeric";
    });
    return row;
  });
  element("site-rows").replaceChildren(...rows);
}

function renderPromotion() {
  const readiness = status.promotion;
  element("promotion-controls").hidden = status.phase !== "pilot";
  promotionButton.disabled = !readiness.allowed;
  confirmPromotion.disabled = !readiness.allowed || Boolean(session?.promoting);
  element("promotion-readiness").textContent = readiness.pilots
    ? `${readiness.staged} / ${readiness.pilots} pilots online and staged`
    : "Waiting for a pilot agent.";
  if (promotionDialog.open && status.phase !== "pilot") {
    promotionDialog.close();
  } else if (promotionDialog.open && !readiness.allowed) {
    message("promotion-feedback", "Wait for all pilot agents to be online and staged.");
  }
}

function renderFleet() {
  if (!status) return;
  const query = search.value.trim().toLowerCase();
  const ring = ringFilter.value;
  const visible = status.nodes.filter((node) =>
    (!ring || node.ring === ring) &&
    (!query || node.id.toLowerCase().includes(query) || node.site.toLowerCase().includes(query))
  );
  const count = session?.mode === "demo" ? status.expected_agents : status.nodes.length;
  element("fleet-count").textContent = query || ring ? `Showing ${visible.length} of ${count} agents` : `${count} enrolled`;
  const empty = element("empty");
  empty.textContent = status.nodes.length ? "No agents match your filters." : "Waiting for agents to check in.";
  empty.hidden = visible.length !== 0;
  element("fleet-table").hidden = visible.length === 0;
  element("nodes").replaceChildren(...visible.map((node) => fleetRow(node, status.chunk_count)));
}

function agentState(node, total) {
  if (!node.online) return "offline";
  if (node.state === "downloading" && node.ready === total) return "assembling";
  return node.state;
}

function fleetRow(node, total) {
  const row = document.createElement("tr");
  for (const [value, className] of [[node.id, "agent-name"], [node.site, "site-name"]]) {
    const text = document.createElement("span");
    text.className = className;
    text.textContent = value;
    text.title = value;
    row.insertCell().append(text);
  }
  row.insertCell().textContent = node.ring === "pilot" ? "Pilot" : "Stable";

  const state = agentState(node, total);
  const label = document.createElement("span");
  label.className = `state ${state}`;
  label.textContent = state[0].toUpperCase() + state.slice(1);
  row.insertCell().append(label);

  const chunkCell = row.insertCell();
  const progress = document.createElement("div");
  progress.className = "chunk-progress";
  const meter = document.createElement("progress");
  meter.className = "meter";
  meter.max = Math.max(1, total);
  meter.value = node.ready;
  meter.setAttribute("aria-hidden", "true");
  progress.append(meter, `${node.ready} / ${total}`);
  chunkCell.append(progress);

  for (const value of [formatBytes(node.peer_bytes), node.peer_failures]) {
    const cell = row.insertCell();
    cell.className = "numeric";
    cell.textContent = value;
  }
  return row;
}

function refresh(current) {
  if (!current.pending) {
    current.pending = refreshStatus(current).finally(() => { current.pending = null; });
  }
  return current.pending;
}

async function refreshStatus(current) {
  try {
    const next = current.mode === "demo" ? await demoRequest() : await request("status", current.token);
    if (current !== session) return false;
    if (current.mode === "demo" && !next.active) {
      resetSession();
      message("feedback", "This demo has expired. Run a new demo to continue.");
      return false;
    }
    render(next);
    showRollout(true);
    setConnection("connected", current.mode === "demo" ? "Demo connected" : "Connected");
    message("feedback");
    return true;
  } catch (error) {
    if (current === session) {
      if (current.mode === "demo" && error.status === 410) {
        resetSession();
        message("feedback", error.message);
        return false;
      }
      setConnection(status ? "reconnecting" : "disconnected", status ? "Reconnecting" : "Disconnected");
      message(status || current.mode === "demo" ? "feedback" : "login-feedback", error.message);
    }
    return false;
  }
}

element("connect").addEventListener("submit", async (event) => {
  event.preventDefault();
  const input = element("token");
  const button = element("connect-button");
  if (button.disabled) return;
  const current = { token: input.value.trim() };
  session = current;
  button.disabled = true;
  message("login-feedback");
  setConnection("disconnected", "Connecting");
  try {
    if (await refresh(current)) {
      input.value = "";
      current.timer = setInterval(() => refresh(current), 1500);
      element("rollout-title").focus();
      if (location.hash === "#fleet") element("fleet").scrollIntoView();
    }
  } finally {
    button.disabled = false;
  }
});

function resetSession() {
  clearInterval(session?.timer);
  clearInterval(session?.countdown);
  session = undefined;
  status = undefined;
  search.value = "";
  ringFilter.value = "";
  element("nodes").replaceChildren();
  if (promotionDialog.open) promotionDialog.close();
  message("feedback");
  message("promotion-feedback");
  showRollout(false);
  setConnection("disconnected", "Disconnected");
  element(demoAvailable ? "start-demo" : "token").focus();
}

element("disconnect").addEventListener("click", async () => {
  if (session?.mode !== "demo") {
    resetSession();
    return;
  }
  if (startingDemo || endingDemo) return;
  const current = session;
  endingDemo = true;
  element("disconnect").disabled = true;
  element("restart-demo").disabled = true;
  try {
    await demoRequest("", "DELETE");
    if (session === current) resetSession();
  } catch (error) {
    if (session === current) message("feedback", error.message);
  } finally {
    endingDemo = false;
    element("disconnect").disabled = false;
    element("restart-demo").disabled = false;
  }
});

promotionButton.addEventListener("click", () => {
  message("promotion-feedback");
  promotionDialog.showModal();
});

promotionDialog.addEventListener("cancel", (event) => {
  if (session?.promoting) event.preventDefault();
});

confirmPromotion.addEventListener("click", async () => {
  const current = session;
  current.promoting = true;
  confirmPromotion.disabled = true;
  cancelPromotion.disabled = true;
  message("promotion-feedback");
  try {
    if (current.mode === "demo") await demoRequest("/promote", "POST");
    else await request("promote", current.token, "POST");
    promotionDialog.close();
    await current.pending;
    if (current === session) await refresh(current);
  } catch (error) {
    if (current === session && current.mode === "demo" && error.status === 410) {
      resetSession();
      message("feedback", error.message);
    } else if (current === session) {
      message("promotion-feedback", error.message);
    }
  } finally {
    current.promoting = false;
    cancelPromotion.disabled = false;
    if (current === session) renderPromotion();
  }
});

function attachDemo(snapshot) {
  const current = { mode: "demo" };
  session = current;
  render(snapshot);
  showRollout(true);
  setConnection("connected", "Demo connected");
  current.timer = setInterval(() => refresh(current), 1500);
  current.countdown = setInterval(renderCountdown, 1000);
  element("rollout-title").focus();
}

async function launchDemo() {
  if (startingDemo || endingDemo) return;
  startingDemo = true;
  element("start-demo").disabled = true;
  element("restart-demo").disabled = true;
  message("feedback");
  try {
    if (session?.mode === "demo") {
      await demoRequest("", "DELETE");
      resetSession();
    }
    setConnection("disconnected", "Starting demo");
    await withDemoSession(async () => {
      await demoRequest();
      attachDemo(await demoRequest("", "POST"));
    });
  } catch (error) {
    if (!session) setConnection("disconnected", "Disconnected");
    message("feedback", error.message);
  } finally {
    startingDemo = false;
    element("start-demo").disabled = false;
    element("restart-demo").disabled = false;
    element("disconnect").disabled = false;
  }
}

function withDemoSession(action) {
  return navigator.locks ? navigator.locks.request("wavedepot-demo-session", action) : action();
}

async function loadDemoEntry() {
  setConnection("disconnected", "Checking demo availability");
  try {
    const snapshot = await withDemoSession(() => demoRequest());
    demoAvailable = true;
    element("back-to-demo").hidden = false;
    if (session) return;
    if (snapshot.active) attachDemo(snapshot);
    else resetSession();
  } catch (error) {
    if (session) return;
    demoAvailable = error.status !== 404;
    element("back-to-demo").hidden = !demoAvailable;
    resetSession();
    if (demoAvailable) {
      message("feedback", error.status === 410 ? error.message : "The demo could not initialize. Select Run interactive demo to retry.");
    }
  }
}

element("start-demo").addEventListener("click", launchDemo);
element("restart-demo").addEventListener("click", launchDemo);
element("operator-entry").addEventListener("click", () => {
  message("feedback");
  element("demo-landing").hidden = true;
  element("access").hidden = false;
  element("token").focus();
});
element("back-to-demo").addEventListener("click", () => {
  message("login-feedback");
  showRollout(false);
  element("start-demo").focus();
});

function markNavigation() {
  const active = location.hash === "#fleet" ? "#fleet" : "#main";
  for (const link of element("navigation").querySelectorAll("a")) {
    if (link.getAttribute("href") === active) link.setAttribute("aria-current", "location");
    else link.removeAttribute("aria-current");
  }
}

search.addEventListener("input", renderFleet);
ringFilter.addEventListener("change", renderFleet);
window.addEventListener("hashchange", markNavigation);
markNavigation();
loadDemoEntry();
