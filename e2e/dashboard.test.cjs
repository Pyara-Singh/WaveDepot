const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { join } = require("node:path");
const { setImmediate } = require("node:timers/promises");
const { runInNewContext } = require("node:vm");
const test = require("node:test");

const source = readFileSync(join(__dirname, "../internal/ferry/web/dashboard.js"), "utf8");

function mount(fetch) {
  const elements = new Map();
  const element = (id) => {
    if (!elements.has(id)) {
      const handlers = new Map();
      const attributes = new Map();
      elements.set(id, {
        value: "", dataset: {}, attributes, handlers,
        addEventListener: (event, callback) => handlers.set(event, callback),
        setAttribute: (name, value) => attributes.set(name, value),
        querySelectorAll: () => [],
        focus() {},
        replaceChildren() {},
      });
    }
    return elements.get(id);
  };
  runInNewContext(source, {
    fetch, AbortSignal, document: { getElementById: element },
    location: { hash: "" }, navigator: {}, performance: { now: () => 0 },
    window: { addEventListener() {} }, setInterval() {}, clearInterval() {},
  });
  return element;
}

test("retries a failed demo bootstrap and can end successive runs", async () => {
  const snapshot = {
    active: true, phase: "pilot", expected_agents: 6, expected_pilots: 1, seconds_left: 299,
    release: { id: "123456789012345", name: "update.bin", size: 1024 },
    nodes: [], promotion: { allowed: false, pilots: 1, staged: 0 },
    origin_bytes: 0, chunk_count: 1,
  };
  let attempts = 0;
  let launches = 0;
  let ends = 0;
  const element = mount(async (path, { method }) => {
    assert.equal(path, "/api/demo");
    switch (method) {
      case "GET":
        if (++attempts === 1) throw new Error("temporary offline");
        return Response.json({ active: false });
      case "POST":
        launches++;
        return Response.json(snapshot);
      case "DELETE":
        ends++;
        return new Response(null, { status: 204 });
      default:
        assert.fail(method);
    }
  });
  await setImmediate();
  assert.equal(element("demo-landing").hidden, false);
  assert.equal(element("access").hidden, true);
  assert.match(element("feedback").textContent, /retry/i);
  for (let run = 0; run < 2; run++) {
    await element("start-demo").handlers.get("click")();
    assert.equal(element("online").textContent, "0 / 6");
    assert.equal(element("staged").textContent, "0 / 6");
    assert.equal(element("pilot-count").textContent, "0 / 1 staged");
    assert.equal(element("stable-count").textContent, "0 / 5 staged");
    assert.equal(element("demo-expiry").textContent, "Session expires in 4:59");
    assert.equal(element("transfer-bar").attributes.get("aria-label"), "Percentage delivered by loopback peers");
    assert.equal(element("disconnect").disabled, false);
    await element("disconnect").handlers.get("click")();
    assert.equal(element("demo-landing").hidden, false);
    assert.equal(element("disconnect").disabled, false);
  }
  assert.equal(launches, 2);
  assert.equal(ends, 2);
});

test("standalone coordinators show operator sign-in", async () => {
  const element = mount(async () => new Response("not found", { status: 404 }));
  await setImmediate();
  assert.equal(element("demo-landing").hidden, true);
  assert.equal(element("access").hidden, false);
});

test("verified cache bytes stay separate from network traffic", async () => {
  const snapshot = {
    phase: "pilot", release: { id: "123456789012345", name: "update.bin", size: 4096 },
    nodes: [{ id: "seed", site: "lab", ring: "pilot", online: true, state: "staged", cache_bytes: 3072, peer_bytes: 0 }],
    promotion: { allowed: true, pilots: 1, staged: 1 }, origin_bytes: 1024, chunk_count: 4,
  };
  const element = mount(async (path) => path === "/api/demo"
    ? new Response("not found", { status: 404 }) : Response.json(snapshot));
  await setImmediate();
  element("search").value = "no matching rows";
  await element("connect").handlers.get("submit")({ preventDefault() {} });
  assert.equal(element("cache-summary").textContent, "3.0 KiB reused from verified local chunks.");
  assert.equal(element("transfer-origin").textContent, "1.0 KiB");
  assert.equal(element("transfer-peers").textContent, "0 B");
  assert.equal(element("transfer-bar").value, 0);
});
