// KafLens dashboard — intentionally framework-free.
// The complexity in this project lives on the backend; the UI is a thin
// presentation layer that consumes REST + WebSocket.

const CLUSTER = "local";
const API = "/api/v1/clusters/" + CLUSTER;
const TAIL_MAX = 200;

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

document.getElementById("cluster-name").textContent = CLUSTER;

// --- tabs -----------------------------------------------------------------
$$(".tab").forEach((btn) => {
  btn.addEventListener("click", () => {
    $$(".tab").forEach((b) => b.classList.toggle("active", b === btn));
    const target = "tab-" + btn.dataset.tab;
    $$(".tab-panel").forEach((p) => p.classList.toggle("active", p.id === target));
  });
});

// --- helpers --------------------------------------------------------------
async function getJSON(path) {
  const r = await fetch(path);
  if (!r.ok) throw new Error(path + " -> " + r.status);
  return r.json();
}
function fmt(n) {
  if (n == null) return "—";
  if (Math.abs(n) >= 1e6) return (n / 1e6).toFixed(2) + "M";
  if (Math.abs(n) >= 1e3) return (n / 1e3).toFixed(2) + "k";
  return Number(n).toLocaleString();
}
function tsShort(ts) {
  const d = new Date(ts);
  return d.toLocaleTimeString();
}

// --- overview cards -------------------------------------------------------
async function refreshOverview() {
  try {
    const [brokers, topics, groups, incidents] = await Promise.all([
      getJSON(API + "/brokers"),
      getJSON(API + "/topics"),
      getJSON(API + "/consumer-groups"),
      getJSON(API + "/incidents?status=open&limit=200"),
    ]);

    const controller = brokers.find((b) => b.is_controller);
    $("#brokers").innerHTML =
      `<div class="k">count</div><div class="big">${brokers.length}</div>` +
      `<div class="k">controller</div><div>${controller ? `broker ${controller.broker_id}` : "—"}</div>`;

    const totalPartitions = topics.reduce((a, t) => a + t.partitions, 0);
    $("#topics-summary").innerHTML =
      `<div class="k">topics</div><div class="big">${topics.length}</div>` +
      `<div class="k">partitions</div><div>${totalPartitions}</div>`;

    const stable = groups.filter((g) => g.state === "Stable").length;
    $("#groups-summary").innerHTML =
      `<div class="k">groups</div><div class="big">${groups.length}</div>` +
      `<div class="k">stable</div><div>${stable}</div>`;

    const crit = incidents.filter((i) => i.severity === "critical").length;
    const warn = incidents.filter((i) => i.severity === "warning").length;
    $("#incidents-summary").innerHTML =
      `<div class="k">open</div><div class="big">${incidents.length}</div>` +
      `<div class="k">critical</div><div class="sev-critical">${crit}</div>` +
      `<div class="k">warning</div><div class="sev-warning">${warn}</div>`;
  } catch (e) {
    console.warn("overview refresh failed", e);
  }
}

// --- lag ------------------------------------------------------------------
async function refreshLag() {
  try {
    const rows = await getJSON(API + "/lag");
    const tb = $("#lag-table tbody");
    tb.innerHTML = "";
    rows.sort((a, b) => b.lag - a.lag);
    for (const r of rows) {
      const tr = document.createElement("tr");
      tr.innerHTML =
        `<td>${r.group_id}</td><td>${r.topic}</td><td class="num">${fmt(r.lag)}</td><td>${tsShort(r.ts)}</td>`;
      tb.appendChild(tr);
    }
  } catch (e) { console.warn(e); }
}

// --- throughput -----------------------------------------------------------
async function refreshThroughput() {
  try {
    const rows = await getJSON(API + "/throughput?since=5m&bucket=30s");
    const byTopic = new Map();
    for (const r of rows) {
      if (!byTopic.has(r.topic)) byTopic.set(r.topic, []);
      byTopic.get(r.topic).push(r);
    }
    const tb = $("#throughput-table tbody");
    tb.innerHTML = "";
    const sorted = Array.from(byTopic.entries()).sort((a, b) => a[0].localeCompare(b[0]));
    for (const [topic, points] of sorted) {
      const rates = points.map((p) => p.messages_per_sec);
      const latest = rates[rates.length - 1] || 0;
      const peak = rates.reduce((m, v) => (v > m ? v : m), 0);
      const avg  = rates.length ? rates.reduce((a, v) => a + v, 0) / rates.length : 0;
      const tr = document.createElement("tr");
      tr.innerHTML =
        `<td>${topic}</td><td class="num">${latest.toFixed(1)}</td>` +
        `<td class="num">${peak.toFixed(1)}</td><td class="num">${avg.toFixed(1)}</td>`;
      tb.appendChild(tr);
    }
  } catch (e) { console.warn(e); }
}

// --- partitions -----------------------------------------------------------
async function refreshPartitions() {
  try {
    const rows = await getJSON(API + "/partition-load?since=5m");
    const max = rows.reduce((m, r) => (r.messages_in > m ? r.messages_in : m), 0);
    const tb = $("#partitions-table tbody");
    tb.innerHTML = "";
    for (const r of rows.slice(0, 50)) {
      const heat = max > 0 ? Math.max(4, Math.round((r.messages_in / max) * 200)) : 0;
      const tr = document.createElement("tr");
      tr.innerHTML =
        `<td>${r.topic}</td><td class="num">${r.partition}</td>` +
        `<td class="num">${fmt(r.messages_in)}</td>` +
        `<td><span class="heat" style="width:${heat}px"></span></td>`;
      tb.appendChild(tr);
    }
  } catch (e) { console.warn(e); }
}

// --- incidents ------------------------------------------------------------
async function refreshIncidents() {
  try {
    const status = $("#incidents-filter").value;
    const url = API + "/incidents?limit=100" + (status ? "&status=" + status : "");
    const rows = await getJSON(url);
    const tb = $("#incidents-table tbody");
    tb.innerHTML = "";
    for (const r of rows) {
      const tr = document.createElement("tr");
      tr.innerHTML =
        `<td>${r.kind}</td>` +
        `<td class="sev-${r.severity}">${r.severity}</td>` +
        `<td>${r.subject}</td>` +
        `<td>${r.summary}</td>` +
        `<td>${r.status}</td>` +
        `<td>${tsShort(r.opened_at)}</td>` +
        `<td>${r.status === "open" ? `<button data-ack="${r.id}">ack</button>` : ""}</td>`;
      tb.appendChild(tr);
    }
    $$("#incidents-table button[data-ack]").forEach((b) =>
      b.addEventListener("click", async () => {
        await fetch(API + "/incidents/" + b.dataset.ack + "/ack", { method: "POST" });
        refreshIncidents();
      }),
    );
  } catch (e) { console.warn(e); }
}
$("#incidents-refresh").addEventListener("click", refreshIncidents);
$("#incidents-filter").addEventListener("change", refreshIncidents);

// --- websocket tail -------------------------------------------------------
let lastUpdateTs = 0;
const tail = $("#event-tail");
const tailBuf = [];
function appendTail(line) {
  tailBuf.push(line);
  if (tailBuf.length > TAIL_MAX) tailBuf.shift();
  tail.textContent = tailBuf.join("\n");
  tail.scrollTop = tail.scrollHeight;
}

function connectWS() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws`);
  $("#ws-status").textContent = "ws: connecting";
  $("#ws-status").className = "pill pill-down";

  ws.onopen = () => {
    $("#ws-status").textContent = "ws: connected";
    $("#ws-status").className = "pill pill-up";
    appendTail("[" + new Date().toLocaleTimeString() + "] connected");
  };
  ws.onmessage = (m) => {
    try {
      const evt = JSON.parse(m.data);
      lastUpdateTs = Date.now();
      $("#last-update").textContent = "last event: " + new Date(evt.ts || Date.now()).toLocaleTimeString();
      let line;
      if (evt.type === "snapshot") {
        const p = evt.payload || {};
        line = `snapshot brokers=${(p.brokers||[]).length} topics=${(p.topics||[]).length} groups=${(p.consumer_groups||[]).length} lag_rows=${(p.lags||[]).length}`;
      } else if (evt.type === "incident") {
        const p = evt.payload || {};
        line = `incident ${p.severity || ""} ${p.kind || ""} :: ${p.subject || ""} — ${p.summary || ""}`;
      } else {
        line = m.data.slice(0, 240);
      }
      appendTail("[" + new Date().toLocaleTimeString() + "] " + line);

      // Cheap refresh: re-pull anything the snapshot would have changed.
      if (evt.type === "snapshot") {
        refreshOverview();
      } else if (evt.type === "incident") {
        refreshOverview();
        refreshIncidents();
      }
    } catch (e) {
      appendTail("parse-err " + e.message);
    }
  };
  ws.onclose = () => {
    $("#ws-status").textContent = "ws: disconnected";
    $("#ws-status").className = "pill pill-down";
    setTimeout(connectWS, 2000);
  };
  ws.onerror = () => { /* onclose will fire after */ };
}

// --- main poll loop -------------------------------------------------------
async function refreshAll() {
  await Promise.all([
    refreshOverview(),
    refreshLag(),
    refreshThroughput(),
    refreshPartitions(),
    refreshIncidents(),
  ]);
}
refreshAll();
setInterval(refreshAll, 10000);
connectWS();
