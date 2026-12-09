/**
 * Self-contained real-time Cluster Control Plane & QuePaxa Observability UI
 * served at `GET /__beamflare/dashboard` on any BEAM node in the cluster.
 */
export const renderDashboardHtml = (): string => `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>Beamflare — BEAM Durable Objects & QuePaxa Control Plane</title>
<style>
  :root {
    --bg: #0b0d12;
    --surface: #131720;
    --surface-2: #191f2c;
    --border: #252d3d;
    --text: #e6eaf2;
    --muted: #8b95a9;
    --orange: #f6821f;
    --green: #22c55e;
    --cyan: #38bdf8;
    --violet: #a78bfa;
    --red: #ef4444;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    --sans: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", sans-serif;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    font-size: 14px;
    line-height: 1.5;
    padding: 24px;
    max-width: 1440px;
    margin: 0 auto;
  }
  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding-bottom: 20px;
    border-bottom: 1px solid var(--border);
    margin-bottom: 24px;
    flex-wrap: wrap;
    gap: 12px;
  }
  .brand { display: flex; align-items: center; gap: 12px; }
  .logo {
    width: 36px; height: 36px; border-radius: 8px;
    background: linear-gradient(135deg, var(--orange), #fb923c);
    display: flex; align-items: center; justify-content: center;
    font-weight: 800; color: #0b0d12; font-size: 18px;
  }
  h1 { font-size: 20px; font-weight: 700; letter-spacing: -0.02em; }
  .subtitle { color: var(--muted); font-size: 12px; font-family: var(--mono); }
  .pill {
    display: inline-flex; align-items: center; gap: 6px;
    padding: 4px 10px; border-radius: 999px;
    font-size: 12px; font-family: var(--mono); font-weight: 600;
    background: var(--surface); border: 1px solid var(--border);
  }
  .dot { width: 8px; height: 8px; border-radius: 50%; background: var(--green); }
  .dot.offline { background: var(--red); }
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
    gap: 14px;
    margin-bottom: 24px;
  }
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px;
  }
  .kpi-label { color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; font-weight: 600; }
  .kpi-value { font-size: 26px; font-weight: 700; font-family: var(--mono); margin-top: 6px; }
  .kpi-sub { font-size: 11px; color: var(--muted); margin-top: 4px; font-family: var(--mono); }
  .grid-2 { display: grid; grid-template-columns: 1.15fr 1fr; gap: 18px; margin-bottom: 20px; }
  @media (max-width: 980px) { .grid-2 { grid-template-columns: 1fr; } }
  .section-title {
    display: flex; align-items: center; justify-content: space-between;
    margin-bottom: 12px; font-size: 13px; font-weight: 700; text-transform: uppercase;
    letter-spacing: 0.05em; color: var(--muted);
  }
  .node-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 12px; }
  .node-card {
    background: var(--surface-2); border: 1px solid var(--border);
    border-radius: 8px; padding: 14px;
  }
  .node-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; }
  .node-name { font-family: var(--mono); font-weight: 700; font-size: 13px; color: var(--text); }
  .node-meta { font-family: var(--mono); font-size: 11px; color: var(--muted); margin-bottom: 10px; }
  .bar-track {
    height: 8px; background: #0e1118; border-radius: 4px; overflow: hidden;
    display: flex; margin: 6px 0;
  }
  .bar-p0 { background: var(--cyan); height: 100%; transition: width 0.25s ease; }
  .bar-p2 { background: var(--violet); height: 100%; transition: width 0.25s ease; }
  .bar-legend { display: flex; justify-content: space-between; font-size: 11px; font-family: var(--mono); color: var(--muted); }
  table { width: 100%; border-collapse: collapse; font-size: 12px; font-family: var(--mono); }
  th, td { text-align: left; padding: 8px 10px; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 600; font-size: 11px; text-transform: uppercase; }
  tr:last-child td { border-bottom: none; }
  .badge {
    display: inline-block; padding: 2px 7px; border-radius: 4px;
    font-size: 10px; font-weight: 700; font-family: var(--mono); text-transform: uppercase;
  }
  .b-http { background: rgba(56,189,248,0.16); color: var(--cyan); }
  .b-quepaxa { background: rgba(167,139,250,0.16); color: var(--violet); }
  .b-deploy { background: rgba(246,130,31,0.18); color: var(--orange); }
  .b-do_spawn { background: rgba(34,197,94,0.16); color: var(--green); }
  .b-error { background: rgba(239,68,68,0.18); color: var(--red); }
  .toolbar { display: flex; gap: 6px; flex-wrap: wrap; align-items: center; }
  button {
    background: var(--surface-2); color: var(--text); border: 1px solid var(--border);
    padding: 5px 10px; border-radius: 6px; font-size: 12px; cursor: pointer;
    font-family: var(--mono);
  }
  button:hover { border-color: var(--orange); }
  button.active { background: var(--orange); color: #0b0d12; border-color: var(--orange); font-weight: 700; }
  input, select {
    background: var(--bg); color: var(--text); border: 1px solid var(--border);
    padding: 6px 10px; border-radius: 6px; font-family: var(--mono); font-size: 12px;
  }
  .tester { display: flex; gap: 8px; margin-bottom: 12px; flex-wrap: wrap; }
  .tester input { flex: 1; min-width: 180px; }
  .tester-out {
    background: var(--bg); border: 1px solid var(--border); border-radius: 6px;
    padding: 8px 10px; font-family: var(--mono); font-size: 11px; color: var(--cyan);
    max-height: 84px; overflow: auto; white-space: pre-wrap; margin-bottom: 14px;
  }
  .stream {
    background: var(--bg); border: 1px solid var(--border); border-radius: 8px;
    height: 360px; overflow-y: auto; padding: 8px; font-family: var(--mono); font-size: 11.5px;
  }
  .ev-row {
    display: grid; grid-template-columns: 74px 72px 150px 1fr;
    gap: 8px; padding: 5px 6px; border-bottom: 1px solid rgba(37,45,61,0.5);
    align-items: center;
  }
  .ev-row:hover { background: rgba(255,255,255,0.02); }
  .ev-time { color: var(--muted); }
  .ev-node { color: var(--orange); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .ev-msg { color: var(--text); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .empty { color: var(--muted); font-family: var(--mono); font-size: 12px; padding: 14px 6px; }
</style>
</head>
<body>
  <header>
    <div class="brand">
      <div class="logo">BF</div>
      <div>
        <h1>Beamflare Control Plane</h1>
        <div class="subtitle">Self-Hosted Cloudflare Durable Objects • OTP 29 BEAM • QuePaxa Consensus (ETS + DETS)</div>
      </div>
    </div>
    <div style="display:flex;gap:10px;align-items:center;">
      <div class="pill"><span id="ws-dot" class="dot"></span><span id="ws-label">WS connecting…</span></div>
      <div class="pill" id="engine-pill">storage: …</div>
    </div>
  </header>

  <section class="kpi-grid">
    <div class="card">
      <div class="kpi-label">Live BEAM Nodes</div>
      <div class="kpi-value" id="kpi-nodes">—</div>
      <div class="kpi-sub" id="kpi-quorum">quorum —</div>
    </div>
    <div class="card">
      <div class="kpi-label">Active Durable Objects</div>
      <div class="kpi-value" id="kpi-dos">—</div>
      <div class="kpi-sub" id="kpi-spawned">spawned —</div>
    </div>
    <div class="card">
      <div class="kpi-label">QuePaxa Log Slot</div>
      <div class="kpi-value" id="kpi-slot">—</div>
      <div class="kpi-sub" id="kpi-phases">P0: 0 • P2: 0</div>
    </div>
    <div class="card">
      <div class="kpi-label">Cluster Requests</div>
      <div class="kpi-value" id="kpi-reqs">—</div>
      <div class="kpi-sub" id="kpi-hops">disterl remote hops: 0</div>
    </div>
    <div class="card">
      <div class="kpi-label">Deployed Scripts</div>
      <div class="kpi-value" id="kpi-scripts">—</div>
      <div class="kpi-sub" id="kpi-active-script">wrangler deploy ready</div>
    </div>
  </section>

  <section class="card" style="margin-bottom:20px;">
    <div class="section-title">
      <span>Distributed BEAM Cluster Topology &amp; QuePaxa Decision Breakdown</span>
      <span id="last-sync" style="font-family:var(--mono);font-size:11px;font-weight:400;"></span>
    </div>
    <div id="node-grid" class="node-grid"></div>
  </section>

  <div class="grid-2">
    <section class="card">
      <div class="section-title">
        <span>Active Durable Objects Across Cluster</span>
        <span id="do-count-badge" style="font-family:var(--mono);font-size:11px;">0 actors</span>
      </div>
      <div style="overflow-x:auto;max-height:240px;overflow-y:auto;">
        <table>
          <thead>
            <tr><th>Binding</th><th>Object ID</th><th>Owner Node</th><th>WS</th><th>DB Size</th></tr>
          </thead>
          <tbody id="do-table">
            <tr><td colspan="5" class="empty">No active Durable Objects yet.</td></tr>
          </tbody>
        </table>
      </div>

      <div class="section-title" style="margin-top:20px;">
        <span>Deployed Workers (wrangler deploy)</span>
      </div>
      <div style="overflow-x:auto;">
        <table>
          <thead>
            <tr><th>Script</th><th>Ver</th><th>DO Bindings</th><th>ETag</th></tr>
          </thead>
          <tbody id="scripts-table">
            <tr><td colspan="4" class="empty">None deployed via wrangler yet.</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <section class="card">
      <div class="section-title">
        <span>Live Cluster Tail Stream (pgBroadcast)</span>
        <div class="toolbar" id="filters">
          <button class="active" data-kind="all">All</button>
          <button data-kind="http">HTTP</button>
          <button data-kind="quepaxa">QuePaxa</button>
          <button data-kind="deploy">Deploy</button>
          <button data-kind="do_spawn">DO</button>
          <button id="clear-btn">Clear</button>
        </div>
      </div>

      <div class="tester">
        <select id="req-method"><option>GET</option><option>POST</option></select>
        <input id="req-path" value="/hello" placeholder="/path" />
        <button id="send-btn">Send Request</button>
      </div>
      <div id="tester-out" class="tester-out" style="display:none;"></div>

      <div id="event-stream" class="stream">
        <div class="empty">Waiting for live cluster events…</div>
      </div>
    </section>
  </div>

<script>
(function() {
  let activeFilter = "all";
  const allEvents = [];
  const $ = (id) => document.getElementById(id);

  function fmtTime(ts) {
    const d = new Date(ts);
    return d.toTimeString().slice(0, 8);
  }

  function escapeHtml(s) {
    return String(s).replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;");
  }

  function renderEvents() {
    const box = $("event-stream");
    const list = activeFilter === "all" ? allEvents : allEvents.filter(e => e.kind === activeFilter);
    if (list.length === 0) {
      box.innerHTML = '<div class="empty">No matching events yet…</div>';
      return;
    }
    box.innerHTML = list.slice(-120).reverse().map(ev => {
      let summary = "";
      if (ev.kind === "http") {
        summary = (ev.method || "GET") + " " + (ev.url || "/") + " -> " + (ev.status || 200) + " (" + (ev.durationMs ?? 0) + "ms)";
      } else if (ev.kind === "quepaxa") {
        summary = "slot #" + ev.slot + " • Phase " + ev.decidedPhase + (ev.decidedPhase === 0 ? " (1-RTT fast)" : " (3-RTT leaderless)") + " • " + ev.scopeKey + " (" + ev.opCount + " ops)";
      } else if (ev.kind === "deploy") {
        summary = "wrangler deploy " + ev.scriptName + " v" + ev.version + " (" + ev.beamCount + " .beam modules)";
      } else if (ev.kind === "do_spawn") {
        summary = "spawned " + ev.bindingName + ":" + String(ev.objectId || "").slice(0, 14) + "…";
      } else {
        summary = ev.message || JSON.stringify(ev.exceptions || ev);
      }
      const shortNode = String(ev.node || "").split("@")[0];
      return '<div class="ev-row">' +
        '<span class="ev-time">' + fmtTime(ev.timestamp) + '</span>' +
        '<span><span class="badge b-' + escapeHtml(ev.kind) + '">' + escapeHtml(ev.kind) + '</span></span>' +
        '<span class="ev-node" title="' + escapeHtml(ev.node) + '">' + escapeHtml(shortNode) + '</span>' +
        '<span class="ev-msg" title="' + escapeHtml(summary) + '">' + escapeHtml(summary) + '</span>' +
      '</div>';
    }).join("");
  }

  async function refreshCluster() {
    try {
      const res = await fetch("/__beamflare/cluster-status");
      if (!res.ok) return;
      const data = await res.json();
      const nodes = data.nodes || [];
      const quorum = Math.floor(nodes.length / 2) + 1;

      $("kpi-nodes").textContent = String(nodes.length);
      $("kpi-quorum").textContent = "quorum: " + quorum + " / " + nodes.length;

      let totalDos = 0, totalSpawned = 0, totalReqs = 0, totalHops = 0;
      let maxSlot = 0, sumP0 = 0, sumP2 = 0;
      const allObjects = [];
      const scriptMap = new Map();

      for (const n of nodes) {
        totalDos += n.activeObjects || 0;
        totalSpawned += n.objectsSpawned || 0;
        totalReqs += n.totalRequests || 0;
        totalHops += n.remoteHops || 0;
        if (n.quepaxa) {
          if (n.quepaxa.lastSlot > maxSlot) maxSlot = n.quepaxa.lastSlot;
          sumP0 += n.quepaxa.phase0FastDecisions || 0;
          sumP2 += n.quepaxa.phase2SlowDecisions || 0;
        }
        for (const obj of (n.objects || [])) {
          allObjects.push({ ...obj, ownerNode: n.node });
        }
        for (const sc of (n.deployedScripts || [])) {
          const prev = scriptMap.get(sc.name);
          if (!prev || sc.version > prev.version) scriptMap.set(sc.name, sc);
        }
      }

      $("engine-pill").textContent = "storage: " + (nodes[0]?.storageEngine || "sqlite");
      $("kpi-dos").textContent = String(totalDos);
      $("kpi-spawned").textContent = "total spawned: " + totalSpawned;
      $("kpi-slot").textContent = "#" + maxSlot;
      $("kpi-phases").textContent = "P0 fast: " + sumP0 + " • P2 slow: " + sumP2;
      $("kpi-reqs").textContent = String(totalReqs);
      $("kpi-hops").textContent = "disterl remote hops: " + totalHops;
      $("kpi-scripts").textContent = String(scriptMap.size);
      $("kpi-active-script").textContent = nodes[0]?.activeScript ? ("active: " + nodes[0].activeScript) : "wrangler deploy ready";
      $("last-sync").textContent = "updated " + fmtTime(Date.now());
      $("do-count-badge").textContent = allObjects.length + " live actors";

      $("node-grid").innerHTML = nodes.map(n => {
        const p0 = n.quepaxa?.phase0FastDecisions || 0;
        const p2 = n.quepaxa?.phase2SlowDecisions || 0;
        const tot = Math.max(1, p0 + p2);
        const p0Pct = Math.round((p0 / tot) * 100);
        const p2Pct = p0 + p2 === 0 ? 0 : 100 - p0Pct;
        return '<div class="node-card">' +
          '<div class="node-head">' +
            '<span class="node-name">' + escapeHtml(n.node) + '</span>' +
            '<span class="badge b-do_spawn">online</span>' +
          '</div>' +
          '<div class="node-meta">' + escapeHtml(n.httpHost + ":" + n.httpPort) + ' • DOs: ' + (n.activeObjects || 0) + ' • Reqs: ' + (n.totalRequests || 0) + ' • Hops: ' + (n.remoteHops || 0) + '</div>' +
          '<div class="bar-track"><div class="bar-p0" style="width:' + p0Pct + '%"></div><div class="bar-p2" style="width:' + p2Pct + '%"></div></div>' +
          '<div class="bar-legend">' +
            '<span>Slot #' + (n.quepaxa?.lastSlot ?? 0) + '</span>' +
            '<span>P0: ' + p0 + ' (' + p0Pct + '%) • P2: ' + p2 + '</span>' +
          '</div>' +
        '</div>';
      }).join("");

      const doTbody = $("do-table");
      if (allObjects.length === 0) {
        doTbody.innerHTML = '<tr><td colspan="5" class="empty">No active Durable Objects yet.</td></tr>';
      } else {
        doTbody.innerHTML = allObjects.map(o =>
          '<tr>' +
            '<td>' + escapeHtml(o.bindingName) + '</td>' +
            '<td title="' + escapeHtml(o.id) + '">' + escapeHtml(o.name || (o.id.slice(0, 12) + "…")) + '</td>' +
            '<td>' + escapeHtml(String(o.ownerNode).split("@")[0]) + '</td>' +
            '<td>' + (o.webSockets ?? 0) + '</td>' +
            '<td>' + (o.databaseSize ? (o.databaseSize + " B") : "ETS") + '</td>' +
          '</tr>'
        ).join("");
      }

      const scTbody = $("scripts-table");
      const scripts = [...scriptMap.values()];
      if (scripts.length === 0) {
        scTbody.innerHTML = '<tr><td colspan="4" class="empty">None deployed via wrangler yet.</td></tr>';
      } else {
        scTbody.innerHTML = scripts.map(s =>
          '<tr>' +
            '<td>' + escapeHtml(s.name) + '</td>' +
            '<td>v' + s.version + '</td>' +
            '<td>' + escapeHtml((s.durableObjects || []).join(", ") || "—") + '</td>' +
            '<td>' + escapeHtml(String(s.etag || "").slice(0, 10)) + '</td>' +
          '</tr>'
        ).join("");
      }
    } catch {}
  }

  function connectEventsWs() {
    const proto = location.protocol === "https:" ? "wss://" : "ws://";
    const ws = new WebSocket(proto + location.host + "/__beamflare/events");
    ws.onopen = () => {
      $("ws-dot").className = "dot";
      $("ws-label").textContent = "live tail connected";
    };
    ws.onmessage = (e) => {
      try {
        allEvents.push(JSON.parse(e.data));
        if (allEvents.length > 300) allEvents.shift();
        renderEvents();
      } catch {}
    };
    ws.onclose = () => {
      $("ws-dot").className = "dot offline";
      $("ws-label").textContent = "reconnecting…";
      setTimeout(connectEventsWs, 1500);
    };
  }

  $("filters").addEventListener("click", (e) => {
    const btn = e.target.closest("button");
    if (!btn) return;
    if (btn.id === "clear-btn") {
      allEvents.length = 0;
      renderEvents();
      return;
    }
    const kind = btn.getAttribute("data-kind");
    if (!kind) return;
    activeFilter = kind;
    document.querySelectorAll("#filters button[data-kind]").forEach(b => b.classList.toggle("active", b === btn));
    renderEvents();
  });

  $("send-btn").addEventListener("click", async () => {
    const method = $("req-method").value;
    const p = $("req-path").value || "/";
    const out = $("tester-out");
    out.style.display = "block";
    out.textContent = "Sending " + method + " " + p + " …";
    try {
      const t0 = performance.now();
      const res = await fetch(p, { method });
      const text = await res.text();
      out.textContent = "HTTP " + res.status + " (" + Math.round(performance.now() - t0) + "ms): " + text.slice(0, 400);
      refreshCluster();
    } catch (err) {
      out.textContent = "Error: " + err;
    }
  });

  refreshCluster();
  setInterval(refreshCluster, 1500);
  connectEventsWs();
})();
</script>
</body>
</html>
`
