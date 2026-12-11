/**
 * Zero-dependency, real-time Cluster Control Plane & Observability Dashboard
 * served at `GET /__beamflare/dashboard`.
 */
export const DASHBOARD_HTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>beamflare — Cluster Control Plane</title>
  <style>
    :root {
      --bg: #0b0d12;
      --panel: #131722;
      --panel-2: #181d2b;
      --border: #252c3f;
      --text: #e6ebf5;
      --muted: #8b95ad;
      --orange: #f38020;
      --orange-dim: rgba(243, 128, 32, 0.14);
      --green: #2dd4bf;
      --green-dim: rgba(45, 212, 191, 0.14);
      --blue: #60a5fa;
      --blue-dim: rgba(96, 165, 250, 0.14);
      --purple: #c084fc;
      --purple-dim: rgba(192, 132, 252, 0.14);
      --amber: #fbbf24;
      --amber-dim: rgba(251, 191, 36, 0.14);
      --red: #f87171;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      --sans: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", Roboto, sans-serif;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font-family: var(--sans);
      font-size: 13px;
      line-height: 1.45;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 14px 24px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      position: sticky;
      top: 0;
      z-index: 20;
    }
    .brand {
      display: flex;
      align-items: center;
      gap: 10px;
      font-weight: 700;
      font-size: 16px;
      letter-spacing: -0.02em;
    }
    .logo-dot {
      width: 10px;
      height: 10px;
      border-radius: 50%;
      background: var(--orange);
      box-shadow: 0 0 12px var(--orange);
    }
    .pill {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 3px 9px;
      border-radius: 999px;
      font-size: 11px;
      font-weight: 600;
      font-family: var(--mono);
      border: 1px solid var(--border);
      background: var(--panel-2);
      color: var(--muted);
    }
    .pill.live { color: var(--green); border-color: rgba(45, 212, 191, 0.35); background: var(--green-dim); }
    .pill.engine { color: var(--orange); border-color: rgba(243, 128, 32, 0.35); background: var(--orange-dim); }
    .pill.offline { color: var(--red); border-color: rgba(248, 113, 113, 0.35); }
    .header-right { display: flex; align-items: center; gap: 10px; }

    main {
      max-width: 1440px;
      margin: 0 auto;
      padding: 20px 24px 40px;
      display: flex;
      flex-direction: column;
      gap: 18px;
    }

    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: 12px;
    }
    @media (max-width: 1000px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 14px 16px;
    }
    .kpi-label { font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); }
    .kpi-value { font-size: 26px; font-weight: 700; font-family: var(--mono); margin-top: 4px; }
    .kpi-sub { font-size: 11px; color: var(--muted); margin-top: 4px; font-family: var(--mono); }

    .ratio-bar {
      height: 6px;
      border-radius: 99px;
      background: var(--panel-2);
      overflow: hidden;
      display: flex;
      margin-top: 8px;
    }
    .ratio-p0 { background: var(--green); height: 100%; transition: width 0.25s; }
    .ratio-p2 { background: var(--amber); height: 100%; transition: width 0.25s; }

    .section-title {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 12px;
      font-size: 12px;
      font-weight: 700;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--muted);
    }

    .nodes-grid {
      display: grid;
      grid-template-columns: repeat(auto-fill, minmax(300px, 1fr));
      gap: 12px;
    }
    .node-card {
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 12px 14px;
      transition: border-color 0.2s, box-shadow 0.2s;
    }
    .node-card.highlight {
      border-color: var(--orange);
      box-shadow: 0 0 0 1px var(--orange), 0 0 18px rgba(243, 128, 32, 0.2);
    }
    .node-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 8px;
    }
    .node-name { font-family: var(--mono); font-weight: 700; font-size: 13px; color: var(--text); }
    .node-meta {
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      gap: 8px;
      font-family: var(--mono);
      font-size: 11px;
    }
    .node-stat span { display: block; color: var(--muted); font-size: 10px; }
    .node-stat strong { color: var(--text); font-size: 13px; }

    .workspace {
      display: grid;
      grid-template-columns: 1.1fr 1fr;
      gap: 18px;
      align-items: start;
    }
    @media (max-width: 1050px) { .workspace { grid-template-columns: 1fr; } }

    .stack { display: flex; flex-direction: column; gap: 18px; }

    table {
      width: 100%;
      border-collapse: collapse;
      font-family: var(--mono);
      font-size: 11.5px;
    }
    th {
      text-align: left;
      color: var(--muted);
      font-weight: 600;
      padding: 6px 8px;
      border-bottom: 1px solid var(--border);
      font-size: 10px;
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }
    td {
      padding: 7px 8px;
      border-bottom: 1px solid rgba(37, 44, 63, 0.55);
      vertical-align: middle;
    }
    tr:last-child td { border-bottom: none; }
    .empty { color: var(--muted); padding: 14px 8px; font-style: italic; text-align: center; }

    .shard-bar {
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      align-items: center;
    }
    input, select, button {
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font-family: var(--mono);
      font-size: 12px;
      outline: none;
    }
    input:focus, select:focus { border-color: var(--orange); }
    button {
      cursor: pointer;
      font-weight: 600;
      transition: background 0.15s, border-color 0.15s;
    }
    button:hover { border-color: var(--orange); background: var(--orange-dim); }
    button.primary { background: var(--orange); color: #0b0d12; border-color: var(--orange); }
    button.primary:hover { filter: brightness(1.08); }
    button.active-filter { border-color: var(--orange); color: var(--orange); background: var(--orange-dim); }

    .tail-controls { display: flex; gap: 6px; flex-wrap: wrap; align-items: center; }
    .tail-stream {
      font-family: var(--mono);
      font-size: 11.5px;
      max-height: 460px;
      overflow-y: auto;
      background: #090b10;
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 6px;
    }
    .log-row {
      display: grid;
      grid-template-columns: 74px 96px 110px 1fr;
      gap: 8px;
      padding: 5px 6px;
      border-bottom: 1px solid rgba(37, 44, 63, 0.35);
      align-items: baseline;
    }
    .log-row:last-child { border-bottom: none; }
    .log-ts { color: var(--muted); font-size: 10.5px; }
    .log-node { color: var(--blue); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
    .log-msg { color: var(--text); word-break: break-word; }
    .badge {
      display: inline-block;
      padding: 1px 6px;
      border-radius: 4px;
      font-size: 10px;
      font-weight: 700;
      text-align: center;
      text-transform: uppercase;
    }
    .b-http { background: var(--blue-dim); color: var(--blue); }
    .b-quepaxa { background: var(--green-dim); color: var(--green); }
    .b-quepaxa-slow { background: var(--amber-dim); color: var(--amber); }
    .b-do { background: var(--purple-dim); color: var(--purple); }
    .b-deploy { background: var(--orange-dim); color: var(--orange); }
    .b-hop { background: rgba(248, 113, 113, 0.14); color: var(--red); }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <span class="logo-dot"></span>
      <span>beamflare</span>
      <span style="color:var(--muted);font-weight:400;font-size:13px;">Cluster Control Plane</span>
    </div>
    <div class="header-right">
      <span id="engine-pill" class="pill engine">engine: —</span>
      <span id="ws-pill" class="pill">WS: connecting...</span>
      <button id="refresh-btn">Refresh</button>
    </div>
  </header>

  <main>
    <section class="kpi-grid">
      <div class="card">
        <div class="kpi-label">Cluster Nodes</div>
        <div id="kpi-nodes" class="kpi-value">0</div>
        <div id="kpi-self" class="kpi-sub">—</div>
      </div>
      <div class="card">
        <div class="kpi-label">Active Durable Objects</div>
        <div id="kpi-dos" class="kpi-value">0</div>
        <div id="kpi-spawned" class="kpi-sub">0 total spawned</div>
      </div>
      <div class="card">
        <div class="kpi-label">Total Requests</div>
        <div id="kpi-reqs" class="kpi-value">0</div>
        <div id="kpi-hops" class="kpi-sub">0 remote disterl hops</div>
      </div>
      <div class="card">
        <div class="kpi-label">QuePaxa Log Slot</div>
        <div id="kpi-slot" class="kpi-value">0</div>
        <div id="kpi-rounds" class="kpi-sub">0 consensus rounds</div>
      </div>
      <div class="card">
        <div class="kpi-label">QuePaxa Phase 0 vs Phase 2</div>
        <div id="kpi-ratio" class="kpi-value">—</div>
        <div class="ratio-bar">
          <div id="bar-p0" class="ratio-p0" style="width:100%"></div>
          <div id="bar-p2" class="ratio-p2" style="width:0%"></div>
        </div>
        <div id="kpi-phases" class="kpi-sub">P0 (1-RTT): 0 · P2 (3-RTT): 0</div>
      </div>
    </section>

    <section class="card" id="lb-card" style="display:none">
      <div class="section-title">
        <span>Edge Load Balancer Pool (<code>beamflare lb</code>)</span>
        <span id="lb-health-pill" class="pill">—</span>
      </div>
      <table>
        <thead>
          <tr>
            <th>Backend</th>
            <th>BEAM Node</th>
            <th>Status</th>
            <th>Health Latency</th>
            <th>Requests Served</th>
            <th>Failures</th>
          </tr>
        </thead>
        <tbody id="lb-tbody"></tbody>
      </table>
    </section>

    <section class="card">
      <div class="section-title">
        <span>Distributed Erlang BEAM Nodes</span>
        <div class="shard-bar">
          <select id="shard-binding"><option value="">Binding...</option></select>
          <input id="shard-key" placeholder="Object name (e.g. global-ledger)" size="26" />
          <button id="shard-btn" class="primary">Locate Shard</button>
          <span id="shard-result" class="pill" style="display:none"></span>
        </div>
      </div>
      <div id="nodes-grid" class="nodes-grid"></div>
    </section>

    <section class="workspace">
      <div class="stack">
        <div class="card">
          <div class="section-title">
            <span>Active Durable Objects</span>
            <span id="do-count-pill" class="pill">0 actors</span>
          </div>
          <table>
            <thead>
              <tr>
                <th>Binding</th>
                <th>Object ID / Name</th>
                <th>Owner Node</th>
                <th>WS</th>
                <th>DB Size</th>
              </tr>
            </thead>
            <tbody id="do-tbody">
              <tr><td colspan="5" class="empty">No active Durable Objects yet</td></tr>
            </tbody>
          </table>
        </div>

        <div class="card">
          <div class="section-title">
            <span>Deployed Workers (wrangler deploy)</span>
            <div style="display:flex;gap:8px;align-items:center">
              <a href="/metrics" target="_blank" style="color:var(--blue);font-size:12px;text-decoration:none">/metrics</a>
              <span id="script-count-pill" class="pill">0 scripts</span>
            </div>
          </div>
          <table>
            <thead>
              <tr>
                <th>Script</th>
                <th>Version</th>
                <th>Bindings</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody id="scripts-tbody">
              <tr><td colspan="4" class="empty">Deploy via: CLOUDFLARE_API_BASE_URL=http://host:port/client/v4 npx wrangler deploy</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="two-col" style="margin-top:16px">
        <div class="card">
          <div class="section-title">
            <span>Durable Object State Inspector (KV + SQLite + Alarm)</span>
            <span id="inspect-owner-pill" class="pill">idle</span>
          </div>
          <div style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:10px">
            <input id="inspect-binding" placeholder="Binding (e.g. FLAG_OVERRIDES)" style="flex:1;min-width:140px;padding:6px 8px;background:#0f172a;border:1px solid #334155;color:#e2e8f0;border-radius:6px;font-size:12px" />
            <input id="inspect-name" placeholder="Name or 64-hex ID" style="flex:1;min-width:140px;padding:6px 8px;background:#0f172a;border:1px solid #334155;color:#e2e8f0;border-radius:6px;font-size:12px" />
            <input id="inspect-token" type="password" placeholder="API Token (optional)" style="width:140px;padding:6px 8px;background:#0f172a;border:1px solid #334155;color:#e2e8f0;border-radius:6px;font-size:12px" />
            <button id="inspect-btn">Inspect</button>
            <button id="trigger-alarm-btn">Fire Alarm</button>
          </div>
          <pre id="inspect-output" style="margin:0;max-height:220px;overflow:auto;background:#0b1220;padding:10px;border-radius:8px;font-size:11px;color:#cbd5e1">Click any DO row above or enter binding + name to inspect live KV, SQLite tables, and alarms.</pre>
        </div>

        <div class="card">
          <div class="section-title">
            <span>Routes &amp; Cron Schedules</span>
            <span id="routes-count-pill" class="pill">0 routes</span>
          </div>
          <table>
            <thead>
              <tr>
                <th>Kind</th>
                <th>Pattern / Cron</th>
                <th>Script</th>
              </tr>
            </thead>
            <tbody id="routes-tbody">
              <tr><td colspan="3" class="empty">No Host routes or cron triggers registered yet</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <div class="section-title">
          <span>Live Cluster Tail Stream (pgBroadcast)</span>
          <div class="tail-controls">
            <button class="filter-btn active-filter" data-kind="all">All</button>
            <button class="filter-btn" data-kind="http_request">HTTP</button>
            <button class="filter-btn" data-kind="quepaxa_decision">QuePaxa</button>
            <button class="filter-btn" data-kind="do_spawn">DO</button>
            <button class="filter-btn" data-kind="remote_hop">Hops</button>
            <button class="filter-btn" data-kind="wrangler_deploy">Deploy</button>
            <button id="clear-logs-btn">Clear</button>
          </div>
        </div>
        <div id="tail-stream" class="tail-stream">
          <div class="empty">Waiting for live cluster events...</div>
        </div>
      </div>
    </section>
  </main>

  <script>
    let allEvents = [];
    let activeFilter = "all";
    let highlightedNode = null;
    let lastSnapshot = null;

    const shortNode = (n) => (n || "").split("@")[0] || n;
    const fmtBytes = (b) => {
      if (!b) return "0 B";
      if (b < 1024) return b + " B";
      return (b / 1024).toFixed(1) + " KiB";
    };
    const fmtTime = (ts) => {
      const d = new Date(ts);
      return d.toTimeString().slice(0, 8);
    };

    function renderSnapshot(snap) {
      lastSnapshot = snap;
      const nodes = snap.nodes || [];
      const selfNode = snap.selfNode || "—";

      document.getElementById("engine-pill").textContent = "engine: " + (snap.storageEngine || "sqlite");
      document.getElementById("kpi-nodes").textContent = String(nodes.length);
      document.getElementById("kpi-self").textContent = "gateway: " + shortNode(selfNode);

      let totalActive = 0, totalSpawned = 0, totalReqs = 0, totalHops = 0;
      let maxSlot = 0, totalP0 = 0, totalP2 = 0, totalRounds = 0;
      const allObjects = [];
      const allBindings = new Set();
      const scriptsMap = new Map();

      for (const n of nodes) {
        totalActive += n.activeObjects || 0;
        totalSpawned += n.objectsSpawned || 0;
        totalReqs += n.totalRequests || 0;
        totalHops += n.remoteHops || 0;
        if (n.quepaxa) {
          maxSlot = Math.max(maxSlot, n.quepaxa.lastSlot || 0);
          totalP0 += n.quepaxa.phase0FastDecisions || 0;
          totalP2 += n.quepaxa.phase2SlowDecisions || 0;
          totalRounds += n.quepaxa.roundsExecuted || 0;
        }
        for (const obj of n.objects || []) {
          allObjects.push({ ...obj, ownerNode: n.node });
        }
        for (const b of n.bindings || []) allBindings.add(b.name);
        for (const s of n.deployedScripts || []) {
          const prev = scriptsMap.get(s.name);
          if (!prev || s.version > prev.version) scriptsMap.set(s.name, s);
        }
      }

      document.getElementById("kpi-dos").textContent = String(totalActive);
      document.getElementById("kpi-spawned").textContent = totalSpawned + " total spawned";
      document.getElementById("kpi-reqs").textContent = String(totalReqs);
      document.getElementById("kpi-hops").textContent = totalHops + " remote disterl hops";
      document.getElementById("kpi-slot").textContent = String(maxSlot);
      document.getElementById("kpi-rounds").textContent = totalRounds + " consensus rounds";

      const totalDecisions = totalP0 + totalP2;
      if (totalDecisions > 0) {
        const p0Pct = Math.round((totalP0 / totalDecisions) * 100);
        document.getElementById("kpi-ratio").textContent = p0Pct + "% P0";
        document.getElementById("bar-p0").style.width = p0Pct + "%";
        document.getElementById("bar-p2").style.width = (100 - p0Pct) + "%";
      } else {
        document.getElementById("kpi-ratio").textContent = "—";
        document.getElementById("bar-p0").style.width = "0%";
        document.getElementById("bar-p2").style.width = "0%";
      }
      document.getElementById("kpi-phases").textContent = "P0 (1-RTT): " + totalP0 + " · P2 (3-RTT): " + totalP2;

      // Update binding dropdown
      const sel = document.getElementById("shard-binding");
      const curVal = sel.value;
      const bindingList = [...allBindings].sort();
      if (bindingList.length > 0 && sel.options.length - 1 !== bindingList.length) {
        sel.innerHTML = bindingList.map((b) => '<option value="' + b + '">' + b + "</option>").join("");
        if (curVal && bindingList.includes(curVal)) sel.value = curVal;
      }

      // Render Node Cards
      const grid = document.getElementById("nodes-grid");
      const sortedNames = nodes.map((n) => n.node).sort();
      const optLeader = sortedNames[0];
      grid.innerHTML = nodes.map((n) => {
        const isHl = highlightedNode === n.node ? " highlight" : "";
        const isLeader = n.node === optLeader && n.storageEngine === "quepaxa";
        const qp = n.quepaxa;
        return '<div class="node-card' + isHl + '">' +
          '<div class="node-head">' +
            '<span class="node-name">' + shortNode(n.node) + (isLeader ? ' <span class="badge b-deploy">opt-leader</span>' : "") + '</span>' +
            '<span class="pill live">:' + n.httpPort + '</span>' +
          '</div>' +
          '<div class="node-meta">' +
            '<div class="node-stat"><span>Actors</span><strong>' + (n.activeObjects || 0) + '</strong></div>' +
            '<div class="node-stat"><span>Reqs / Hops</span><strong>' + (n.totalRequests || 0) + ' / ' + (n.remoteHops || 0) + '</strong></div>' +
            '<div class="node-stat"><span>QP Slot</span><strong>' + (qp ? qp.lastSlot : "—") + '</strong></div>' +
            '<div class="node-stat"><span>P0 Fast</span><strong>' + (qp ? qp.phase0FastDecisions : "—") + '</strong></div>' +
            '<div class="node-stat"><span>P2 Slow</span><strong>' + (qp ? qp.phase2SlowDecisions : "—") + '</strong></div>' +
            '<div class="node-stat"><span>Storage</span><strong>' + (n.storageEngine || "sqlite") + '</strong></div>' +
          '</div>' +
        '</div>';
      }).join("");

      // Render DO table (clickable to inspect!)
      document.getElementById("do-count-pill").textContent = allObjects.length + " actors";
      const doTbody = document.getElementById("do-tbody");
      if (allObjects.length === 0) {
        doTbody.innerHTML = '<tr><td colspan="5" class="empty">No active Durable Objects yet</td></tr>';
      } else {
        doTbody.innerHTML = allObjects.map((o) =>
          '<tr style="cursor:pointer" onclick="inspectFromRow(\\'' + o.bindingName + '\\', \\'' + (o.name || o.id) + '\\')">' +
            '<td><span class="badge b-do">' + o.bindingName + '</span></td>' +
            '<td>' + (o.name ? o.name + ' <span style="color:var(--muted)">(' + o.id.slice(0, 8) + ')</span>' : o.id.slice(0, 14) + "…") + '</td>' +
            '<td style="color:var(--blue)">' + shortNode(o.ownerNode) + '</td>' +
            '<td>' + (o.activeWebSockets || 0) + '</td>' +
            '<td>' + fmtBytes(o.databaseSize || 0) + '</td>' +
          '</tr>'
        ).join("");
      }

      // Render Deployed Scripts table with instant Rollback button
      const scripts = [...scriptsMap.values()];
      document.getElementById("script-count-pill").textContent = scripts.length + " scripts";
      const sTbody = document.getElementById("scripts-tbody");
      if (scripts.length === 0) {
        sTbody.innerHTML = '<tr><td colspan="4" class="empty">Deploy via: CLOUDFLARE_API_BASE_URL=http://' + location.host + '/client/v4 npx wrangler deploy</td></tr>';
      } else {
        sTbody.innerHTML = scripts.map((s) =>
          '<tr>' +
            '<td><strong>' + s.name + '</strong></td>' +
            '<td><span class="badge b-deploy">v' + s.version + '</span></td>' +
            '<td>' + (s.durableObjects || []).join(", ") + '</td>' +
            '<td><button onclick="rollbackWorker(\\'' + s.name + '\\')" style="font-size:11px;padding:3px 8px">Rollback</button></td>' +
          '</tr>'
        ).join("");
      }

      // Render Routes & Schedules table
      const allRoutes = (nodes[0] && nodes[0].routes) || [];
      const allSchedules = (nodes[0] && nodes[0].schedules) || [];
      const routeRows = [
        ...allRoutes.map((r) => ({ kind: r.kind || "route", pat: r.pattern, script: r.scriptName })),
        ...allSchedules.flatMap((sc) => (sc.crons || []).map((c) => ({ kind: "cron", pat: c, script: sc.scriptName })))
      ];
      document.getElementById("routes-count-pill").textContent = allRoutes.length + " routes / " + allSchedules.length + " crons";
      const rTbody = document.getElementById("routes-tbody");
      if (routeRows.length === 0) {
        rTbody.innerHTML = '<tr><td colspan="3" class="empty">No Host routes or cron triggers registered yet</td></tr>';
      } else {
        rTbody.innerHTML = routeRows.map((row) =>
          '<tr>' +
            '<td><span class="badge ' + (row.kind === "cron" ? "b-quepaxa" : "b-http") + '">' + row.kind + '</span></td>' +
            '<td>' + row.pat + '</td>' +
            '<td><strong>' + row.script + '</strong></td>' +
          '</tr>'
        ).join("");
      }
    }

    function authHeaders() {
      const tok = (document.getElementById("inspect-token").value || "").trim();
      return tok ? { Authorization: "Bearer " + tok, "Content-Type": "application/json" } : { "Content-Type": "application/json" };
    }

    window.inspectFromRow = function(binding, name) {
      document.getElementById("inspect-binding").value = binding;
      document.getElementById("inspect-name").value = name;
      void runInspect();
    };

    async function runInspect() {
      const b = document.getElementById("inspect-binding").value.trim();
      const n = document.getElementById("inspect-name").value.trim();
      if (!b || !n) return;
      const out = document.getElementById("inspect-output");
      out.textContent = "Inspecting " + b + "/" + n + "...";
      try {
        const res = await fetch("/__beamflare/inspect/" + encodeURIComponent(b) + "/" + encodeURIComponent(n), {
          headers: authHeaders()
        });
        const data = await res.json();
        document.getElementById("inspect-owner-pill").textContent = data.ownerNode ? "owner: " + shortNode(data.ownerNode) : "status " + res.status;
        out.textContent = JSON.stringify(data, null, 2);
      } catch (e) {
        out.textContent = "Inspect error: " + e;
      }
    }

    async function runTriggerAlarm() {
      const b = document.getElementById("inspect-binding").value.trim();
      const n = document.getElementById("inspect-name").value.trim();
      if (!b || !n) return;
      const out = document.getElementById("inspect-output");
      try {
        const res = await fetch("/__beamflare/inspect/" + encodeURIComponent(b) + "/" + encodeURIComponent(n) + "/trigger-alarm", {
          method: "POST",
          headers: authHeaders()
        });
        const data = await res.json();
        out.textContent = "Trigger alarm result:\\n" + JSON.stringify(data, null, 2);
        setTimeout(() => void runInspect(), 150);
      } catch (e) {
        out.textContent = "Trigger alarm error: " + e;
      }
    }

    window.rollbackWorker = async function(scriptName) {
      try {
        const res = await fetch("/__beamflare/rollback/" + encodeURIComponent(scriptName), {
          method: "POST",
          headers: authHeaders(),
          body: JSON.stringify({})
        });
        const data = await res.json();
        document.getElementById("inspect-output").textContent = "Rollback result:\\n" + JSON.stringify(data, null, 2);
        void fetchSnapshot();
      } catch (e) {
        document.getElementById("inspect-output").textContent = "Rollback error: " + e;
      }
    };

    document.getElementById("inspect-btn").addEventListener("click", () => void runInspect());
    document.getElementById("trigger-alarm-btn").addEventListener("click", () => void runTriggerAlarm());

    function badgeFor(ev) {
      if (ev.kind === "http_request") return '<span class="badge b-http">HTTP ' + (ev.data.status || 200) + '</span>';
      if (ev.kind === "quepaxa_decision") {
        const p = ev.data.phase;
        return p === 0
          ? '<span class="badge b-quepaxa">QP P0 1-RTT</span>'
          : '<span class="badge b-quepaxa-slow">QP P2 3-RTT</span>';
      }
      if (ev.kind === "do_spawn") return '<span class="badge b-do">DO SPAWN</span>';
      if (ev.kind === "wrangler_deploy") return '<span class="badge b-deploy">DEPLOY</span>';
      if (ev.kind === "remote_hop") return '<span class="badge b-hop">DISTERL HOP</span>';
      return '<span class="badge b-do">' + ev.kind + '</span>';
    }

    function renderEvents() {
      const box = document.getElementById("tail-stream");
      const filtered = activeFilter === "all" ? allEvents : allEvents.filter((e) => e.kind === activeFilter);
      if (filtered.length === 0) {
        box.innerHTML = '<div class="empty">No matching events yet...</div>';
        return;
      }
      box.innerHTML = filtered.slice(-120).reverse().map((ev) =>
        '<div class="log-row">' +
          '<span class="log-ts">' + fmtTime(ev.timestamp) + '</span>' +
          '<span>' + badgeFor(ev) + '</span>' +
          '<span class="log-node">' + shortNode(ev.node) + '</span>' +
          '<span class="log-msg">' + ev.summary + '</span>' +
        '</div>'
      ).join("");
    }

    async function fetchLbPool() {
      try {
        const r = await fetch("/__beamflare/lb");
        if (!r.ok) return;
        const lb = await r.json();
        if (!lb || !Array.isArray(lb.backends)) return;
        const card = document.getElementById("lb-card");
        card.style.display = "block";
        const pill = document.getElementById("lb-health-pill");
        pill.textContent = lb.healthyCount + "/" + lb.totalCount + " healthy";
        pill.style.color = lb.healthyCount === lb.totalCount ? "var(--green)" : "var(--amber)";
        document.getElementById("lb-tbody").innerHTML = lb.backends.map((b) =>
          "<tr>" +
            "<td class=\"mono\">" + esc(b.label) + "</td>" +
            "<td class=\"mono\">" + esc(b.node || b.url) + "</td>" +
            "<td><span class=\"badge " + (b.healthy ? "b-quepaxa" : "b-hop") + "\">" + (b.healthy ? "HEALTHY" : "DOWN") + "</span></td>" +
            "<td class=\"mono\">" + (b.lastLatencyMs != null ? b.lastLatencyMs + " ms" : "—") + "</td>" +
            "<td class=\"mono\">" + (b.requestsServed || 0) + "</td>" +
            "<td class=\"mono\">" + (b.failures || 0) + "</td>" +
          "</tr>"
        ).join("");
      } catch {}
    }

    async function fetchSnapshot() {
      void fetchLbPool();
      try {
        const r = await fetch("/__beamflare/cluster");
        if (r.ok) {
          const snap = await r.json();
          renderSnapshot(snap);
          if (allEvents.length === 0 && Array.isArray(snap.recentEvents)) {
            allEvents = snap.recentEvents;
            renderEvents();
          }
        }
      } catch {}
    }

    let snapTimer = null;
    function scheduleSnapshot() {
      if (snapTimer) return;
      snapTimer = setTimeout(() => {
        snapTimer = null;
        fetchSnapshot();
      }, 150);
    }

    function connectWs() {
      const proto = location.protocol === "https:" ? "wss://" : "ws://";
      const ws = new WebSocket(proto + location.host + "/__beamflare/events");
      const pill = document.getElementById("ws-pill");
      ws.onopen = () => {
        pill.textContent = "WS: live";
        pill.className = "pill live";
      };
      ws.onmessage = (e) => {
        try {
          const msg = JSON.parse(e.data);
          if (msg.type === "snapshot") {
            renderSnapshot(msg.snapshot);
          } else if (msg.type === "event") {
            allEvents.push(msg.event);
            if (allEvents.length > 300) allEvents.shift();
            renderEvents();
            scheduleSnapshot();
          }
        } catch {}
      };
      ws.onclose = () => {
        pill.textContent = "WS: reconnecting...";
        pill.className = "pill offline";
        setTimeout(connectWs, 1500);
      };
    }

    document.getElementById("refresh-btn").addEventListener("click", fetchSnapshot);
    document.getElementById("clear-logs-btn").addEventListener("click", () => {
      allEvents = [];
      renderEvents();
    });
    document.querySelectorAll(".filter-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        document.querySelectorAll(".filter-btn").forEach((b) => b.classList.remove("active-filter"));
        btn.classList.add("active-filter");
        activeFilter = btn.dataset.kind;
        renderEvents();
      });
    });
    document.getElementById("shard-btn").addEventListener("click", async () => {
      const binding = document.getElementById("shard-binding").value;
      const name = document.getElementById("shard-key").value.trim();
      if (!binding || !name) return;
      const r = await fetch("/__beamflare/shard?binding=" + encodeURIComponent(binding) + "&name=" + encodeURIComponent(name));
      if (r.ok) {
        const d = await r.json();
        highlightedNode = d.ownerNode;
        const badge = document.getElementById("shard-result");
        badge.style.display = "inline-flex";
        badge.className = "pill engine";
        badge.textContent = "owner: " + shortNode(d.ownerNode) + " (" + d.objectId.slice(0, 8) + ")";
        if (lastSnapshot) renderSnapshot(lastSnapshot);
      }
    });

    fetchSnapshot();
    connectWs();
    setInterval(fetchSnapshot, 2000);
  </script>
</body>
</html>
`
