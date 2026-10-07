// Research Spider monitor. Polls the JSON API every second; everything from crawled pages is inserted as
// text (textContent), never as HTML, because titles and URLs are attacker-controlled.
"use strict";
const $ = (id) => document.getElementById(id);
let selected = decodeURIComponent(location.hash.slice(1)) || null;
let pinned = !!selected;  // user picked a crawl; otherwise follow the newest running one
let last = null;

function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text != null) e.textContent = String(text);
  if (cls) e.className = cls;
  return e;
}
function line(parts) {  // [[text, cls], ...] -> <li>
  const li = el("li");
  for (const [t, c] of parts) { li.append(el("span", t, c)); li.append(" "); }
  li.title = li.textContent;
  return li;
}
function ul(...items) { const u = el("ul"); u.append(...items); return u; }
const fmtB = (n) => n < 1024 ? n + " B" : n < 1048576 ? (n / 1024).toFixed(1) + " KB" :
  n < 1073741824 ? (n / 1048576).toFixed(1) + " MB" : (n / 1073741824).toFixed(1) + " GB";
const fmtT = (s) => { s = Math.round(s); return `${Math.floor(s / 3600)}h ${Math.floor(s / 60) % 60}m ${s % 60}s`; };
async function getJSON(u) {
  const r = await fetch(u, { cache: "no-store" });
  if (!r.ok) throw new Error("HTTP " + r.status);
  return r.json();
}

function render(s) {
  last = s;
  const st = s.stats;
  $("status").textContent = s.status.toUpperCase();
  $("status").className = "badge " + s.status;
  $("reason").textContent = s.stop_reason || "";
  const live = s.status === "running" || s.status === "paused";
  $("pause").disabled = !live || s.status === "paused";
  $("resume").disabled = s.status !== "paused";
  $("stop").disabled = !live;

  $("crawl").replaceChildren(ul(...[["id", s.crawl_id], ["target", s.target], ["max depth", s.config.depth],
    ["max pages", s.config.max_pages], ["started", s.started_at], ["updated", s.updated_at],
    ...(s.config.find ? [["find", `"${s.config.find}"`]] : [])].map(([k, v]) => line([[k, "dim"], [v]]))));

  const tiles = [["elapsed", fmtT(s.elapsed)], ["visited", st.visited], ["saved", st.saved], ["failed", st.failed],
    ["blocked", st.blocked], ["skipped", st.skipped], ["links found", st.links], ["queue", s.queue_size],
    ["depth reached", s.max_depth_seen], ["req / min", s.rate_per_min], ["last HTTP", s.last_http ?? "-"],
    ["downloaded", fmtB(st.bytes)], ["new", st.new], ["changed", st.changed], ["unchanged", st.unchanged],
    ["gone", st.gone], ["304 not modified", st.not_modified ?? 0], ["near-dup", st.near_duplicates ?? 0],
    ["traps cut", st.traps ?? 0], ["sitemap URLs", st.sitemap_urls ?? 0], ["records", st.records ?? 0],
    ["quarantined", st.quarantined ?? 0], ["in flight", (s.inflight || []).length], ["workers", s.config.workers ?? 1]];
  $("metrics").replaceChildren(...tiles.map(([k, v]) => { const d = el("div", null, "tile"); d.append(el("b", v), el("span", k)); return d; }));
  $("current").textContent = s.current || (s.inflight && s.inflight.length ? s.inflight.join("  ·  ") : live ? "(waiting)" : "-");
  $("hosts").replaceChildren(...Object.entries(s.hosts || {}).sort((a, b) => b[1].requests - a[1].requests).map(([h, d]) => {
    const tr = el("tr");
    for (const v of [h, d.requests, d.errors, d.latency == null ? "-" : d.latency.toFixed(2) + "s", (d.delay ?? 0).toFixed(1) + "s",
      d.active ?? 0, fmtB(d.bytes || 0)]) tr.append(el("td", v));
    return tr;
  }));

  const ev = (e) => line([[e.t.slice(11, 19), "dim"], [e.kind.padEnd(8), e.kind], [e.url, "url"], [e.detail, "dim"]]);
  $("activity").replaceChildren(...s.events.slice(-60).reverse().map(ev));
  $("errors").replaceChildren(...(s.errors.length ? s.errors.slice().reverse().map(ev) : [el("li", "none", "dim")]));

  const sec = s.security;
  const robotsOk = !/disallow all/.test(sec.robots);
  $("security").replaceChildren(...[["robots.txt", sec.robots, robotsOk], ["domain scope", sec.scope, true],
    ["SSRF protection", sec.ssrf, true], ["redirect validation", sec.redirects, true],
    ["response limit", sec.response_limit, true], ["rate limit", sec.rate_limit, true]]
    .map(([k, v, ok]) => line([[ok ? "✓" : "!", ok ? "ok" : "paused"], [k.padEnd(20)], [v, "dim"]])));
  $("blocked").replaceChildren(...s.blocked.slice().reverse().map((b) => {
    const li = el("li"); li.style.whiteSpace = "normal"; li.style.marginBottom = "6px";
    li.append(el("div", "✗ BLOCKED", "bad"), el("div", "Reason: " + b.detail), el("div", "URL: " + b.url, "url dim"));
    return li;
  }));

  $("qsize").textContent = `${s.queue_size} queued` + (s.queue_size > 50 ? " (showing next 50)" : "");
  $("queue").replaceChildren(...s.queue.slice(0, 50).map((u) => line([[s.pages[u]?.depth ?? "?", "dim"], [u]])));

  $("storage").replaceChildren(ul(...[["dir", s.storage.dir], ["written this crawl", fmtB(s.storage.written)],
    ["disk free", fmtB(s.storage.disk_free)]].map(([k, v]) => line([[k, "dim"], [v]]))));

  $("matchbox").hidden = !s.config.find;
  $("matches").replaceChildren(...(s.matches.length ? s.matches.map((m) =>
    line([["MATCH", "MATCH"], [String(m.count).padStart(4)], [m.url, "url"], [m.title, "dim"]])) : [el("li", "no matches yet", "dim")]));

  renderMap(s);
  renderJob(s.research);
}

function tiles(pairs) {
  return pairs.map(([k, v, cls]) => { const d = el("div", null, "tile"); d.append(el("b", v, cls), el("span", k)); return d; });
}

function renderJob(r) {
  for (const id of ["jobbox", "eventbox", "provbox"]) $(id).hidden = !r;
  if (!r) return;
  const j = r.job, st = r.stats, ds = r.dataset;
  $("job").replaceChildren(ul(...[["source", j.source], ["family", j.family], ["environment", j.environment],
    ["window", `${j.start} .. ${j.end}`], ["dataset", ds ? `${ds.dataset_id} (${ds.status})` : "built when the job completes"]]
    .map(([k, v]) => line([[k, "dim"], [v, k === "dataset" && ds ? ds.status : ""]]))));
  $("jobtiles").replaceChildren(...tiles([["documents fetched", st.documents], ["raw bytes", fmtB(st.raw_bytes)],
    ["new events", st.parsed], ["validated", st.validated, "ok"], ["quarantined", st.quarantined, st.quarantined ? "paused" : ""],
    ["parse errors", st.parse_errors, st.parse_errors ? "bad" : ""]]));
  const rec = r.recent.slice().reverse();
  $("events").replaceChildren(...(rec.length ? rec.map((e) => line([[e.ok ? "✓" : "✗", e.ok ? "ok" : "bad"],
    [e.event_id || "-"], [e.form || "", "dim"], [e.company || ""], [e.accepted_at || "", "dim"], [e.reason || "", "paused"]]))
    : [el("li", "no events yet", "dim")]));
  $("prov").replaceChildren(...(rec.length ? rec.map((e) => line([[e.event_id || "(parse error)"], ["→ sha256:" + e.sha256.slice(0, 16), "dim"],
    ["→", "dim"], [e.url, "url"]])) : [el("li", "no documents yet", "dim")]));
}

function renderResearch(r) {
  $("envs").replaceChildren(...["DISCOVERY", "VALIDATION", "HOLDOUT", "FORWARD"].map((name) => {
    const e = r.environments[name], d = el("div", null, "tile");
    const win = Object.values(e.windows).filter(Boolean).map((w) => `${w[0]} .. ${w[1] || "open"}`).join(", ");
    d.append(el("b", name + (e.sealed ? " 🔒" : ""), e.sealed ? "bad" : ""), el("span", win),
      el("div", e.sealed ? "SEALED: the spider refuses it" : `${e.datasets} datasets · ${e.events} events · ${e.quarantined} quarantined`, "dim"));
    return d;
  }));
  $("sources").replaceChildren(...Object.entries(r.sources).map(([n, s]) => line([[s.status === "ready" ? "✓" : "–", s.status === "ready" ? "ok" : "dim"],
    [n.padEnd(6)], [s.status === "ready" ? `${s.host}  ${Object.keys(s.families).join(" ")}  ${s.parser}` : s.status, "dim"]])));
  $("datasets").replaceChildren(...(r.datasets.length ? r.datasets.map((d) => {
    const tr = el("tr"), bad = d.health !== "ok";
    tr.append(el("td", d.dataset_id), el("td", d.environment), el("td", d.status, d.status), el("td", d.record_count),
      el("td", d.quarantine_count + (d.quarantine_count ? " " + JSON.stringify(d.quarantine_reasons) : "")), el("td", d.documents),
      el("td", bad ? "✗ " + d.health.join("; ") : "✓ hashes ok", bad ? "bad" : "ok"));
    return tr;
  }) : [(() => { const tr = el("tr"); tr.append(el("td", "no datasets yet", "dim")); return tr; })()]));
}

function renderMap(s) {
  const kids = {};
  for (const [u, p] of Object.entries(s.pages)) if (p.source) (kids[p.source] ||= []).push(u);
  let budget = 500;
  const node = (u, seen) => {
    const p = s.pages[u] || {};
    const li = el("li");
    li.append(el("span", "● ", p.state || "dim"), el("span", u, "url"));
    if (p.title) li.append(el("span", "  " + p.title, "dim"));
    if (p.reason) li.append(el("span", "  (" + p.reason + ")", "dim"));
    li.title = `${p.state || ""} depth ${p.depth ?? "?"} ${u}`;
    const c = (kids[u] || []).filter((k) => !seen.has(k));
    if (c.length && budget > 0) {
      const ul = el("ul");
      for (const k of c) { if (budget-- <= 0) break; seen.add(k); ul.append(node(k, seen)); }
      li.append(ul);
    }
    return li;
  };
  const root = el("ul");
  const roots = s.pages[s.target] ? [s.target] : Object.keys(s.pages).filter((u) => !s.pages[u].source);  // acquisitions start from seeds
  const seen = new Set(roots);
  for (const r of roots) root.append(node(r, seen));
  $("map").replaceChildren(root);
  $("mapinfo").textContent = `${Object.keys(s.pages).length} pages, ${s.edges.length} page→page links` +
    (budget <= 0 ? " (tree truncated at 500 nodes; full graph: spider.py --export ID --format graph)" : "");
}

function renderHistory(crawls) {
  $("history").replaceChildren(...crawls.map((c) => {
    const tr = el("tr"); tr.dataset.id = c.crawl_id;
    if (c.crawl_id === selected) tr.className = "sel";
    tr.append(el("td", c.crawl_id), el("td", c.status, c.status), el("td", c.saved), el("td", c.visited), el("td", c.started_at));
    tr.onclick = () => { selected = c.crawl_id; pinned = true; location.hash = encodeURIComponent(selected); tick(); };
    return tr;
  }));
}

async function control(action) {
  if (!last) return;
  if (action === "stop" && !confirmStop()) return;
  try {
    const r = await fetch(`/api/crawl/${encodeURIComponent(last.crawl_id)}/control`, {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ action, token: $("token").value.trim() }) });
    $("ctlmsg").textContent = r.ok ? "" : (await r.json()).error || "refused";
    if (r.ok) try { sessionStorage.setItem("spiderToken", $("token").value.trim()); } catch (_) {}
  } catch (_) { /* the next poll shows the real state */ }
}
try { $("token").value = sessionStorage.getItem("spiderToken") || ""; } catch (_) {}
// No native confirm() dialog: a second click within 3s confirms.
let stopArmed = 0;
function confirmStop() {
  if (Date.now() - stopArmed < 3000) return true;
  stopArmed = Date.now(); $("stop").textContent = "click again to stop";
  setTimeout(() => { $("stop").textContent = "stop"; }, 3000);
  return false;
}
for (const a of ["pause", "resume", "stop"]) $(a).onclick = () => control(a);

let timer = null;
async function tick() {
  clearTimeout(timer);
  try {
    const crawls = await getJSON("/api/crawls");
    const active = crawls.find((c) => c.status === "running" || c.status === "paused");
    if (!pinned || !crawls.some((c) => c.crawl_id === selected)) selected = (active || crawls[0] || {}).crawl_id || null;
    renderHistory(crawls);
    renderResearch(await getJSON("/api/research"));
    if (selected) render(await getJSON("/api/crawl/" + encodeURIComponent(selected)));
    if (selected && $("logbox").open) {
      const log = await getJSON(`/api/crawl/${encodeURIComponent(selected)}/log?n=200`);
      $("log").textContent = log.map((e) => `${e.t} ${e.kind.padEnd(9)} ${e.url} ${e.detail}`).join("\n");
    }
    $("conn").textContent = "● live " + new Date().toLocaleTimeString(); $("conn").className = "";
  } catch (e) {
    $("conn").textContent = "● connection lost, retrying…"; $("conn").className = "off";
  }
  timer = setTimeout(tick, 1000);
}
tick();
