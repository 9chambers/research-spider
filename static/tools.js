// Tools page: search, lineage, recrawl plan. Crawled content is inserted as text, never HTML.
"use strict";
const $ = (id) => document.getElementById(id);
function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text != null) e.textContent = String(text);
  if (cls) e.className = cls;
  return e;
}
async function getJSON(u) {
  const r = await fetch(u, { cache: "no-store" });
  if (!r.ok) throw new Error((await r.json().catch(() => ({}))).error || "HTTP " + r.status);
  return r.json();
}

$("sform").onsubmit = async (ev) => {
  ev.preventDefault();
  const p = new URLSearchParams({ q: $("q").value, limit: "50" });
  if ($("ssite").value) p.set("site", $("ssite").value);
  if ($("skind").value) p.set("kind", $("skind").value);
  try {
    const rows = await getJSON("/api/search?" + p);
    $("sinfo").textContent = `${rows.length} result(s)`;
    $("results").replaceChildren(...rows.map((r) => {
      const tr = el("tr"), main = el("td");
      main.append(el("div", r.title || "(untitled)"), el("div", r.snippet, "dim"), el("div", r.url, "url dim"));
      tr.append(el("td", r.kind), main, el("td", r.site), el("td", (r.retrieved_at || "").slice(0, 19)));
      return tr;
    }));
  } catch (e) { $("sinfo").textContent = "search failed: " + e.message; }
};

async function loadLineage() {
  const id = $("ds").value;
  if (!id) return;
  const g = await getJSON("/api/lineage/" + encodeURIComponent(id));
  const order = ["code", "adapter", "job", "retrievals", "raw", "parsed", "dataset", "entities"];
  const nodes = g.nodes.slice().sort((a, b) => order.indexOf(a.id) - order.indexOf(b.id));
  $("chain").replaceChildren(...nodes.flatMap((n, i) => {
    const d = el("div", null, "node");
    d.append(el("b", n.type.toUpperCase() + " "), el("span", n.label));
    if (n.detail) d.append(el("pre", JSON.stringify(n.detail, null, 1)));
    return i ? [el("div", "↓", "arrow"), d] : [d];
  }));
}
$("ds").onchange = loadLineage;

async function loadPlan() {
  const site = $("site").value;
  if (!site) return;
  const rows = await getJSON("/api/recrawl/" + encodeURIComponent(site));
  const due = rows.filter((r) => r.overdue).length;
  $("rinfo").textContent = `${rows.length} page(s), ${due} due now — run: spider recrawl ${site}`;
  $("plan").replaceChildren(...rows.slice(0, 500).map((r) => {
    const tr = el("tr");
    tr.append(el("td", r.url, "url"), el("td", r.due.slice(0, 16).replace("T", " "), r.overdue ? "warn" : "ok"),
      el("td", r.interval_hours + " h"), el("td", r.checks), el("td", r.changes));
    return tr;
  }));
}
$("site").onchange = loadPlan;

(async () => {
  try {
    const r = await getJSON("/api/research");
    $("ds").replaceChildren(...r.datasets.map((d) => el("option", d.dataset_id)));
    if (!r.datasets.length) $("chain").textContent = "no datasets yet";
    else loadLineage();
  } catch (e) { $("chain").textContent = e.message; }
  try {
    const sites = await getJSON("/api/sites");
    $("site").replaceChildren(...sites.map((s) => el("option", s)));
    if (sites.length) loadPlan();
  } catch (e) { $("rinfo").textContent = e.message; }
})();
