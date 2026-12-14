"use strict";

// If the page is opened from another port (like 5500), talk to the backend on 8001.
const API = window.DATAIQ_API || (["8001", ""].includes(location.port) ? location.origin : "http://127.0.0.1:8001");

let datasetId = null;
let lastRows = [];
let lastColumns = [];
const history = [];

const $ = (id) => document.getElementById(id);

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (c) => (
    { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
  ));
}

function setStatus(el, text, kind = "error") {
  el.textContent = text;
  el.classList.toggle("info", kind === "info");
}

function detailOf(text, status) {
  try {
    const data = JSON.parse(text);
    if (typeof data.detail === "string") return data.detail;
  } catch { /* not JSON */ }
  return text && text.length < 300 ? text : `Request failed (status ${status}).`;
}

async function api(path, options = {}) {
  let res;
  try {
    res = await fetch(API + path, options);
  } catch {
    throw new Error("Cannot connect to the backend. Make sure it is running on port 8001.");
  }
  const text = await res.text();
  if (!res.ok) throw new Error(detailOf(text, res.status));
  return text ? JSON.parse(text) : {};
}

const postJson = (path, body) => api(path, {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body),
});

function busy(button, label, on) {
  if (on) { button.dataset.label = button.textContent; button.textContent = label; }
  else { button.textContent = button.dataset.label || button.textContent; }
  button.disabled = on;
}

/* ---------- health ---------- */
async function checkHealth() {
  const el = $("health");
  try {
    const h = await api("/api/health");
    if (h.ollama && h.model_installed) { el.textContent = `AI model ready: ${h.model}`; el.className = "health ok"; }
    else if (h.ollama) { el.textContent = `Model ${h.model} is not installed`; el.className = "health warn"; }
    else { el.textContent = "AI model is off. Start Ollama."; el.className = "health warn"; }
  } catch {
    el.textContent = "Backend is not running"; el.className = "health warn";
  }
}

/* ---------- tabs ---------- */
function activateTab(name) {
  document.querySelectorAll(".tab").forEach((b) => b.classList.toggle("active", b.dataset.tab === name));
  ["dashboard", "sql", "analyst"].forEach((id) => $(id).classList.toggle("hidden", id !== name));
}

/* ---------- upload ---------- */
async function uploadDataset() {
  const file = $("fileInput").files[0];
  const status = $("uploadStatus");
  if (!file) return setStatus(status, "Choose a CSV or Excel file first.");
  const ext = file.name.slice(file.name.lastIndexOf(".")).toLowerCase();
  if (![".csv", ".xlsx", ".xls"].includes(ext)) return setStatus(status, "Use a CSV, XLSX or XLS file.");
  if (file.size > 20 * 1024 * 1024) return setStatus(status, "The file is larger than 20 MB.");

  busy($("uploadButton"), "Uploading...", true);
  setStatus(status, "Reading your dataset...", "info");
  try {
    const form = new FormData();
    form.append("file", file);
    const r = await api("/api/upload", { method: "POST", body: form });
    datasetId = r.dataset_id;
    $("datasetTitle").textContent = r.filename;
    let meta = `${r.rows} rows, ${r.columns.length} columns`;
    if (r.repaired_lines) meta += `. ${r.repaired_lines} line(s) had extra commas and were repaired.`;
    $("datasetMeta").textContent = meta;
    $("uploadScreen").classList.add("hidden");
    $("workspace").classList.remove("hidden");
    activateTab("dashboard");
    setStatus(status, "");
  } catch (e) {
    setStatus(status, e.message);
  } finally {
    busy($("uploadButton"), "", false);
  }
}

function resetWorkspace() {
  datasetId = null;
  history.length = 0;
  $("fileInput").value = "";
  $("workspace").classList.add("hidden");
  $("uploadScreen").classList.remove("hidden");
  $("charts").replaceChildren();
  $("agentLog").replaceChildren();
  $("agentPanel").classList.add("hidden");
  $("dashTitle").classList.add("hidden");
  $("sqlResult").replaceChildren();
  $("sqlCode").classList.add("hidden");
  $("sqlNotes").replaceChildren();
  $("downloadCsv").classList.add("hidden");
  $("sqlMeta").textContent = "";
  $("chat").replaceChildren();
  setStatus($("uploadStatus"), "");
}

/* ---------- charts ---------- */
const COLORS = ["#4f8cff", "#5fd3a0", "#ffb454", "#ff7a90", "#b58cff", "#4fd1e8"];

function plotlyTraces(c) {
  const d = c.data || [];
  const x = d.map((p) => p.x);
  const y = d.map((p) => p.y);
  switch (c.type) {
    case "histogram": return [{ x, type: "histogram", marker: { color: COLORS[0] } }];
    case "scatter": return [{ x, y, mode: "markers", type: "scatter", marker: { color: COLORS[0], opacity: 0.7 } }];
    case "line": return [{ x, y, type: "scatter", mode: "lines+markers", line: { color: COLORS[0] } }];
    case "pie": return [{ labels: x, values: y, type: "pie", hole: 0.4, marker: { colors: COLORS } }];
    case "box":
    case "violin":
      return d.length && d[0].y !== undefined
        ? [{ x, y, type: c.type, marker: { color: COLORS[0] } }]
        : [{ y: x, type: c.type, marker: { color: COLORS[0] } }];
    default: return [{ x, y, type: "bar", marker: { color: COLORS[0] } }];
  }
}

function drawChart(c, index) {
  const card = document.createElement("div");
  card.className = "chart-card";
  const plot = document.createElement("div");
  plot.className = "chart-plot";
  const why = document.createElement("p");
  why.className = "chart-why";
  why.innerHTML = `<span class="badge">${esc(c.type)} chart</span>${esc(c.reason)}`;
  card.append(plot, why);
  $("charts").appendChild(card);

  if (typeof window.Plotly === "undefined") {
    plot.textContent = "The chart library could not load. Check your internet connection and refresh.";
    return;
  }
  const layout = {
    title: { text: c.title, font: { size: 15 } },
    paper_bgcolor: "#0c1426", plot_bgcolor: "#0c1426", font: { color: "#dce7fa" },
    margin: { t: 50, l: 55, r: 20, b: 70 }, autosize: true, showlegend: c.type === "pie",
    xaxis: { title: { text: c.type === "scatter" || c.type === "histogram" ? c.x : "" }, automargin: true },
    yaxis: { title: { text: c.type === "scatter" ? c.y : "" }, automargin: true },
  };
  window.Plotly.newPlot(plot, plotlyTraces(c), layout, { responsive: true, displayModeBar: false });
}

/* ---------- agent event stream (AG-UI style) ---------- */
let stepEls = {};
let messageEl = null;

function handleEvent(ev) {
  const log = $("agentLog");
  switch (ev.type) {
    case "RUN_STARTED":
      stepEls = {};
      log.replaceChildren();
      $("charts").replaceChildren();
      $("dashTitle").classList.add("hidden");
      $("agentPanel").classList.remove("hidden");
      break;
    case "STEP_STARTED": {
      const li = document.createElement("li");
      li.className = "step running";
      li.innerHTML = `<div class="step-name">${esc(ev.stepName)}</div>`;
      log.appendChild(li);
      stepEls[ev.stepName] = li;
      break;
    }
    case "STEP_FINISHED":
      if (stepEls[ev.stepName]) stepEls[ev.stepName].className = "step done";
      break;
    case "TEXT_MESSAGE_START": {
      messageEl = document.createElement("p");
      messageEl.className = "agent-msg";
      const last = log.lastElementChild;
      (last || log).appendChild(messageEl);
      break;
    }
    case "TEXT_MESSAGE_CONTENT":
      if (messageEl) messageEl.textContent += ev.delta;
      break;
    case "CUSTOM":
      if (ev.name === "dashboard_title") {
        $("dashTitle").textContent = ev.value;
        $("dashTitle").classList.remove("hidden");
      } else if (ev.name === "chart") {
        drawChart(ev.value, $("charts").children.length);
      }
      break;
    case "RUN_ERROR":
      setStatus($("dashStatus"), ev.message);
      break;
    case "RUN_FINISHED":
      document.querySelectorAll(".chart-plot").forEach((p) => window.Plotly && window.Plotly.Plots.resize(p));
      break;
    default: break;
  }
}

async function buildDashboard() {
  const prompt = $("chartPrompt").value.trim();
  const status = $("dashStatus");
  setStatus(status, "");
  if (!datasetId) return setStatus(status, "Upload a dataset first.");
  if (!prompt) return setStatus(status, "Describe the charts you want first.");

  busy($("dashboardButton"), "Working...", true);
  try {
    let res;
    try {
      res = await fetch(API + "/agui/dashboard", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ dataset_id: datasetId, prompt }),
      });
    } catch {
      throw new Error("Cannot connect to the backend. Make sure it is running on port 8001.");
    }
    if (!res.ok) throw new Error(detailOf(await res.text(), res.status));

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let cut;
      while ((cut = buffer.indexOf("\n\n")) >= 0) {
        const block = buffer.slice(0, cut);
        buffer = buffer.slice(cut + 2);
        const line = block.split("\n").find((l) => l.startsWith("data: "));
        if (!line) continue;
        try { handleEvent(JSON.parse(line.slice(6))); } catch (e) { console.error(e); }
      }
    }
  } catch (e) {
    setStatus(status, e.message);
  } finally {
    busy($("dashboardButton"), "", false);
  }
}

/* ---------- SQL assistant ---------- */
function renderTable(rows, columns) {
  if (!rows.length) return "<p class='muted'>No rows matched.</p>";
  const head = columns.map((c) => `<th>${esc(c)}</th>`).join("");
  const body = rows.map((r) => `<tr>${columns.map((c) => `<td>${esc(r[c])}</td>`).join("")}</tr>`).join("");
  return `<div class="table-wrap"><table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table></div>`;
}

async function runSql() {
  const prompt = $("sqlPrompt").value.trim();
  const result = $("sqlResult");
  if (!datasetId) return (result.innerHTML = "<p class='status'>Upload a dataset first.</p>");
  if (!prompt) return (result.innerHTML = "<p class='status'>Type a question first.</p>");

  busy($("sqlButton"), "Working...", true);
  result.innerHTML = "<p class='muted'>Writing and checking the query. The first answer can take a minute...</p>";
  $("sqlNotes").replaceChildren();
  $("downloadCsv").classList.add("hidden");
  try {
    const d = await postJson("/api/sql", { dataset_id: datasetId, prompt });
    $("sqlCode").textContent = d.sql;
    $("sqlCode").classList.remove("hidden");
    $("sqlNotes").innerHTML = (d.notes || []).map((n) => `<li>${esc(n)}</li>`).join("");
    $("sqlMeta").textContent = `${d.row_count} row(s)` + (d.row_count > d.rows.length ? `, first ${d.rows.length} shown` : "");
    result.innerHTML = renderTable(d.rows, d.columns);
    lastRows = d.rows;
    lastColumns = d.columns;
    if (d.rows.length) $("downloadCsv").classList.remove("hidden");
  } catch (e) {
    result.innerHTML = `<p class="status">${esc(e.message)}</p>`;
  } finally {
    busy($("sqlButton"), "", false);
  }
}

function downloadCsv() {
  const cell = (v) => `"${String(v ?? "").replace(/"/g, '""')}"`;
  const lines = [lastColumns.map(cell).join(",")].concat(lastRows.map((r) => lastColumns.map((c) => cell(r[c])).join(",")));
  const url = URL.createObjectURL(new Blob([lines.join("\n")], { type: "text/csv" }));
  const a = document.createElement("a");
  a.href = url;
  a.download = "result.csv";
  a.click();
  URL.revokeObjectURL(url);
}

/* ---------- AI analyst ---------- */
function bubble(kind, text) {
  const div = document.createElement("div");
  div.className = `bubble ${kind}`;
  div.textContent = text;
  $("chat").appendChild(div);
  return div;
}

async function askAnalyst() {
  const prompt = $("analystPrompt").value.trim();
  if (!datasetId) return bubble("a", "Upload a dataset first.");
  if (!prompt) return;
  bubble("q", prompt);
  $("analystPrompt").value = "";
  const waiting = bubble("a", "Thinking... the first answer can take a minute.");
  busy($("analystButton"), "Thinking...", true);
  try {
    const d = await postJson("/api/analyst", { dataset_id: datasetId, prompt, history: history.slice(-4) });
    waiting.textContent = d.answer || "No answer was returned.";
    if (d.sql) {
      const small = document.createElement("div");
      small.className = "muted";
      small.textContent = "Query used: " + d.sql;
      waiting.appendChild(small);
    }
    history.push({ q: prompt, a: d.answer || "" });
  } catch (e) {
    waiting.textContent = e.message;
  } finally {
    busy($("analystButton"), "", false);
  }
}

/* ---------- start ---------- */
document.addEventListener("DOMContentLoaded", () => {
  checkHealth();
  $("uploadButton").addEventListener("click", uploadDataset);
  $("changeFileButton").addEventListener("click", resetWorkspace);
  $("dashboardButton").addEventListener("click", buildDashboard);
  $("sqlButton").addEventListener("click", runSql);
  $("analystButton").addEventListener("click", askAnalyst);
  $("downloadCsv").addEventListener("click", downloadCsv);
  document.querySelectorAll(".tab").forEach((b) => b.addEventListener("click", () => activateTab(b.dataset.tab)));
  [["chartPrompt", buildDashboard], ["sqlPrompt", runSql], ["analystPrompt", askAnalyst]].forEach(([id, fn]) => {
    $(id).addEventListener("keydown", (e) => { if (e.key === "Enter") fn(); });
  });
});
