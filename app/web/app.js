/* pprof 差分工作台 frontend — vanilla JS, no build step, no external deps. */
"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

const STORE_KEY = "pprof-diff-sid-v1";

const state = {
  sid: null,
  session: null,
  diff: null,
  fixtures: [],
  badResults: [],
  pick: null, // { pid, group } when choosing metric before first lock
  sortKey: "cum_diff",
  sortDir: "desc",
  q: "",
  nonzero: false,
  visible: 200,
};

class ApiError extends Error {
  constructor(status, error) {
    super(error && error.message ? error.message : `HTTP ${status}`);
    this.status = status;
    this.error = error || { code: "HTTP_" + status, message: this.message };
  }
}

function esc(s) {
  return String(s == null ? "" : s)
    .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}
const fmtNum = new Intl.NumberFormat("zh-CN");
function fmt(n) { return fmtNum.format(Number(n) || 0); }
function fmtSigned(n) {
  n = Number(n) || 0;
  return (n > 0 ? "+" : "") + fmt(n);
}
function fmtBytes(n) {
  if (n == null) return "";
  if (n < 1024) return n + " B";
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KiB";
  return (n / 1024 / 1024).toFixed(2) + " MiB";
}
function fmtOffset(off) {
  if (off == null) return "";
  if (off >= 1024 * 1024) return `${off} B（${(off / 1048576).toFixed(2)} MiB 偏移）`;
  return `${off} B 偏移`;
}

/* ------------------------------------------------------------------ API */

async function apiJson(method, path, body) {
  const opts = { method, headers: {} };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new ApiError(res.status, data.error);
  return data;
}

async function uploadBlob(blob, filename) {
  const url = `/api/sessions/${state.sid}/packages?filename=${encodeURIComponent(filename)}`;
  const res = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/gzip" },
    body: blob,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new ApiError(res.status, data.error);
  return data.package;
}

async function ensureSession() {
  let sid = localStorage.getItem(STORE_KEY);
  if (sid) {
    try {
      const s = await apiJson("GET", `/api/sessions/${sid}`);
      state.sid = sid;
      state.session = s;
      return;
    } catch (e) {
      if (e.status !== 404) throw e;
    }
  }
  const created = await apiJson("POST", "/api/sessions");
  state.sid = created.id;
  state.session = created.state;
  localStorage.setItem(STORE_KEY, state.sid);
}

async function refreshAll() {
  const [s, d, f] = await Promise.all([
    apiJson("GET", `/api/sessions/${state.sid}`),
    apiJson("GET", `/api/sessions/${state.sid}/diff`),
    apiJson("GET", "/api/fixtures").catch(() => ({ fixtures: [] })),
  ]);
  state.session = s;
  state.diff = d;
  state.fixtures = f.fixtures || [];
  renderAll();
}

/* ---------------------------------------------------------------- toast */

function toast(message, kind = "info", ms = 3600) {
  const wrap = $("#toastWrap");
  const el = document.createElement("div");
  el.className = "toast " + kind;
  el.innerHTML = `<span>${kind === "ok" ? "✅" : kind === "err" ? "⚠️" : kind === "warn" ? "🔔" : "ℹ️"}</span><span>${esc(message)}</span>`;
  wrap.appendChild(el);
  setTimeout(() => { el.style.opacity = "0"; el.style.transition = "opacity .3s"; }, ms - 300);
  setTimeout(() => el.remove(), ms);
}

function showError(err, context) {
  const e = err instanceof ApiError ? err.error : { code: "NETWORK", message: String(err && err.message || err) };
  const panel = $("#errorPanel");
  panel.hidden = false;
  $("#errCode").textContent = e.code || "ERROR";
  $("#errMsg").textContent = (context ? context + "：" : "") + (e.message || "未知错误");
  const meta = [];
  if (e.offset != null) meta.push(`<span>📍 解压偏移 ${esc(fmtOffset(e.offset))}</span>`);
  if (e.compression) meta.push(`<span>🗜️ 压缩错因：${esc(e.compression)}</span>`);
  if (e.status) meta.push(`<span>HTTP ${e.status}</span>`);
  $("#errMeta").innerHTML = meta.join("");
  toast(`${e.code}: ${e.message}`, "err", 6000);
}

/* --------------------------------------------------------------- render */

function renderHealth(ok) {
  const dot = $("#healthDot");
  dot.classList.toggle("ok", !!ok);
  dot.classList.toggle("bad", ok === false);
  $("#healthText").textContent = ok ? "服务正常" : "服务异常";
}

function renderMetric() {
  const m = state.session && state.session.metric;
  const bar = $("#metricBar");
  if (m) {
    bar.classList.add("locked");
    bar.classList.remove("unlocked");
    $("#metricLockIcon").textContent = "🔒";
    $("#metricTitle").innerHTML =
      `会话已锁定一致指标 <span class="metric-pill">${esc(m.type)} / ${esc(m.unit)}</span>`;
    $("#metricHint").textContent = "非空会话内所有基线/目标包均须包含该样本类型与单位；新增包不匹配将被拒绝且现态不变。";
  } else {
    bar.classList.add("unlocked");
    bar.classList.remove("locked");
    $("#metricLockIcon").textContent = "🔓";
    $("#metricTitle").textContent = "尚未锁定";
    $("#metricHint").textContent = "首次把包加入基线/目标时选择类型与单位；也可在下方显式锁定。";
  }
  // metric select options from all imported packages
  const sel = $("#metricSelect");
  const pairs = [];
  const seen = new Set();
  for (const p of (state.session?.packages || [])) {
    for (const t of p.sample_types) {
      const key = t.type + "\u0000" + t.unit;
      if (!seen.has(key)) { seen.add(key); pairs.push(t); }
    }
  }
  sel.innerHTML = pairs.length
    ? pairs.map((t) => `<option value="${esc(t.type)}|${esc(t.unit)}">${esc(t.type)} / ${esc(t.unit)}</option>`).join("")
    : `<option value="">（先上传 pprof 包）</option>`;
  $("#lockMetricBtn").disabled = !pairs.length || !!m;
  $("#exportBtn").href = `/api/sessions/${state.sid}/export`;
}

function packageItemHtml(p) {
  const activeB = p.assigned === "baseline" ? "active-b" : "";
  const activeT = p.assigned === "target" ? "active-t" : "";
  const locked = !!(state.session && state.session.metric);
  let picker = "";
  if (state.pick && state.pick.pid === p.pid) {
    const opts = p.sample_types.map((t, i) =>
      `<option value="${i}">${esc(t.type)} / ${esc(t.unit)}</option>`).join("");
    picker = `<div class="metric-pick">
      <select class="select" data-pick-select>${opts}</select>
      <button class="btn primary sm" data-pick-confirm>确定分组</button>
      <button class="btn sm" data-pick-cancel>取消</button></div>`;
  }
  return `<li class="pkg-item ${p.assigned ? "assigned-" + p.assigned : ""}" data-pid="${esc(p.pid)}">
    <div class="pkg-name">📄 ${esc(p.filename)}</div>
    <div class="pkg-meta">${fmtBytes(p.compressed_size)} · ${fmt(p.samples)} 样本 · ${p.locations} 位置 · ${p.functions} 函数 · ${p.unique_stacks || 0} 折叠栈</div>
    <div class="type-chips">${p.sample_types.map((t) =>
      `<span class="type-chip">${esc(t.type)}:${esc(t.unit)}</span>`).join("")}</div>
    <div class="pkg-controls">
      <button class="btn sm ${activeB}" data-assign="baseline">${p.assigned === "baseline" ? "✓ 基线" : "加入基线"}</button>
      <button class="btn sm ${activeT}" data-assign="target">${p.assigned === "target" ? "✓ 目标" : "加入目标"}</button>
      <button class="btn sm" data-assign="none" ${p.assigned ? "" : "disabled"}>移出分组</button>
      <button class="btn sm danger-ghost" data-delete title="从会话删除该包">删除</button>
    </div>${picker}</li>`;
}

function renderPackages() {
  const s = state.session;
  const byId = new Map((s?.packages || []).map((p) => [p.pid, p]));
  const baseEl = $("#baselineList"), targetEl = $("#targetList"), inboxEl = $("#inboxList");
  $("#baseCount").textContent = s?.baseline.length || 0;
  $("#targetCount").textContent = s?.target.length || 0;
  const inbox = (s?.packages || []).filter((p) => !p.assigned);
  $("#inboxCount").textContent = inbox.length;

  const renderGroup = (ids, el, group) => {
    const items = ids.map((pid) => byId.get(pid)).filter(Boolean);
    el.innerHTML = items.length
      ? items.map((p) => groupItemHtml(p, group)).join("")
      : `<li class="empty-list">暂无包${group === "baseline" ? "（基线）" : "（目标）"}</li>`;
  };
  renderGroup(s?.baseline || [], baseEl, "baseline");
  renderGroup(s?.target || [], targetEl, "target");
  inboxEl.innerHTML = inbox.length
    ? inbox.map(packageItemHtml).join("")
    : `<li class="empty-list">上传的包会先出现在这里，再分配到基线或目标组。</li>`;
  wirePackageEvents();
}

function groupItemHtml(p, group) {
  return `<li class="pkg-item assigned-${group}" data-pid="${esc(p.pid)}">
    <div class="pkg-name">📄 ${esc(p.filename)}</div>
    <div class="pkg-meta">${fmt(p.samples)} 样本 · ${p.unique_stacks || 0} 折叠栈 · ${p.sample_types.map((t) => esc(t.type)).join(", ")}</div>
    <div class="pkg-controls">
      <button class="btn sm" data-withdraw="1">撤单包（移出）</button>
    </div></li>`;
}

function wirePackageEvents() {
  $$("#inboxList .pkg-item").forEach((li) => {
    const pid = li.dataset.pid;
    li.querySelectorAll("[data-assign]").forEach((btn) => {
      btn.addEventListener("click", async () => {
        const g = btn.dataset.assign;
        if (g === "none") { await doAssign(pid, null); return; }
        if (state.session.metric) { await doAssign(pid, g); return; }
        // First assignment: ask which sample type/unit to lock.
        state.pick = { pid, group: g };
        renderPackages();
      });
    });
    const del = li.querySelector("[data-delete]");
    if (del) del.addEventListener("click", async () => {
      if (!confirm(`从会话删除包「${li.querySelector(".pkg-name").textContent}」？`)) return;
      try {
        await apiJson("DELETE", `/api/sessions/${state.sid}/packages/${pid}`);
        state.pick = null;
        await refreshAll();
        toast("包已删除", "ok");
      } catch (e) { showError(e); }
    });
    const confirmBtn = li.querySelector("[data-pick-confirm]");
    if (confirmBtn) confirmBtn.addEventListener("click", async () => {
      const ci = Number(li.querySelector("[data-pick-select]").value);
      const p = state.session.packages.find((x) => x.pid === pid);
      const t = p.sample_types[ci];
      await doAssign(pid, state.pick.group, { type: t.type, unit: t.unit });
      state.pick = null;
    });
    const cancelBtn = li.querySelector("[data-pick-cancel]");
    if (cancelBtn) cancelBtn.addEventListener("click", () => { state.pick = null; renderPackages(); });
  });
  $$("#baselineList .pkg-item, #targetList .pkg-item").forEach((li) => {
    const btn = li.querySelector("[data-withdraw]");
    if (btn) btn.addEventListener("click", () => doAssign(li.dataset.pid, null));
  });
}

async function doAssign(pid, group, metric) {
  try {
    const body = { pid, group };
    if (metric) body.metric = metric;
    const data = await apiJson("POST", `/api/sessions/${state.sid}/assign`, body);
    state.session = data.state;
    state.pick = null;
    await refreshDiffOnly();
    renderAll();
    toast(group === null ? "已将包移出分组" : `已加入${group === "baseline" ? "基线" : "目标"}组`, "ok", 2200);
  } catch (e) { showError(e); await refreshAll(); }
}

async function refreshDiffOnly() {
  const d = await apiJson("GET", `/api/sessions/${state.sid}/diff`);
  state.diff = d;
}

/* --------------------------------------------------------------- diff */

function filteredRows() {
  let rows = (state.diff && state.diff.rows) || [];
  const q = state.q.trim().toLowerCase();
  if (q) rows = rows.filter((r) =>
    r.name.toLowerCase().includes(q) || r.file.toLowerCase().includes(q));
  if (state.nonzero) rows = rows.filter((r) => r.flat_diff !== 0 || r.cum_diff !== 0);
  const key = state.sortKey, dir = state.sortDir === "asc" ? 1 : -1;
  rows = rows.slice().sort((a, b) => {
    let va, vb;
    if (key === "name") { va = a.name + a.file; vb = b.name + b.file; return va < vb ? -1 * dir : va > vb ? 1 * dir : 0; }
    va = Math.abs(a[key]); vb = Math.abs(b[key]);
    return (va - vb) * dir || a.name.localeCompare(b.name);
  });
  return rows;
}

function renderStats() {
  const st = (state.diff && state.diff.stats) || {};
  const m = state.diff && state.diff.metric;
  const chips = [
    [`指标`, m ? `${m.type}/${m.unit}` : "未锁定"],
    [`基线包`, `${st.baseline_packages || 0} / ${fmt(st.baseline_samples || 0)} 样本`],
    [`目标包`, `${st.target_packages || 0} / ${fmt(st.target_samples || 0)} 样本`],
    [`折叠栈 B/T`, `${st.baseline_stacks || 0} / ${st.target_stacks || 0}`],
    [`函数`, st.functions || 0],
    [`导出非零栈`, st.export_stacks || 0],
  ];
  $("#statsRow").innerHTML = chips.map(([k, v]) =>
    `<span class="stat">${esc(k)}<b>${esc(String(v))}</b></span>`).join("");
}

function renderDiff() {
  renderStats();
  const rows = filteredRows();
  const body = $("#diffBody");
  const total = rows.length;
  const shown = rows.slice(0, state.visible);
  $("#rowCount").textContent = total
    ? `共 ${fmt(total)} 个函数${state.visible < total ? `，当前显示 ${fmt(shown.length)}` : ""}`
    : "";
  $("#moreRowsBtn").hidden = state.visible >= total;
  if (!total) {
    const hasData = state.diff && state.diff.metric;
    body.innerHTML = `<tr><td colspan="7" class="empty-cell">${
      hasData ? "没有符合筛选条件的函数。" : "还没有差分数据：导入演示场景，或把包加入基线/目标组并锁定指标。"
    }</td></tr>`;
    return;
  }
  body.innerHTML = shown.map((r) => {
    const cls = (v) => v > 0 ? "delta-up" : v < 0 ? "delta-down" : "num-zero";
    const hot = r.cum_diff !== 0 ? "row-hot" : "";
    return `<tr class="${hot}">
      <td class="col-fn fn-cell">
        <div class="fn-name">${esc(r.name)}</div>
        <div class="fn-file" title="${esc(r.file)}">${esc(r.file)}</div>
      </td>
      <td class="${r.flat_baseline === 0 ? "num-zero" : ""}">${fmt(r.flat_baseline)}</td>
      <td class="${r.flat_target === 0 ? "num-zero" : ""}">${fmt(r.flat_target)}</td>
      <td class="delta-cell ${cls(r.flat_diff)}">${fmtSigned(r.flat_diff)}</td>
      <td class="${r.cum_baseline === 0 ? "num-zero" : ""}">${fmt(r.cum_baseline)}</td>
      <td class="${r.cum_target === 0 ? "num-zero" : ""}">${fmt(r.cum_target)}</td>
      <td class="delta-cell delta-cum ${cls(r.cum_diff)}">${fmtSigned(r.cum_diff)}</td>
    </tr>`;
  }).join("");
}

function renderFixtures() {
  const bad = state.fixtures.filter((f) => f.kind === "bad");
  $("#badCount").textContent = bad.length;
}

function renderBadResults() {
  const el = $("#badResults");
  if (!state.badResults.length) { el.innerHTML = ""; return; }
  el.innerHTML = state.badResults.map((r) => {
    const pass = r.pass;
    return `<div class="st-row">
      <span class="st-name" title="${esc(r.name)}">${esc(r.name)}</span>
      <span class="st-code">期望 ${esc(r.expect)} · 实得 ${esc(r.got)}${r.offset != null ? " · off=" + r.offset : ""}</span>
      <span class="st-badge ${pass ? "pass" : "fail"}">${pass ? "拒绝 ✓" : "异常 ✗"}</span>
    </div>`;
  }).join("");
}

function renderAll() {
  $("#sidText").textContent = state.sid ? state.sid.slice(0, 8) + "…" : "—";
  renderMetric();
  renderPackages();
  renderDiff();
  renderFixtures();
  renderBadResults();
}

/* ------------------------------------------------------------ demo/selftest */

async function loadDemoScene() {
  const btn = $("#demoBtn");
  btn.disabled = true;
  const old = btn.textContent;
  btn.textContent = "⏳ 上传并分组中…";
  try {
    await ensureSession();
    for (const name of ["demo-baseline.pb.gz", "demo-target.pb.gz"]) {
      const res = await fetch(`/fixtures/${name}`);
      if (!res.ok) throw new Error("内置样例缺失：" + name);
      const blob = await res.blob();
      await uploadBlob(blob, name);
    }
    await refreshAll();
    const base = state.session.packages.find((p) => p.filename === "demo-baseline.pb.gz"
      && p.assigned !== "target");
    const tgt = state.session.packages.filter((p) => p.filename === "demo-target.pb.gz")
      .pop();
    if (!state.session.metric) {
      await doAssign(base.pid, "baseline", { type: "samples", unit: "count" });
      await doAssign(tgt.pid, "target", { type: "samples", unit: "count" });
    } else {
      await doAssign(base.pid, "baseline");
      await doAssign(tgt.pid, "target");
    }
    await refreshAll();
    toast("演示场景已载入：递归 parse 与内联 add/handle 的差值已计算", "ok", 5200);
  } catch (e) {
    showError(e, "演示场景载入失败");
  } finally {
    btn.disabled = false;
    btn.textContent = old;
  }
}

async function runBadSelfTest() {
  const btn = $("#runBadBtn");
  btn.disabled = true;
  state.badResults = [];
  renderBadResults();
  const bad = state.fixtures.filter((f) => f.kind === "bad");
  let passed = 0;
  for (const f of bad) {
    let got = "ACCEPTED", info = null;
    try {
      const res = await fetch(`/fixtures/${f.name}`);
      const blob = await res.blob();
      await uploadBlob(blob, f.name);
    } catch (e) {
      const er = e instanceof ApiError ? e.error : { code: "NETWORK" };
      got = er.code || "ERROR";
      info = er;
    }
    const pass = got === f.expect_code;
    if (pass) passed++;
    state.badResults.push({
      name: f.name, expect: f.expect_code, got, pass,
      offset: info && info.offset != null ? info.offset : null,
    });
    renderBadResults();
  }
  btn.disabled = false;
  toast(`坏样例自检完成：${passed}/${bad.length} 个按预期拒绝，会话状态保持不变`,
    passed === bad.length ? "ok" : "warn", 6000);
  await refreshAll();
}

async function uploadFiles(fileList) {
  const files = Array.from(fileList || []);
  if (!files.length) return;
  await ensureSession();
  let ok = 0, fail = 0;
  for (const file of files) {
    try {
      await uploadBlob(file, file.name);
      ok++;
    } catch (e) {
      fail++;
      showError(e, `文件「${file.name}」被拒绝`);
    }
  }
  await refreshAll();
  if (ok) toast(`成功导入 ${ok} 个包${fail ? `，${fail} 个被拒绝` : ""}`, fail ? "warn" : "ok", 4200);
}

/* ----------------------------------------------------------------- init */

function bindEvents() {
  const dz = $("#dropzone"), input = $("#fileInput");
  dz.addEventListener("click", () => input.click());
  dz.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); input.click(); } });
  input.addEventListener("change", () => { uploadFiles(input.files); input.value = ""; });
  ["dragenter", "dragover"].forEach((ev) => dz.addEventListener(ev, (e) => {
    e.preventDefault(); dz.classList.add("drag");
  }));
  ["dragleave", "drop"].forEach((ev) => dz.addEventListener(ev, (e) => {
    e.preventDefault(); dz.classList.remove("drag");
  }));
  dz.addEventListener("drop", (e) => uploadFiles(e.dataTransfer.files));

  $("#demoBtn").addEventListener("click", loadDemoScene);
  $("#runBadBtn").addEventListener("click", runBadSelfTest);
  $("#errClose").addEventListener("click", () => { $("#errorPanel").hidden = true; });

  $$("#exampleRow .chip-btn").forEach((btn) => btn.addEventListener("click", async () => {
    const name = btn.dataset.example;
    try {
      await ensureSession();
      const res = await fetch(`/fixtures/${name}`);
      if (!res.ok) throw new Error("样例缺失：" + name);
      const blob = await res.blob();
      await uploadBlob(blob, name);
      await refreshAll();
      toast(`已导入内置样例 ${name}，可在下方加入基线/目标组`, "ok");
    } catch (e) { showError(e); }
  }));

  $("#newSessionBtn").addEventListener("click", async () => {
    if (!confirm("新建会话将清空当前工作台的分组与导入状态（服务端内存会话）。继续？")) return;
    localStorage.removeItem(STORE_KEY);
    state.pick = null; state.badResults = []; state.diff = null;
    await ensureSession();
    await refreshAll();
    toast("已创建新会话", "ok");
  });

  $("#lockMetricBtn").addEventListener("click", async () => {
    const [t, u] = $("#metricSelect").value.split("|");
    if (!t) return;
    try {
      await apiJson("POST", `/api/sessions/${state.sid}/metric`, { type: t, unit: u });
      await refreshAll();
      toast(`已锁定指标 ${t} / ${u}`, "ok");
    } catch (e) { showError(e); }
  });

  $("#searchInput").addEventListener("input", (e) => {
    state.q = e.target.value; state.visible = 200; renderDiff();
  });
  $("#nonzeroChk").addEventListener("change", (e) => {
    state.nonzero = e.target.checked; state.visible = 200; renderDiff();
  });
  $("#sortSelect").addEventListener("change", (e) => {
    const [k, d] = e.target.value.split("|");
    state.sortKey = k; state.sortDir = d; renderDiff();
  });
  $$(".diff-table th.sortable").forEach((th) => th.addEventListener("click", () => {
    const k = th.dataset.sort;
    if (state.sortKey === k) state.sortDir = state.sortDir === "desc" ? "asc" : "desc";
    else { state.sortKey = k; state.sortDir = "desc"; }
    $("#sortSelect").value = `${k}|${state.sortDir}`;
    renderDiff();
  }));
  $("#moreRowsBtn").addEventListener("click", () => { state.visible += 200; renderDiff(); });

  $("#exportBtn").addEventListener("click", (e) => {
    const m = state.session && state.session.metric;
    const n = (state.session?.baseline.length || 0) + (state.session?.target.length || 0);
    if (!m || n === 0) {
      e.preventDefault();
      toast("请先锁定指标并把至少一个包加入基线或目标组，再导出", "warn", 4500);
    }
  });

  setInterval(async () => {
    try {
      const h = await apiJson("GET", "/api/health");
      renderHealth(!!h.ok);
    } catch { renderHealth(false); }
  }, 15000);
}

(async function init() {
  bindEvents();
  try {
    const h = await apiJson("GET", "/api/health");
    renderHealth(!!h.ok);
    await ensureSession();
    await refreshAll();
  } catch (e) {
    renderHealth(false);
    showError(e, "初始化失败");
  }
})();
