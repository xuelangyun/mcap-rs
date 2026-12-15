(() => {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const state = {
    page: 1, pageSize: 50, total: 0, loaded: false, controller: null,
    filter: { dateFrom: "", dateTo: "", operatorCode: "", taskCode: "", qcStatus: "", scanStatus: "", uploaded: "", keyword: "", onlyUncovered: false },
    sortBy: "operateTime", sortOrder: "desc"
  };
  const el = {
    scanPanel: $("scanPanel"), statsPanel: $("statsPanel"), scanTab: $("tabScanBtn"), statsTab: $("tabStatsBtn"),
    form: $("statsFilterForm"), dateFrom: $("statsDateFrom"), dateTo: $("statsDateTo"),
    operator: $("statsOperatorSelect"), task: $("statsTaskSelect"), qc: $("statsQcSelect"),
    scan: $("statsScanSelect"), uploaded: $("statsUploadSelect"), keyword: $("statsKeywordInput"),
    uncovered: $("statsOnlyUncovered"), refresh: $("statsRefreshBtn"), reset: $("statsResetBtn"),
    error: $("statsErrorBanner"), schedule: $("statsScheduleBanner"), operators: $("statsOperatorsContainer"),
    episodes: $("statsEpisodesContainer"), heading: $("statsEpisodesHeading"), sort: $("statsSortSelect"),
    pageInfo: $("statsPageInfo"), prev: $("statsPrevBtn"), next: $("statsNextBtn"),
    totalDuration: $("statsTotalDuration"), totalMeta: $("statsTotalMeta"), passDuration: $("statsPassDuration"),
    passMeta: $("statsPassMeta"), failDuration: $("statsFailDuration"), failMeta: $("statsFailMeta"),
    pendingDuration: $("statsPendingDuration"), pendingMeta: $("statsPendingMeta"),
    uploadedDuration: $("statsUploadedDuration"), uploadedMeta: $("statsUploadedMeta"),
    operatorTaskCount: $("statsOperatorTaskCount"), passRateMeta: $("statsPassRateMeta")
  };

  function hms(ns) {
    const n = Math.max(0, Math.round((Number(ns) || 0) / 1e9));
    return [Math.floor(n / 3600), Math.floor((n % 3600) / 60), n % 60]
      .map((v) => String(v).padStart(2, "0")).join(":");
  }
  function bytes(size) {
    let n = Math.max(0, Number(size) || 0), unit = 0;
    const units = ["B", "KB", "MB", "GB", "TB"];
    while (n >= 1024 && unit < 4) { n /= 1024; unit += 1; }
    return n.toFixed(unit ? 2 : 0) + " " + units[unit];
  }
  function banner(message) {
    el.error.textContent = message || "";
    el.error.hidden = !message;
  }
  function readInputs() {
    Object.assign(state.filter, {
      dateFrom: el.dateFrom.value, dateTo: el.dateTo.value,
      operatorCode: el.operator.value, taskCode: el.task.value, qcStatus: el.qc.value,
      scanStatus: el.scan.value, uploaded: el.uploaded.value,
      keyword: el.keyword.value.trim(), onlyUncovered: el.uncovered.checked
    });
  }
  function query(includePage) {
    const p = new URLSearchParams();
    Object.entries(state.filter).forEach(([k, v]) => {
      if (v === true) p.set(k, "true");
      else if (v) p.set(k, v);
    });
    if (includePage) {
      p.set("page", String(state.page));
      p.set("pageSize", String(state.pageSize));
      p.set("sortBy", state.sortBy);
      p.set("sortOrder", state.sortOrder);
    }
    return p.toString();
  }
  async function getJson(url, signal) {
    const response = await fetch(url, { signal });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || "统计请求失败 (" + response.status + ")");
    return data;
  }
  async function load() {
    readInputs();
    if (state.controller) state.controller.abort();
    const controller = new AbortController();
    state.controller = controller;
    banner("");
    el.refresh.disabled = true;
    el.refresh.textContent = "查询中...";
    try {
      const q = query(false);
      const ep = query(true);
      const results = await Promise.all([
        getJson("/api/stats/summary?" + q, controller.signal),
        getJson("/api/stats/episodes?" + ep, controller.signal)
      ]);
      renderSummary(results[0]);
      renderEpisodes(results[1]);
      state.loaded = true;
    } catch (error) {
      if (error.name !== "AbortError") banner(error.message || "加载人员统计失败");
    } finally {
      if (state.controller === controller) {
        state.controller = null;
        el.refresh.disabled = false;
        el.refresh.textContent = "刷新统计";
      }
    }
  }
  function fillSelect(select, title, values, current) {
    select.replaceChildren();
    const first = document.createElement("option");
    first.value = ""; first.textContent = title; select.append(first);
    (values || []).forEach((value) => {
      const option = document.createElement("option");
      option.value = value; option.textContent = value; select.append(option);
    });
    select.value = current || "";
  }
  function renderSummary(data) {
    const k = data.kpi || {}, options = data.options || {};
    el.totalDuration.textContent = hms(k.totalDurationNs);
    el.totalMeta.textContent = Number(k.totalCount || 0).toLocaleString() + " 条数据";
    el.passDuration.textContent = hms(k.passDurationNs);
    el.passMeta.textContent = Number(k.passCount || 0).toLocaleString() + " 条合格";
    el.failDuration.textContent = hms(k.failDurationNs);
    el.failMeta.textContent = Number(k.failCount || 0).toLocaleString() + " 条不合格";
    el.pendingDuration.textContent = hms(k.pendingDurationNs);
    el.pendingMeta.textContent = Number(k.pendingCount || 0).toLocaleString() + " 条待质检";
    el.uploadedDuration.textContent = hms(k.uploadedDurationNs);
    el.uploadedMeta.textContent = Number(k.uploadedCount || 0).toLocaleString() + " 条已上传";
    el.operatorTaskCount.textContent = (k.operatorCount || 0) + " / " + (k.taskCount || 0);
    el.passRateMeta.textContent = "已质检合格率 " + Number(k.inspectedPassRate || 0).toFixed(1) + "%";
    fillSelect(el.operator, "全部人员", options.operators, state.filter.operatorCode);
    fillSelect(el.task, "全部任务", options.tasks, state.filter.taskCode);
    renderOperators(data.operators || []);
    const uncovered = Number(k.scheduleUncoveredCount || 0);
    el.schedule.hidden = !(uncovered || state.filter.onlyUncovered);
    el.schedule.textContent = uncovered
      ? "当前筛选范围内有 " + uncovered + " 条数据未命中排班时段，已回退目录后缀或标记为未分配。"
      : (state.filter.onlyUncovered ? "当前仅查看排班未覆盖的数据。" : "");
  }
  function table(headers) {
    const t = document.createElement("table");
    t.className = "stats-table";
    const head = document.createElement("thead"), row = document.createElement("tr");
    headers.forEach((h) => {
      const th = document.createElement("th"); th.textContent = h; row.append(th);
    });
    head.append(row); t.append(head, document.createElement("tbody"));
    return t;
  }
  function cell(row, value, numeric, title) {
    const td = document.createElement("td");
    td.textContent = value == null ? "" : String(value);
    if (numeric) td.classList.add("num");
    if (title) td.title = title;
    row.append(td); return td;
  }
  function renderOperators(rows) {
    el.operators.replaceChildren();
    if (!rows.length) {
      const p = document.createElement("p"); p.className = "results-empty-note";
      p.textContent = "暂无人员统计数据。先完成目录扫描并同步入库。";
      el.operators.append(p); return;
    }
    const t = table(["采集人员", "总时长", "总条数", "合格时长", "合格条数", "不合格时长", "不合格条数", "待质检时长", "已质检合格率", "已上传（条 / 时长）", "工作天数 / 任务数"]);
    rows.forEach((r) => {
      const tr = document.createElement("tr");
      tr.className = "stats-operator-row" + (state.filter.operatorCode === r.operatorCode ? " is-selected" : "");
      tr.tabIndex = 0;
      const choose = () => {
        state.filter.operatorCode = state.filter.operatorCode === r.operatorCode ? "" : r.operatorCode;
        el.operator.value = state.filter.operatorCode; state.page = 1; load();
      };
      tr.addEventListener("click", choose);
      tr.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); choose(); } });
      cell(tr, r.operatorCode || "未分配");
      cell(tr, hms(r.totalDurationNs), true);
      cell(tr, Number(r.totalCount || 0).toLocaleString(), true);
      cell(tr, hms(r.passDurationNs), true);
      cell(tr, Number(r.passCount || 0).toLocaleString(), true);
      cell(tr, hms(r.failDurationNs), true);
      cell(tr, Number(r.failCount || 0).toLocaleString(), true);
      cell(tr, hms(r.pendingDurationNs), true);
      cell(tr, Number(r.inspectedPassRate || 0).toFixed(1) + "%", true);
      cell(tr, Number(r.uploadedCount || 0) + " / " + hms(r.uploadedDurationNs), true);
      cell(tr, (r.workDays || 0) + " 天 / " + (r.taskCount || 0) + " 项", true);
      t.tBodies[0].append(tr);
    });
    el.operators.append(t);
  }
  function statusLabel(s) {
    return ({ pass: "合格", fail: "不合格", pending: "待质检", ok: "正常" })[s] || s || "-";
  }
  function renderEpisodes(data) {
    const items = data.items || [];
    state.total = Number(data.total || 0);
    state.page = Number(data.page || state.page);
    state.pageSize = Number(data.pageSize || state.pageSize);
    el.heading.textContent = "单条数据明细" + (state.filter.operatorCode ? "（" + state.filter.operatorCode + "）" : "") + " · 共 " + state.total.toLocaleString() + " 条";
    const start = state.total ? (state.page - 1) * state.pageSize + 1 : 0;
    el.pageInfo.textContent = "第 " + state.page + " 页 · " + start + "-" + Math.min(state.page * state.pageSize, state.total) + " / " + state.total + " 条";
    el.prev.disabled = state.page <= 1;
    el.next.disabled = state.page * state.pageSize >= state.total;
    el.episodes.replaceChildren();
    if (!items.length) {
      const p = document.createElement("p"); p.className = "results-empty-note"; p.textContent = "当前筛选条件下没有数据。";
      el.episodes.append(p); return;
    }
    const t = table(["操作时间", "采集人员", "任务", "质检状态", "扫描状态", "主视频时长", "帧数", "上传", "文件大小", "排班提醒"]);
    items.forEach((item) => {
      const tr = document.createElement("tr");
      cell(tr, item.operateTime || item.operateDate || "-");
      cell(tr, item.operatorCode || "未分配");
      const task = item.taskCode || item.taskDir || item.taskName || "-";
      cell(tr, task, false, item.taskDir || task);
      cell(tr, statusLabel(item.qcStatus));
      cell(tr, statusLabel(item.scanStatus));
      cell(tr, hms(item.primaryDurationNs), true);
      cell(tr, Number(item.primaryFrameCount || 0).toLocaleString(), true);
      cell(tr, item.uploaded ? "已上传" : "未上传");
      cell(tr, bytes(item.finFileSize), true);
      const warn = cell(tr, item.scheduleWarning || "-", false, item.scheduleWarning || "");
      if (item.scheduleWarning) warn.classList.add("stats-warning-text");
      tr.title = item.relativePath || "";
      t.tBodies[0].append(tr);
    });
    el.episodes.append(t);
  }
  function switchTab(showStats) {
    el.scanPanel.hidden = showStats;
    el.statsPanel.hidden = !showStats;
    el.scanTab.classList.toggle("is-active", !showStats);
    el.statsTab.classList.toggle("is-active", showStats);
    el.scanTab.setAttribute("aria-selected", String(!showStats));
    el.statsTab.setAttribute("aria-selected", String(showStats));
    if (showStats && !state.loaded) load();
  }
  function init() {
    el.scanTab.addEventListener("click", () => switchTab(false));
    el.statsTab.addEventListener("click", () => switchTab(true));
    el.form.addEventListener("submit", (event) => { event.preventDefault(); state.page = 1; load(); });
    el.refresh.addEventListener("click", load);
    el.reset.addEventListener("click", () => {
      Object.keys(state.filter).forEach((key) => { state.filter[key] = key === "onlyUncovered" ? false : ""; });
      state.page = 1;
      el.dateFrom.value = ""; el.dateTo.value = ""; el.operator.value = ""; el.task.value = "";
      el.qc.value = ""; el.scan.value = ""; el.uploaded.value = ""; el.keyword.value = ""; el.uncovered.checked = false;
      load();
    });
    el.sort.addEventListener("change", () => {
      const parts = el.sort.value.split(":"); state.sortBy = parts[0]; state.sortOrder = parts[1] || "desc"; state.page = 1; load();
    });
    el.prev.addEventListener("click", () => { if (state.page > 1) { state.page -= 1; load(); } });
    el.next.addEventListener("click", () => { if (state.page * state.pageSize < state.total) { state.page += 1; load(); } });
  }
  init();
})();
