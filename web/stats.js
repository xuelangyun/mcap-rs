(() => {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const state = {
    page: 1, pageSize: 50, total: 0, loaded: false, controller: null, detailController: null,
    filter: { dateFrom: "", dateTo: "", operatorCode: "", taskCode: "", qcStatus: "", scanStatus: "", uploaded: "", keyword: "", onlyUncovered: false },
    sortBy: "operate_time", sortOrder: "desc", scheduleRows: []
  };
  const el = {
    scanPanel: $("scanPanel"), statsPanel: $("statsPanel"), uploadPanel: $("uploadPanel"), scanTab: $("tabScanBtn"), statsTab: $("tabStatsBtn"), uploadTab: $("tabUploadBtn"),
    form: $("statsFilterForm"), dateFrom: $("statsDateFrom"), dateTo: $("statsDateTo"),
    operator: $("statsOperatorSelect"), task: $("statsTaskSelect"), qc: $("statsQcSelect"),
    scan: $("statsScanSelect"), uploaded: $("statsUploadSelect"), keyword: $("statsKeywordInput"),
    uncovered: $("statsOnlyUncovered"), refresh: $("statsRefreshBtn"), reset: $("statsResetBtn"),
    error: $("statsErrorBanner"), schedule: $("statsScheduleBanner"), operators: $("statsOperatorsContainer"),
    episodes: $("statsEpisodesContainer"), heading: $("statsEpisodesHeading"), sort: $("statsSortSelect"),
    export: $("statsExportBtn"), scheduleManage: $("scheduleManageBtn"),
    scheduleDialog: $("scheduleDialog"), scheduleClose: $("scheduleCloseBtn"),
    scheduleImportText: $("scheduleImportText"), scheduleImportFile: $("scheduleImportFile"),
    scheduleImportFileName: $("scheduleImportFileName"), scheduleImport: $("scheduleImportBtn"),
    scheduleAdd: $("scheduleAddRowBtn"), scheduleSave: $("scheduleSaveBtn"),
    scheduleRowsBody: $("scheduleRowsBody"), scheduleError: $("scheduleError"),
    scheduleRuleCount: $("scheduleRuleCount"), dailyChart: $("statsDailyChart"),
    dailyContainer: $("statsDailyContainer"), dailyCount: $("statsDailyCount"),
    detailDialog: $("episodeDetailDialog"), detailTitle: $("episodeDetailTitle"),
    detailPath: $("episodeDetailPath"), detailBody: $("episodeDetailBody"),
    detailClose: $("episodeDetailClose"),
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
  function uploadTime(value) {
    const raw = String(value || "").trim();
    if (!raw) return "-";
    const date = new Date(raw);
    if (Number.isNaN(date.getTime())) {
      return raw.replace("T", " ").replace(/\\.\\d+(?=Z|[+-]\\d{2}:?\\d{2}$)/, "").replace(/Z$/, "");
    }
    const pad = (part) => String(part).padStart(2, "0");
    return date.getFullYear() + "-" + pad(date.getMonth() + 1) + "-" + pad(date.getDate()) +
      " " + pad(date.getHours()) + ":" + pad(date.getMinutes()) + ":" + pad(date.getSeconds());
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
        getJson("/api/stats/episodes?" + ep, controller.signal),
        getJson("/api/stats/daily?" + q, controller.signal)
      ]);
      renderSummary(results[0]);
      renderEpisodes(results[1]);
      renderDaily(results[2]);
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
  function renderDaily(data) {
    const rows = data.rows || [];
    el.dailyCount.textContent = rows.length.toLocaleString() + " 条";
    el.dailyChart.replaceChildren();
    el.dailyContainer.replaceChildren();
    if (!rows.length) {
      const emptyChart = document.createElement("p");
      emptyChart.className = "results-empty-note";
      emptyChart.textContent = "当前筛选条件下暂无每日统计数据。";
      el.dailyChart.append(emptyChart);
      const emptyTable = document.createElement("p");
      emptyTable.className = "results-empty-note";
      emptyTable.textContent = "暂无每日人员明细。";
      el.dailyContainer.append(emptyTable);
      return;
    }

    const byDate = new Map();
    for (const row of rows) {
      const key = row.operateDate || "未知日期";
      let aggregate = byDate.get(key);
      if (!aggregate) {
        aggregate = { date: key, pass: 0, fail: 0, total: 0 };
        byDate.set(key, aggregate);
      }
      aggregate.pass += Number(row.passDurationNs || 0);
      aggregate.fail += Number(row.failDurationNs || 0);
      aggregate.total = aggregate.pass + aggregate.fail;
    }
    const dates = [...byDate.values()].sort((a, b) => {
      if (a.date === "未知日期") return 1;
      if (b.date === "未知日期") return -1;
      return a.date.localeCompare(b.date);
    });
    const visibleDates = dates.slice(-60);
    const maxDuration = Math.max(1, ...visibleDates.map((item) => item.total));
    const legend = document.createElement("div");
    legend.className = "stats-chart-legend";
    for (const [key, label] of [["pass", "合格"], ["fail", "不合格"]]) {
      const item = document.createElement("span");
      item.className = "stats-legend-item";
      const swatch = document.createElement("i");
      swatch.className = "stats-legend-swatch " + key;
      item.append(swatch, document.createTextNode(label));
      legend.append(item);
    }
    el.dailyChart.append(legend);

    const plot = document.createElement("div");
    plot.className = "stats-daily-plot";
    for (const item of visibleDates) {
      const line = document.createElement("div");
      line.className = "stats-daily-bar-row";
      const label = document.createElement("span");
      label.className = "stats-daily-date";
      label.textContent = item.date;
      const track = document.createElement("div");
      track.className = "stats-daily-track";
      const stack = document.createElement("div");
      stack.className = "stats-daily-stack";
      for (const key of ["pass", "fail"]) {
        const amount = item[key];
        if (amount <= 0) continue;
        const segment = document.createElement("span");
        segment.className = "stats-daily-segment " + key;
        segment.style.width = (amount / maxDuration * 100) + "%";
        segment.title = key + ": " + hms(amount);
        stack.append(segment);
      }
      track.append(stack);
      const value = document.createElement("span");
      value.className = "stats-daily-total";
      value.textContent = hms(item.total);
      line.append(label, track, value);
      plot.append(line);
    }
    el.dailyChart.append(plot);
    if (dates.length > visibleDates.length) {
      const note = document.createElement("p");
      note.className = "stats-chart-note";
      note.textContent = "图表显示最近 " + visibleDates.length + " 个操作日期；完整每日数据见下表和 Excel。";
      el.dailyChart.append(note);
    }

    const t = table([
      "采集人员", "操作日期", "总时长", "合格时长", "不合格时长", "待质检时长",
      "总条数", "合格条数", "不合格条数", "待质检条数", "已质检合格率"
    ]);
    const displayRows = rows.slice(0, 10000);
    for (const row of displayRows) {
      const tr = document.createElement("tr");
      cell(tr, row.operatorCode || "未分配");
      cell(tr, row.operateDate || "未知日期");
      cell(tr, hms(row.totalDurationNs), true);
      cell(tr, hms(row.passDurationNs), true);
      cell(tr, hms(row.failDurationNs), true);
      cell(tr, hms(row.pendingDurationNs), true);
      cell(tr, Number(row.totalCount || 0).toLocaleString(), true);
      cell(tr, Number(row.passCount || 0).toLocaleString(), true);
      cell(tr, Number(row.failCount || 0).toLocaleString(), true);
      cell(tr, Number(row.pendingCount || 0).toLocaleString(), true);
      cell(tr, Number(row.inspectedPassRate || 0).toFixed(1) + "%", true);
      t.tBodies[0].append(tr);
    }
    el.dailyContainer.append(t);
    if (rows.length > displayRows.length) {
      const note = document.createElement("p");
      note.className = "stats-chart-note";
      note.textContent = "页面仅显示前 " + displayRows.length + " 条；Excel 导出包含全部 " + rows.length + " 条每日统计。";
      el.dailyContainer.append(note);
    }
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
    const t = table(["操作时间", "采集人员", "任务", "质检状态", "扫描状态", "主视频时长", "上传时间", "上传", "文件大小", "排班提醒", "详情"]);
    items.forEach((item) => {
      const tr = document.createElement("tr");
      cell(tr, item.operateTime || item.operateDate || "-");
      cell(tr, item.operatorCode || "未分配");
      const task = item.taskCode || item.taskDir || item.taskName || "-";
      cell(tr, task, false, item.taskDir || task);
      cell(tr, statusLabel(item.qcStatus));
      cell(tr, statusLabel(item.scanStatus));
      cell(tr, hms(item.primaryDurationNs), true);
      const uploadTimeCell = cell(tr, uploadTime(item.uploadCompletedAt), true);
      if (item.uploadCompletedAt) uploadTimeCell.title = item.uploadCompletedAt;
      cell(tr, item.uploaded ? "已上传" : "未上传");
      cell(tr, bytes(item.finFileSize), true);
      const warn = cell(tr, item.scheduleWarning || "-", false, item.scheduleWarning || "");
      if (item.scheduleWarning) warn.classList.add("stats-warning-text");
      const action = document.createElement("td");
      const detailButton = document.createElement("button");
      detailButton.type = "button";
      detailButton.className = "btn btn-secondary btn-sm";
      detailButton.textContent = "详情";
      detailButton.addEventListener("click", () => openEpisodeDetail(item.episodeId));
      action.append(detailButton);
      tr.append(action);
      tr.title = item.relativePath || "";
      t.tBodies[0].append(tr);
    });
    el.episodes.append(t);
  }
  function detailField(label, value) {
    const item = document.createElement("div");
    item.className = "episode-detail-field";
    const dt = document.createElement("dt");
    dt.textContent = label;
    const dd = document.createElement("dd");
    dd.textContent = value === null || value === undefined || value === "" ? "-" : String(value);
    item.append(dt, dd);
    return item;
  }

  function renderEpisodeDetail(detail) {
    el.detailBody.replaceChildren();

    const makeGroup = (headingText, pairs) => {
      const section = document.createElement("section");
      section.className = "episode-detail-card";
      const heading = document.createElement("h3");
      heading.textContent = headingText;
      const list = document.createElement("dl");
      list.className = "episode-detail-grid";
      for (const [label, value] of pairs) list.append(detailField(label, value));
      section.append(heading, list);
      return section;
    };

    const qcLabel = statusLabel(detail.qcStatus);
    const uploadedLabel = detail.uploaded
      ? `是 (${detail.uploadStatus || "complete"})`
      : "否";
    const durationLabel = Number(detail.qcDurationSeconds || 0) > 0
      ? `${Number(detail.qcDurationSeconds).toFixed(3)}s (${detail.qcTimingSource || "-"})`
      : "-";
    const markerLabel =
      `.qc_pass=${detail.hasPassMarker ? "有" : "无"} / .qc_fail=${detail.hasFailMarker ? "有" : "无"}` +
      (detail.markerWarning ? ` (${detail.markerWarning})` : "");

    el.detailBody.append(
      makeGroup("采集归属与存储位置", [
        ["数据唯一 ID", detail.episodeId],
        ["采集人员", `${detail.operatorCode || "未分配"} (${detail.operatorSource || "-"})`],
        ["命中排班规则", detail.matchedScheduleRule],
        ["排班提醒", detail.scheduleWarning],
        ["目录后缀人员", detail.dirOperatorSuffix],
        ["操作时间", `${detail.operateTime || "-"} (${detail.operateTimeSource || "-"})`],
        ["任务目录 / 任务号", `${detail.taskDir || "-"} / ${detail.taskCode || "-"}`],
        ["来源桶", detail.sourceBucket],
        ["站点编号", detail.siteCode],
        ["FIN 文件", detail.primaryFinFile || detail.finFile],
        ["FIN 文件清单", detail.finFilesJson],
        ["FIN 文件大小", bytes(detail.finFileSize)],
        ["FIN 修改时间(ns)", detail.finMtimeNs],
        ["相对路径（无盘符）", detail.relativePath],
        ["首次 / 最近入库", `${detail.firstSeenAt || "-"} / ${detail.lastSeenAt || "-"}`]
      ]),
      makeGroup("质检状态与 qc_record.json", [
        ["质检状态", `${qcLabel} (${detail.qcStatusSource || "-"})`],
        ["标记文件", markerLabel],
        ["质检员", `${detail.inspectorUsername || "-"} (${detail.inspectorSupplier || "-"})`],
        ["质检员 ID", detail.inspectorId],
        ["质检开始 / 结束", `${detail.inspectionStartedAt || "-"} ~ ${detail.inspectionEndedAt || "-"}`],
        ["质检更新时间", detail.inspectionUpdatedAt],
        ["采集员账号", `${detail.collectorUsername || "-"} (${detail.collectorSupplier || "-"})`],
        ["采集员 ID", detail.collectorId],
        ["qc_record 起止 Unix 秒", `${detail.qcStartTimeUnix || "-"} ~ ${detail.qcEndTimeUnix || "-"}`],
        ["qc_record 起止纳秒", `${detail.qcStartTimeNs || "-"} ~ ${detail.qcEndTimeNs || "-"}`],
        ["qc_record 采集时长", durationLabel],
        ["未填写字段", detail.qcIncompleteFieldsJson],
        ["选定物品", detail.qcSelectedItemsJson],
        ["主视频精确时长", detail.primaryDurationNs > 0
          ? `${hms(detail.primaryDurationNs)} (${(detail.primaryDurationNs / 1e9).toFixed(3)}s, ${detail.primaryFrameCount || 0} 帧)`
          : "-"],
        ["MCAP 全局起止时间(ns)", `${detail.globalStartNs || 0} ~ ${detail.globalEndNs || 0}`],
        ["MCAP 全局时长", detail.globalDurationNs > 0
          ? `${(detail.globalDurationNs / 1e9).toFixed(3)}s`
          : "-"],
        ["MCAP 总消息数", Number(detail.totalMessages || 0).toLocaleString()],
        ["视频 Topic 数", Number(detail.videoTopicCount || (detail.videoTopics || []).length).toLocaleString()]
      ]),
      makeGroup("上传回执与设备元数据 (meta.json)", [
        ["是否已上传", uploadedLabel],
        ["Upload ID", detail.uploadId],
        ["OSS 前缀", detail.uploadPrefix],
        ["上传完成时间", detail.uploadCompletedAt],
        ["回执 FIN 文件", detail.uploadFinalFile],
        ["回执 FIN 大小", detail.uploadFinalSize ? bytes(detail.uploadFinalSize) : "-"],
        ["回执 qc_record SHA256", detail.uploadRecordSha256],
        ["采集设备 SN", detail.deviceSn],
        ["机器人", `${detail.robotId || "-"} (${detail.robotModel || "-"})`],
        ["设备套件 ID", detail.deviceKitId],
        ["软件基线 / SOP", `${detail.softwareBaseline || "-"} / ${detail.sopVersion || "-"}`],
        ["任务清单版本", detail.taskListVersion],
        ["任务名称 / 场景", `${detail.taskName || "-"} / ${detail.sceneName || "-"}`],
        ["环境 ID", detail.environmentId],
        ["采集地区", `${detail.city || "-"} ${detail.stateProvince || ""} ${detail.country || ""}`],
        ["meta.json 操作员 ID", detail.metaOperatorId],
        ["源录制 ID", detail.sourceRecordingId],
        ["meta.json 任务 ID", detail.metaTaskId],
        ["任务说明", detail.taskInstruction],
        ["任务变体", detail.taskVariation],
        ["采集物品 JSON", detail.collectionItemsJson],
        ["版本信息 JSON", detail.versionsJson],
        ["目录辅助文件", `meta.json=${detail.hasMetaJson ? "有" : "无"}, meta.before-qc=${detail.hasMetaBeforeQc ? "有" : "无"}, metadata.yaml=${detail.hasMetadataYaml ? "有" : "无}, qc_upload=${detail.hasUploadReceipt ? "有" : "无"}`],
        ["元数据解析异常", detail.metadataParseError],
        ["扫描异常", detail.scanError]
      ])
    );

    const topicSection = document.createElement("section");
    topicSection.className = "episode-detail-card";
    const topicHeading = document.createElement("h3");
    const topicRows = detail.videoTopics || [];
    topicHeading.textContent = `全部视频 Topic 明细 (${topicRows.length})`;
    topicSection.append(topicHeading);
    if (topicRows.length) {
      const wrapper = document.createElement("div");
      wrapper.className = "episode-detail-topic-wrap";
      const tableEl = document.createElement("table");
      tableEl.className = "episode-detail-topic-table";
      const thead = document.createElement("thead");
      const headRow = document.createElement("tr");
      for (const label of ["Topic", "主视频", "Channel ID", "Schema", "首帧时间(ns)", "末帧时间(ns)", "时长", "帧数"]) {
        const th = document.createElement("th");
        th.textContent = label;
        headRow.append(th);
      }
      thead.append(headRow);
      const tbody = document.createElement("tbody");
      for (const topic of topicRows) {
        const row = document.createElement("tr");
        const values = [
          topic.topic,
          topic.isPrimary ? "是" : "",
          topic.channelId,
          topic.schemaName,
          topic.firstFrameNs,
          topic.endFrameNs,
          hms(topic.durationNs),
          Number(topic.frameCount || 0).toLocaleString()
        ];
        for (const value of values) {
          const cellEl = document.createElement("td");
          cellEl.textContent = value === null || value === undefined || value === "" ? "-" : String(value);
          row.append(cellEl);
        }
        tbody.append(row);
      }
      tableEl.append(thead, tbody);
      wrapper.append(tableEl);
      topicSection.append(wrapper);
    } else {
      const empty = document.createElement("p");
      empty.className = "muted-text";
      empty.textContent = "没有保存视频 Topic 信息。";
      topicSection.append(empty);
    }
    el.detailBody.append(topicSection);

    for (const [label, raw] of [
      ["qc_record.json 原文", detail.qcRecordRaw],
      ["meta.json 原文", detail.metaJsonRaw],
      [".qc_upload.json 原文", detail.uploadReceiptRaw]
    ]) {
      if (!raw) continue;
      const rawSection = document.createElement("details");
      rawSection.className = "episode-detail-card episode-detail-raw";
      const summary = document.createElement("summary");
      summary.textContent = label;
      const pre = document.createElement("pre");
      pre.textContent = raw;
      rawSection.append(summary, pre);
      el.detailBody.append(rawSection);
    }

    const metadata = detail.qcMetadata || detail.metadata || {};
    const raw = document.createElement("details");
    raw.className = "episode-detail-card episode-detail-raw";
    const summary = document.createElement("summary");
    summary.textContent = "完整解析元数据 JSON";
    const pre = document.createElement("pre");
    pre.textContent = JSON.stringify(metadata, null, 2);
    raw.append(summary, pre);
    el.detailBody.append(raw);
  }

  async function openEpisodeDetail(episodeId) {
    if (state.detailController) state.detailController.abort();
    const controller = new AbortController();
    state.detailController = controller;
    el.detailTitle.textContent = "单条数据完整详情 · " + episodeId;
    el.detailPath.textContent = "正在加载…";
    el.detailBody.replaceChildren();
    const loading = document.createElement("p");
    loading.className = "muted-text"; loading.textContent = "正在读取 SQLite 记录…";
    el.detailBody.append(loading);
    if (!el.detailDialog.open) el.detailDialog.showModal();
    try {
      const detail = await getJson("/api/stats/episodes/" + encodeURIComponent(episodeId), controller.signal);
      if (state.detailController !== controller) return;
      el.detailPath.textContent = detail.relativePath || "";
      renderEpisodeDetail(detail);
    } catch (error) {
      if (error.name === "AbortError" || state.detailController !== controller) return;
      el.detailBody.replaceChildren();
      const message = document.createElement("p");
      message.className = "error-banner"; message.textContent = error.message || "读取详情失败";
      el.detailBody.append(message);
    } finally {
      if (state.detailController === controller) state.detailController = null;
    }
  }

  function switchTab(view) {
    const showScan = view === "scan";
    const showStats = view === "stats";
    const showUpload = view === "upload";
    el.scanPanel.hidden = !showScan;
    el.statsPanel.hidden = !showStats;
    el.uploadPanel.hidden = !showUpload;
    for (const [tab, active] of [[el.scanTab, showScan], [el.statsTab, showStats], [el.uploadTab, showUpload]]) {
      tab.classList.toggle("is-active", active);
      tab.setAttribute("aria-selected", String(active));
    }
    if (showStats && !state.loaded) load();
  }
  async function openScheduleDialog() {
    el.scheduleError.hidden = true;
    el.scheduleDialog.showModal();
    try {
      const data = await getJson("/api/stats/schedules");
      state.scheduleRows = (data.rules || []).map((rule) => ({
        workDate: rule.workDate || "",
        operatorCode: rule.operatorCode || "",
        startText: rule.startText || "",
        endText: rule.endText || "",
        note: rule.note || ""
      }));
      renderScheduleRows();
    } catch (error) {
      el.scheduleError.textContent = error.message || "加载排班规则失败";
      el.scheduleError.hidden = false;
    }
  }

  function renderScheduleRows() {
    el.scheduleRowsBody.replaceChildren();
    state.scheduleRows.forEach((rule, index) => {
      const row = document.createElement("tr");
      const fields = [
        ["workDate", "YYYY-MM-DD（默认留空）"],
        ["operatorCode", "op01"],
        ["startText", "08:00"],
        ["endText", "12:00"],
        ["note", "备注"]
      ];
      for (const [field, placeholder] of fields) {
        const td = document.createElement("td");
        const input = document.createElement("input");
        input.type = "text";
        input.value = rule[field] || "";
        input.placeholder = placeholder;
        input.setAttribute("aria-label", field);
        input.addEventListener("input", () => { state.scheduleRows[index][field] = input.value; });
        td.append(input);
        row.append(td);
      }
      const action = document.createElement("td");
      const remove = document.createElement("button");
      remove.type = "button";
      remove.className = "btn btn-ghost btn-sm";
      remove.textContent = "删除";
      remove.addEventListener("click", () => {
        state.scheduleRows.splice(index, 1);
        renderScheduleRows();
      });
      action.append(remove);
      row.append(action);
      el.scheduleRowsBody.append(row);
    });
    if (!state.scheduleRows.length) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = 6;
      cell.className = "muted-text";
      cell.textContent = "暂无数据库排班规则。";
      row.append(cell);
      el.scheduleRowsBody.append(row);
    }
    el.scheduleRuleCount.textContent = state.scheduleRows.length.toLocaleString() + " 条规则";
  }

  async function importScheduleText() {
    el.scheduleError.hidden = true;
    try {
      const file = el.scheduleImportFile.files && el.scheduleImportFile.files[0];
      const content = file ? await file.text() : el.scheduleImportText.value;
      if (!content.trim()) throw new Error("请粘贴排班内容或选择 人员.txt 文件。");
      const response = await fetch("/api/stats/schedules/import", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ content })
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || "导入排班失败");
      state.scheduleRows = (data.rules || []).map((rule) => ({
        workDate: rule.workDate || "",
        operatorCode: rule.operatorCode || "",
        startText: rule.startText || "",
        endText: rule.endText || "",
        note: rule.note || ""
      }));
      renderScheduleRows();
      const warnings = data.warnings || [];
      el.scheduleError.hidden = warnings.length === 0;
      el.scheduleError.textContent = warnings.length
        ? "已导入有效规则，但存在格式告警：" + warnings.join("；")
        : "";
      el.scheduleImportText.value = "";
      el.scheduleImportFile.value = "";
      el.scheduleImportFileName.textContent = "未选择文件";
    } catch (error) {
      el.scheduleError.textContent = error.message || "导入排班失败";
      el.scheduleError.hidden = false;
    }
  }

  async function saveScheduleRows() {
    el.scheduleError.hidden = true;
    try {
      const response = await fetch("/api/stats/schedules", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ rules: state.scheduleRows })
      });
      const data = await response.json();
      if (!response.ok) throw new Error(data.error || "保存排班规则失败");
      state.scheduleRows = (data.rules || []).map((rule) => ({
        workDate: rule.workDate || "",
        operatorCode: rule.operatorCode || "",
        startText: rule.startText || "",
        endText: rule.endText || "",
        note: rule.note || ""
      }));
      renderScheduleRows();
      el.scheduleDialog.close();
    } catch (error) {
      el.scheduleError.textContent = error.message || "保存排班规则失败";
      el.scheduleError.hidden = false;
    }
  }

  function init() {
    el.detailClose.addEventListener("click", () => el.detailDialog.close());
    el.detailDialog.addEventListener("close", () => {
      if (state.detailController) state.detailController.abort();
      state.detailController = null;
    });
    el.scheduleManage.addEventListener("click", openScheduleDialog);
    el.scheduleClose.addEventListener("click", () => el.scheduleDialog.close());
    el.scheduleAdd.addEventListener("click", () => {
      state.scheduleRows.push({ workDate: "", operatorCode: "", startText: "", endText: "", note: "" });
      renderScheduleRows();
    });
    el.scheduleImport.addEventListener("click", importScheduleText);
    el.scheduleImportFile.addEventListener("change", () => {
      const file = el.scheduleImportFile.files && el.scheduleImportFile.files[0];
      el.scheduleImportFileName.textContent = file ? file.name : "未选择文件";
    });
    el.scheduleSave.addEventListener("click", saveScheduleRows);
    el.scanTab.addEventListener("click", () => switchTab("scan"));
    el.statsTab.addEventListener("click", () => switchTab("stats"));
    el.uploadTab.addEventListener("click", () => switchTab("upload"));
    el.form.addEventListener("submit", (event) => { event.preventDefault(); state.page = 1; load(); });
    el.refresh.addEventListener("click", load);
    el.export.addEventListener("click", () => {
      readInputs();
      window.location.href = "/api/stats/export/report.xlsx?" + query(false);
    });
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
