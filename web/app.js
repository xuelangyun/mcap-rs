(() => {
  "use strict";

  const STATUS_LABELS = {
    ok: "正常",
    missing_fin: "缺失 FIN",
    multi_fin: "多 FIN 告警",
    invalid_mcap: "MCAP 异常",
    no_video_topic: "无视频 Topic"
  };

  const LEVEL_LABELS = {
    root: "合集层",
    batch: "任务层",
    item: "单条层",
    multi: "多路径"
  };

  const state = {
    scanResult: null,
    paths: [],
    filterMode: "all", // all | ok | error
    detailDurationSort: "", // "" | "ascending" | "descending"
    overviewDurationSort: "", // "" | "ascending" | "descending"
    durationMinSeconds: "",
    durationMaxSeconds: "",
    selectedGroupIndex: null,
    dirBrowseCurrent: "",
    dirBrowseParent: "",
    dirBrowseIsRoot: true,
    pendingDelete: null,
    shutdownInProgress: false,
    dirBrowsePurpose: "scan"
  };

  const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });

  const el = {
    exitBtn: document.getElementById("exitBtn"),
    shutdownDialog: document.getElementById("shutdownDialog"),
    shutdownError: document.getElementById("shutdownError"),
    shutdownConfirmBtn: document.getElementById("shutdownConfirmBtn"),
    shutdownOverlay: document.getElementById("shutdownOverlay"),
    scanForm: document.getElementById("scanForm"),
    pathInput: document.getElementById("pathInput"),
    pathTags: document.getElementById("pathTags"),
    addPathBtn: document.getElementById("addPathBtn"),
    browseBtn: document.getElementById("browseBtn"),
    scanBtn: document.getElementById("scanBtn"),
    autoIncludeFail: document.getElementById("autoIncludeFail"),
    saveToDb: document.getElementById("saveToDb"),
    statsIngestBtn: document.getElementById("statsIngestBtn"),
    statsErrorBanner: document.getElementById("statsErrorBanner"),
    statsNoticeBanner: document.getElementById("statsNoticeBanner"),
    statsRefreshBtn: document.getElementById("statsRefreshBtn"),
    minDurationInput: document.getElementById("minDurationInput"),
    maxDurationInput: document.getElementById("maxDurationInput"),
    clearDurationFilterBtn: document.getElementById("clearDurationFilterBtn"),
    filterAllBtn: document.getElementById("filterAllBtn"),
    filterOkBtn: document.getElementById("filterOkBtn"),
    filterErrBtn: document.getElementById("filterErrBtn"),
    countAll: document.getElementById("countAll"),
    countOk: document.getElementById("countOk"),
    countErr: document.getElementById("countErr"),
    errorBanner: document.getElementById("errorBanner"),
    statusNotice: document.getElementById("statusNotice"),
    summarySection: document.getElementById("summarySection"),
    sumDurationMain: document.getElementById("sumDurationMain"),
    sumDurationSub: document.getElementById("sumDurationSub"),
    sumLevelText: document.getElementById("sumLevelText"),
    sumScanMeta: document.getElementById("sumScanMeta"),
    sumOkCount: document.getElementById("sumOkCount"),
    sumFramesText: document.getElementById("sumFramesText"),
    anomalyCard: document.getElementById("anomalyCard"),
    sumErrCount: document.getElementById("sumErrCount"),
    sumErrHint: document.getElementById("sumErrHint"),
    emptyState: document.getElementById("emptyState"),
    groupOverviewContainer: document.getElementById("groupOverviewContainer"),
    detailPanel: document.getElementById("detailPanel"),
    detailHeadingText: document.getElementById("detailHeadingText"),
    clearGroupBtn: document.getElementById("clearGroupBtn"),
    sortStatus: document.getElementById("sortStatus"),
    detailTableContainer: document.getElementById("detailTableContainer"),
    dirDialog: document.getElementById("dirDialog"),
    dirRootsBtn: document.getElementById("dirRootsBtn"),
    dirUpBtn: document.getElementById("dirUpBtn"),
    dirCurrentPath: document.getElementById("dirCurrentPath"),
    dirError: document.getElementById("dirError"),
    dirList: document.getElementById("dirList"),
    dirConfirmBtn: document.getElementById("dirConfirmBtn"),
    deleteDialog: document.getElementById("deleteDialog"),
    deleteItemName: document.getElementById("deleteItemName"),
    deleteItemPath: document.getElementById("deleteItemPath"),
    deleteItemInfo: document.getElementById("deleteItemInfo"),
    deleteError: document.getElementById("deleteError"),
    deleteCancelBtn: document.getElementById("deleteCancelBtn"),
    deleteConfirmBtn: document.getElementById("deleteConfirmBtn"),
    videoDialog: document.getElementById("videoDialog"),
    videoTitle: document.getElementById("videoTitle"),
    videoPlayer: document.getElementById("videoPlayer"),
    videoImage: document.getElementById("videoImage"),
    videoStatus: document.getElementById("videoStatus")
  };

  let noticeTimer = null;
  let videoPlayToken = 0;

  // 初始化事件与默认配置
  async function init() {
    bindEvents();
    setupDialogLightDismissFallback(el.dirDialog);
    try {
      const resp = await fetch("/api/config");
      if (resp.ok) {
        const cfg = await resp.json();
        el.exitBtn.hidden = !cfg.canShutdown;
        if (cfg.defaultRoot) {
          state.paths = splitPaths(cfg.defaultRoot);
          renderPathTags();
          await runScan();
        }
      }
    } catch (_) {
      // Ignore transient config failures; the scan form remains available.
    }
  }

  function bindEvents() {
    el.exitBtn.addEventListener("click", () => {
      if (el.scanBtn.disabled) {
        showNotice("当前仍在扫描，请等待扫描完成后再安全退出。");
        return;
      }
      el.shutdownError.hidden = true;
      el.shutdownError.textContent = "";
      el.shutdownDialog.showModal();
    });

    el.shutdownConfirmBtn.addEventListener("click", requestSafeShutdown);

    el.scanForm.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      addPendingPath();
      await runScan();
    });

    el.groupOverviewContainer.addEventListener("click", (evt) => {
      const groupButton = evt.target.closest("[data-group-index]");
      if (!groupButton) return;
      const index = Number(groupButton.dataset.groupIndex);
      state.selectedGroupIndex = state.selectedGroupIndex === index ? null : index;
      renderResults();
    });

    el.clearGroupBtn.addEventListener("click", () => {
      state.selectedGroupIndex = null;
      renderResults();
    });

    for (const input of [el.minDurationInput, el.maxDurationInput]) {
      input.addEventListener("input", () => {
        state.durationMinSeconds = el.minDurationInput.value;
        state.durationMaxSeconds = el.maxDurationInput.value;
        renderResults();
      });
    }

    el.clearDurationFilterBtn.addEventListener("click", () => {
      state.filterMode = "all";
      state.detailDurationSort = "";
      state.durationMinSeconds = "";
      state.durationMaxSeconds = "";
      el.minDurationInput.value = "";
      el.maxDurationInput.value = "";
      for (const b of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
        b.classList.toggle("is-active", b.dataset.filter === "all");
      }
      renderResults();
    });

    for (const btn of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
      btn.addEventListener("click", () => {
        state.filterMode = btn.dataset.filter;
        for (const b of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
          b.classList.toggle("is-active", b === btn);
        }
        renderResults();
      });
    }

    el.addPathBtn.addEventListener("click", addPendingPath);
    el.pathTags.addEventListener("click", (evt) => {
      const removeBtn = evt.target.closest("[data-remove-path]");
      if (!removeBtn) return;
      state.paths.splice(Number(removeBtn.dataset.removePath), 1);
      renderPathTags();
    });
    el.pathInput.addEventListener("keydown", (evt) => {
      if (evt.key === "Enter") {
        evt.preventDefault();
        addPendingPath();
      }
    });

    el.browseBtn.addEventListener("click", async () => {
      state.dirBrowsePurpose = "scan";
      el.dirConfirmBtn.textContent = "选择当前目录并统计";
      el.dirDialog.showModal();
      const startPath = el.pathInput.value.trim() || state.paths[state.paths.length - 1] || "";
      await loadDirectory(startPath, true);
    });

    el.dirDialog.addEventListener("close", () => {
      el.dirDialog.returnValue = "";
      state.dirBrowsePurpose = "scan";
      el.dirConfirmBtn.textContent = "选择当前目录并统计";
    });

    el.dirRootsBtn.addEventListener("click", () => loadDirectory("", false));
    el.dirUpBtn.addEventListener("click", () => loadDirectory(state.dirBrowseParent, false));

    el.dirConfirmBtn.addEventListener("click", async () => {
      if (!state.dirBrowseCurrent) return;
      const selectedPath = state.dirBrowseCurrent;
      const purpose = state.dirBrowsePurpose;
      state.dirBrowsePurpose = "scan";
      el.dirConfirmBtn.textContent = "选择当前目录并统计";
      el.dirDialog.close("confirm");
      if (purpose === "stats_ingest") {
        await runDirectIngest(selectedPath);
      } else {
        addPath(selectedPath);
      }
    });

    el.statsIngestBtn.addEventListener("click", async () => {
      state.dirBrowsePurpose = "stats_ingest";
      el.dirConfirmBtn.textContent = "扫描此目录并入库";
      el.dirDialog.showModal();
      const startPath = state.paths[state.paths.length - 1] || "";
      await loadDirectory(startPath, true);
    });

    el.deleteDialog.addEventListener("close", () => {
      el.deleteDialog.returnValue = "";
      el.deleteError.hidden = true;
      el.deleteError.textContent = "";
      el.deleteConfirmBtn.disabled = false;
      el.deleteConfirmBtn.textContent = "确认永久删除";
      state.pendingDelete = null;
    });

    el.deleteConfirmBtn.addEventListener("click", handleConfirmDelete);

    el.videoDialog.addEventListener("close", () => {
      videoPlayToken++;
      stopVideoElements();
      el.videoStatus.textContent = "";
    });
  }

  // 不支持 closedby="any" 的浏览器降级轻关闭支持
  function setupDialogLightDismissFallback(dialog) {
    if ("closedBy" in HTMLDialogElement.prototype) return;
    const isOutside = (evt) => {
      const rect = dialog.getBoundingClientRect();
      return evt.clientX < rect.left || evt.clientX > rect.right || evt.clientY < rect.top || evt.clientY > rect.bottom;
    };
    let pressedOutside = false;
    dialog.addEventListener("pointerdown", (evt) => {
      pressedOutside = isOutside(evt);
    });
    dialog.addEventListener("pointerup", (evt) => {
      if (pressedOutside && isOutside(evt)) {
        dialog.close();
      }
    });
  }

  function showError(msg) {
    el.errorBanner.textContent = msg;
    el.errorBanner.hidden = !msg;
  }

  function showNotice(msg) {
    if (noticeTimer) {
      clearTimeout(noticeTimer);
      noticeTimer = null;
    }
    el.statusNotice.textContent = msg;
    el.statusNotice.hidden = !msg;
    if (msg) {
      noticeTimer = setTimeout(() => {
        el.statusNotice.hidden = true;
      }, 4500);
    }
  }

  function splitPaths(raw) {
    return String(raw || "").split(/[;；\r\n]+/).map((p) => p.trim().replace(/^["'`]|["'`]$/g, "")).filter(Boolean);
  }

  function addPath(path) {
    const normalized = String(path || "").trim().replace(/^["'`]|["'`]$/g, "");
    if (!normalized) return;
    if (state.paths.some((p) => p.toLowerCase() === normalized.toLowerCase())) {
      showNotice("该目录已添加。");
      return;
    }
    state.paths.push(normalized);
    renderPathTags();
    el.pathInput.value = "";
  }

  function addPendingPath() {
    const pending = splitPaths(el.pathInput.value);
    if (!pending.length) return;
    pending.forEach(addPath);
    el.pathInput.value = "";
  }

  function renderPathTags() {
    el.pathTags.replaceChildren();
    state.paths.forEach((path, index) => {
      const tag = document.createElement("span");
      tag.className = "path-tag";
      const label = document.createElement("span");
      label.className = "path-tag-label";
      label.textContent = path;
      label.title = path;
      const remove = document.createElement("button");
      remove.type = "button";
      remove.className = "path-tag-remove";
      remove.dataset.removePath = String(index);
      remove.setAttribute("aria-label", `删除目录 ${path}`);
      remove.textContent = "×";
      tag.append(label, remove);
      el.pathTags.appendChild(tag);
    });
  }

  async function runScan() {
    const path = state.paths.join(";");
    if (!state.paths.length) {
      showError("请先添加至少一个目录路径。");
      return;
    }

    showError("");
    showNotice("");
    el.scanBtn.disabled = true;
    el.scanBtn.textContent = "扫描中...";
    el.browseBtn.disabled = true;

    try {
      const resp = await fetch("/api/scan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          path,
          autoIncludeFail: el.autoIncludeFail.checked,
          saveToDb: el.saveToDb.checked
        })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `请求失败 (${resp.status})`);
      }

      state.scanResult = data;
      state.filterMode = "all";
      state.detailDurationSort = "";
      state.overviewDurationSort = "";
      state.durationMinSeconds = "";
      state.durationMaxSeconds = "";
      state.selectedGroupIndex = null;
      el.minDurationInput.value = "";
      el.maxDurationInput.value = "";

      for (const b of [el.filterAllBtn, el.filterOkBtn, el.filterErrBtn]) {
        b.classList.toggle("is-active", b.dataset.filter === "all");
      }

      renderResults();
      const scheduleNotice = [];
      const cacheHits = (data.groups || []).reduce((total, group) =>
        total + (group.items || []).filter((item) => item.cacheHit).length, 0);
      if (cacheHits > 0) scheduleNotice.push("MCAP 缓存命中 " + cacheHits + " 条");
      if (data.ingestSummary) {
        const summary = data.ingestSummary;
        scheduleNotice.push(`入库 ${summary.totalScanned} 条（新增 ${summary.insertedCount} / 更新 ${summary.updatedCount}）`);
      } else if (!el.saveToDb.checked) {
        scheduleNotice.push("本次扫描未同步入库");
      }
      if (data.scheduleInfo) scheduleNotice.push(data.scheduleInfo);
      if (Number(data.scheduleUncoveredCount) > 0) {
        scheduleNotice.push(`有 ${data.scheduleUncoveredCount} 条数据未命中排班时段，已回退目录人员后缀或标记为未分配`);
      }
      showNotice(scheduleNotice.join("；"));
    } catch (err) {
      showError(err.message || "扫描失败");
    } finally {
      el.scanBtn.disabled = false;
      el.scanBtn.textContent = "开始统计";
      el.browseBtn.disabled = false;
    }
  }

  async function runDirectIngest(targetPath) {
    el.statsErrorBanner.hidden = true;
    el.statsErrorBanner.textContent = "";
    el.statsNoticeBanner.textContent = `正在扫描并入库：${targetPath}`;
    el.statsNoticeBanner.hidden = false;
    el.statsIngestBtn.disabled = true;
    try {
      const resp = await fetch("/api/scan", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path: targetPath, saveToDb: true, autoIncludeFail: true })
      });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data.error || `扫描入库失败 (${resp.status})`);

      const summary = data.ingestSummary;
      if (summary) {
        el.statsNoticeBanner.textContent =
          `入库完成：共 ${summary.totalScanned} 条（新增 ${summary.insertedCount} / 更新 ${summary.updatedCount} / 缓存命中 ${summary.cacheHitCount}）· ${data.scheduleInfo || summary.scheduleSource || ""}`;
      } else {
        el.statsNoticeBanner.textContent = "扫描入库完成。";
      }
      el.statsRefreshBtn.click();
    } catch (error) {
      el.statsErrorBanner.textContent = error.message || "扫描入库失败";
      el.statsErrorBanner.hidden = false;
      el.statsNoticeBanner.hidden = true;
    } finally {
      el.statsIngestBtn.disabled = false;
    }
  }

  function evalItemMetric(item) {
    if (item.status !== "ok" && item.status !== "multi_fin") {
      return { isHealthy: false, hasTopic: false, durationNs: 0, frameCount: 0 };
    }
    const topics = item.videoTopics || [];
    const matched = topics.find((topic) => topic.topic === item.primaryTopic)
      || topics.find((topic) => {
        const name = topic.topic.toLowerCase();
        return name.includes("/cam_head_f/") && name.includes("/video");
      }) || topics.find((topic) => topic.topic.toLowerCase().includes("/video"))
        || topics.find((topic) => topic.topic.toLowerCase().includes("video"))
        || topics[0];
    if (!matched) {
      return { isHealthy: false, hasTopic: false, durationNs: 0, frameCount: 0 };
    }
    return {
      isHealthy: item.status === "ok",
      hasTopic: true,
      durationNs: matched.durationNs || 0,
      frameCount: matched.frameCount || 0
    };
  }

  function isItemAnomaly(item) {
    return item.status !== "ok";
  }

  function renderResults() {
    const res = state.scanResult;
    if (!res) return;

    el.summarySection.hidden = false;
    el.emptyState.hidden = true;
    el.groupOverviewContainer.replaceChildren();
    el.detailPanel.hidden = false;
    el.detailTableContainer.replaceChildren();

    let totalItems = 0;
    let totalOk = 0;
    let totalErr = 0;
    let totalDurationNs = 0;
    let totalFrames = 0;

    const groups = res.groups || [];
    const groupMetrics = groups.map((group, groupIndex) => {
      let durationNs = 0;
      let frames = 0;
      let okCount = 0;
      let errCount = 0;
      const evaluated = (group.items || []).map((item) => {
        const metric = evalItemMetric(item);
        const anomaly = isItemAnomaly(item);
        if (metric.hasTopic) {
          durationNs += metric.durationNs;
          frames += metric.frameCount;
        }
        if (anomaly) errCount++;
        else okCount++;
        return { item, metric, anomaly, groupIndex, groupName: group.name };
      });

      totalItems += evaluated.length;
      totalOk += okCount;
      totalErr += errCount;
      totalDurationNs += durationNs;
      totalFrames += frames;

      return {
        groupIndex,
        group,
        durationNs,
        frames,
        okCount,
        errCount,
        evaluated
      };
    });

    el.sumDurationMain.textContent = formatHMS(totalDurationNs);
    const totalSec = totalDurationNs / 1e9;
    el.sumDurationSub.textContent = `${(totalSec / 60).toFixed(1)} 分 · ${Math.round(totalSec)} 秒`;
    el.sumLevelText.textContent = `${LEVEL_LABELS[res.level] || res.level} · ${groups.length} 组`;
    const modeLabel = res.workers <= 1 ? "顺序" : `并发 ${res.workers}`;
    el.sumScanMeta.textContent = `${res.elapsedMs} ms · ${modeLabel}`;
    el.sumOkCount.textContent = `${totalOk} / ${totalItems}`;
    el.sumFramesText.textContent = `${totalFrames.toLocaleString()} 帧`;
    el.sumErrCount.textContent = String(totalErr);
    el.sumErrHint.textContent = totalErr > 0 ? "点明细“异常”筛选" : "全部正常";
    el.anomalyCard.classList.toggle("has-anomaly", totalErr > 0);

    if ((res.level === "root" || res.level === "multi") && groupMetrics.length > 0) {
      el.groupOverviewContainer.appendChild(buildGroupOverview(groupMetrics));
    }

    const minSeconds = parseDurationBound(state.durationMinSeconds);
    const maxSeconds = parseDurationBound(state.durationMaxSeconds);
    const allEntries = groupMetrics
      .filter((groupMetric) => state.selectedGroupIndex === null || groupMetric.groupIndex === state.selectedGroupIndex)
      .flatMap((groupMetric) => groupMetric.evaluated);

    const detailOkCount = allEntries.filter((entry) => !entry.anomaly).length;
    const detailErrCount = allEntries.length - detailOkCount;
    el.countAll.textContent = String(allEntries.length);
    el.countOk.textContent = String(detailOkCount);
    el.countErr.textContent = String(detailErrCount);

    if (state.selectedGroupIndex !== null) {
      const selectedGroup = groups[state.selectedGroupIndex];
      el.detailHeadingText.textContent = selectedGroup ? `分组明细：${selectedGroup.name}` : "分组明细";
      el.clearGroupBtn.hidden = false;
    } else {
      el.detailHeadingText.textContent = "数据明细";
      el.clearGroupBtn.hidden = true;
    }

    const filteredEntries = allEntries.filter((entry) => {
      if (state.filterMode === "ok" && entry.anomaly) return false;
      if (state.filterMode === "error" && !entry.anomaly) return false;

      if (minSeconds !== null || maxSeconds !== null) {
        if (!entry.metric.hasTopic) return false;
        const seconds = entry.metric.durationNs / 1e9;
        if (minSeconds !== null && seconds < minSeconds) return false;
        if (maxSeconds !== null && seconds > maxSeconds) return false;
      }
      return true;
    });
    const orderedEntries = sortByDuration(
      filteredEntries,
      (entry) => (entry.metric.hasTopic ? entry.metric.durationNs : -1),
      state.detailDurationSort
    );

    if (orderedEntries.length === 0) {
      const note = document.createElement("p");
      note.className = "results-empty-note";
      note.textContent = "当前筛选条件下无匹配数据。";
      el.detailTableContainer.appendChild(note);
      return;
    }

    el.detailTableContainer.appendChild(buildResultsTable(orderedEntries));
  }

  function sortByDuration(entries, getDuration, direction) {
    if (direction !== "ascending" && direction !== "descending") return entries;
    const factor = direction === "ascending" ? 1 : -1;
    return [...entries].sort((left, right) => {
      const leftDuration = getDuration(left);
      const rightDuration = getDuration(right);
      if (leftDuration === rightDuration) return 0;
      const comparison = leftDuration > rightDuration ? 1 : -1;
      return factor * comparison;
    });
  }

  function parseDurationBound(value) {
    const normalized = String(value ?? "").trim();
    if (!normalized) return null;
    const parsed = Number(normalized);
    return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
  }

  function createTableCell(row, label, className = "") {
    const cell = document.createElement("td");
    cell.dataset.label = label;
    if (className) cell.className = className;
    row.appendChild(cell);
    return cell;
  }

  function createPlainHeaderCell(label, className = "") {
    const th = document.createElement("th");
    th.scope = "col";
    if (className) th.className = className;
    th.textContent = label;
    return th;
  }

  function createSortableHeaderCell(label, className, tableId, sortDirection) {
    const th = document.createElement("th");
    th.scope = "col";
    if (className) th.className = className;
    th.dataset.type = "number";
    if (sortDirection === "ascending" || sortDirection === "descending") {
      th.setAttribute("aria-sort", sortDirection);
    }

    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "sort-btn";
    btn.setAttribute("commandfor", tableId);
    btn.setAttribute("command", "--sort");
    btn.setAttribute("aria-description", "可排序");
    btn.textContent = label;

    const icon = document.createElement("span");
    icon.className = "sort-indicator";
    icon.setAttribute("aria-hidden", "true");
    btn.appendChild(icon);

    th.appendChild(btn);
    return th;
  }

  function attachTableSortBehavior(table, sortStateKey) {
    table.addEventListener("command", (evt) => {
      if (evt.command === "--sort" && evt.source) {
        sortTableByButton(table, evt.source, sortStateKey);
      }
    });
    // 仅在不支持 Invoker Commands 的浏览器中注册降级 click 监听，避免排序执行两次
    if (!("commandForElement" in HTMLButtonElement.prototype)) {
      for (const btn of table.tHead.querySelectorAll('button[command="--sort"]')) {
        btn.addEventListener("click", () => sortTableByButton(table, btn, sortStateKey));
      }
    }
  }

  function sortTableByButton(table, button, sortStateKey) {
    const th = button.closest("th");
    const tbody = table.tBodies[0];
    if (!th || !tbody) return;

    const direction = th.getAttribute("aria-sort") === "ascending" ? "descending" : "ascending";
    state[sortStateKey] = direction;

    for (const header of table.tHead.rows[0].cells) {
      header.removeAttribute("aria-sort");
    }
    th.setAttribute("aria-sort", direction);

    const colIdx = th.cellIndex;
    const isNum = th.dataset.type === "number";
    const factor = direction === "ascending" ? 1 : -1;
    const keyed = [...tbody.rows].map((row) => {
      const cell = row.cells[colIdx];
      const raw = cell.dataset.value ?? cell.textContent.trim();
      return { row, val: isNum ? Number(raw) : raw };
    });
    keyed.sort((a, b) => {
      if (isNum) {
        if (a.val === b.val) return 0;
        return factor * (a.val > b.val ? 1 : -1);
      }
      return factor * collator.compare(a.val, b.val);
    });
    const orderedRows = keyed.map((entry) => entry.row);

    const applyOrder = () => {
      const move = Object.hasOwn(Element.prototype, "moveBefore")
        ? (node) => tbody.moveBefore(node, null)
        : (node) => tbody.append(node);
      for (const row of orderedRows) move(row);
    };

    if (orderedRows.length <= 200 && table.startViewTransition) {
      table.startViewTransition(applyOrder);
    } else {
      applyOrder();
    }

    if (document.activeElement !== button) {
      button.focus({ preventScroll: true });
    }
    const colLabel = button.textContent.trim();
    const dirLabel = direction === "ascending" ? "升序" : "降序";
    el.sortStatus.textContent = `已按${colLabel}${dirLabel}排列，共 ${orderedRows.length} 行`;
  }

  function buildGroupOverview(groupMetrics) {
    const section = document.createElement("section");
    section.className = "group-overview";
    section.setAttribute("aria-label", "分组累计时长");

    const heading = document.createElement("div");
    heading.className = "results-section-heading";
    heading.textContent = "分组汇总";
    section.appendChild(heading);

    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper overview-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-labelledby", "overviewCaption");

    const table = document.createElement("table");
    table.id = "overviewTable";
    table.className = "result-table overview-table";

    const caption = document.createElement("caption");
    caption.id = "overviewCaption";
    caption.className = "visually-hidden";
    caption.textContent = "分组汇总表";
    table.appendChild(caption);

    const thead = document.createElement("thead");
    const headRow = document.createElement("tr");
    headRow.append(
      createPlainHeaderCell("分组", "overview-name"),
      createSortableHeaderCell("累计时长", "overview-duration", "overviewTable", state.overviewDurationSort),
      createPlainHeaderCell("总大小", "overview-size"),
      createPlainHeaderCell("正常 / 总数", "overview-count"),
      createPlainHeaderCell("异常", "overview-error")
    );
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    const orderedGroups = sortByDuration(groupMetrics, (entry) => entry.durationNs, state.overviewDurationSort);
    for (const entry of orderedGroups) {
      const row = document.createElement("tr");
      const nameCell = createTableCell(row, "分组", "mono single-line");
      const groupButton = document.createElement("button");
      groupButton.type = "button";
      groupButton.className = "group-select-btn";
      groupButton.dataset.groupIndex = String(entry.groupIndex);
      groupButton.setAttribute("aria-pressed", String(state.selectedGroupIndex === entry.groupIndex));
      groupButton.textContent = entry.group.name;
      groupButton.title = `点击查看 ${entry.group.name} 的明细`;
      nameCell.appendChild(groupButton);
      row.classList.toggle("is-selected-group", state.selectedGroupIndex === entry.groupIndex);

      const durationCell = createTableCell(row, "累计时长", "tabular mono duration-cell");
      durationCell.dataset.value = String(entry.durationNs);
      durationCell.textContent = formatHMS(entry.durationNs);

      const sizeCell = createTableCell(row, "总大小", "tabular count-cell");
      const totalSize = (entry.group.items || []).reduce((sum, item) => sum + (Number(item.fileSize) || 0), 0);
      sizeCell.textContent = totalSize > 0 ? formatBytes(totalSize) : "-";

      const countCell = createTableCell(row, "正常 / 总数", "tabular count-cell");
      countCell.textContent = `${entry.okCount} / ${(entry.group.items || []).length}`;

      const errorCell = createTableCell(row, "异常", "tabular count-cell");
      errorCell.textContent = String(entry.errCount);
      if (entry.errCount > 0) errorCell.classList.add("text-error");

      tbody.appendChild(row);
    }
    table.appendChild(tbody);
    attachTableSortBehavior(table, "overviewDurationSort");
    wrapper.appendChild(table);
    section.appendChild(wrapper);
    return section;
  }

  function buildResultsTable(entries) {
    const wrapper = document.createElement("div");
    wrapper.className = "table-wrapper result-table-wrapper";
    wrapper.tabIndex = 0;
    wrapper.setAttribute("role", "region");
    wrapper.setAttribute("aria-labelledby", "detailCaption");

    const table = document.createElement("table");
    table.id = "detailTable";
    table.className = "result-table detail-table";

    const caption = document.createElement("caption");
    caption.id = "detailCaption";
    caption.className = "visually-hidden";
    caption.textContent = "MCAP 数据明细";
    table.appendChild(caption);

    const thead = document.createElement("thead");
    const headRow = document.createElement("tr");
    headRow.append(
      createPlainHeaderCell("分组", "col-group"),
      createPlainHeaderCell("数据目录", "col-name"),
      createPlainHeaderCell("状态", "col-status"),
      createSortableHeaderCell("时长", "col-dur", "detailTable", state.detailDurationSort),
      createPlainHeaderCell("帧数", "col-frames"),
      createPlainHeaderCell("大小", "col-size"),
      createPlainHeaderCell("Topic / 文件说明", "col-note"),
      createPlainHeaderCell("操作", "col-actions")
    );
    thead.appendChild(headRow);
    table.appendChild(thead);

    const tbody = document.createElement("tbody");
    for (const entry of entries) {
      const { item, metric, groupIndex, groupName } = entry;
      const row = document.createElement("tr");
      row.className = "result-row";

      const groupCell = createTableCell(row, "分组", "mono single-line");
      groupCell.textContent = groupName || "-";
      groupCell.title = groupName || "";

      const nameCell = createTableCell(row, "数据目录", "mono");
      const nameText = document.createElement("span");
      nameText.className = "single-line result-item-name";
      nameText.textContent = item.name;
      nameText.title = item.path;
      nameCell.appendChild(nameText);

      const statusCell = createTableCell(row, "状态");
      const badge = document.createElement("span");
      let statusKey = item.status;
      let statusText = STATUS_LABELS[item.status] || item.status;
      badge.className = `status-badge status-${statusKey}`;
      badge.textContent = statusText;
      statusCell.appendChild(badge);

      const durationCell = createTableCell(row, "时长", "tabular mono duration-cell");
      durationCell.dataset.value = String(metric.hasTopic ? metric.durationNs : -1);
      durationCell.textContent = metric.hasTopic ? `${(metric.durationNs / 1e9).toFixed(1)}s` : "-";

      const framesCell = createTableCell(row, "帧数", "tabular count-cell");
      framesCell.textContent = metric.hasTopic ? metric.frameCount.toLocaleString() : "-";

      const sizeCell = createTableCell(row, "大小", "tabular count-cell");
      sizeCell.textContent = item.fileSize > 0 ? formatBytes(item.fileSize) : "-";

      const noteCell = createTableCell(row, "Topic / 文件说明", "topic-note-cell");
      const topics = item.videoTopics || [];
      const topicSummary = topics.map((topic) => {
        const seconds = (topic.durationNs || 0) / 1e9;
        return `${topic.topic} ${seconds.toFixed(1)}s / ${(topic.frameCount || 0).toLocaleString()}帧`;
      }).join("；");
      const noteText = item.errorMessage || (item.finFiles && item.finFiles.join(", ")) || "-";

      const topicLine = document.createElement("span");
      topicLine.className = "single-line topic-line";
      topicLine.textContent = topicSummary || "-";
      topicLine.title = topicSummary;
      noteCell.appendChild(topicLine);

      const operateText = item.operateTime || "操作时间未知";
      const operatorText = item.operatorCode || "未分配";
      const assignmentLine = document.createElement("span");
      assignmentLine.className = "single-line file-line";
      assignmentLine.textContent = `${operateText} · 人员 ${operatorText}${item.scheduleUncovered ? " · 排班未覆盖" : ""}`;
      assignmentLine.title = item.scheduleWarning || `${item.operatorSource || "unassigned"} · ${item.matchedScheduleRule || ""}`;
      noteCell.appendChild(assignmentLine);

      const topicActions = document.createElement("div");
      topicActions.className = "topic-play-actions";
      for (const topic of topics) {
        if (!isPlayableTopic(topic.topic)) continue;
        const playButton = document.createElement("button");
        playButton.type = "button";
        playButton.className = "topic-play-btn";
        playButton.textContent = `▶ ${shortTopicName(topic.topic)}`;
        playButton.title = `播放 ${topic.topic}`;
        playButton.addEventListener("click", () => playItemTopic(item, topic.topic));
        topicActions.appendChild(playButton);
      }
      if (topicActions.childElementCount > 0) noteCell.appendChild(topicActions);

      const fileLine = document.createElement("span");
      fileLine.className = "single-line file-line";
      fileLine.textContent = noteText;
      fileLine.title = noteText;
      noteCell.appendChild(fileLine);

      const actionsCell = createTableCell(row, "操作");
      const actions = document.createElement("div");
      actions.className = "row-actions";

      const openButton = document.createElement("button");
      openButton.type = "button";
      openButton.className = "action-btn";
      openButton.textContent = "打开";
      openButton.title = "打开数据目录";
      openButton.addEventListener("click", () => openItemFolder(item, openButton));

      const deleteButton = document.createElement("button");
      deleteButton.type = "button";
      deleteButton.className = "action-btn action-btn-danger";
      deleteButton.textContent = "删除";
      deleteButton.title = "永久删除数据目录";
      deleteButton.addEventListener("click", () => requestDeleteItem(groupIndex, item));

      actions.append(openButton, deleteButton);
      actionsCell.appendChild(actions);
      tbody.appendChild(row);
    }

    table.appendChild(tbody);
    attachTableSortBehavior(table, "detailDurationSort");
    wrapper.appendChild(table);
    return wrapper;
  }

  function isPlayableTopic(topic) {
    return !String(topic || "").toLowerCase().includes("image_rect_raw");
  }

  function shortTopicName(topic) {
    const lower = topic.toLowerCase();
    if (lower === "/cam_head_f/stereo_color_l/video" || lower.includes("stereo_color_l") || lower.includes("left_color") || lower.includes("left_eye")) return "左眼";
    if (lower === "/cam_head_f/stereo_color_r/video" || lower.includes("stereo_color_r") || lower.includes("right_color") || lower.includes("right_eye")) return "右眼";
    if (lower === "/cam_arm_l/color/video" || lower.includes("cam_arm_l") || lower.includes("left_arm")) return "左手";
    if (lower === "/cam_arm_r/color/video" || lower.includes("cam_arm_r") || lower.includes("right_arm")) return "右手";
    if (lower.includes("head")) return "头部";
    return topic.split("/").filter(Boolean).slice(-2).join("/");
  }

  async function requestSafeShutdown() {
    if (state.shutdownInProgress) return;
    if (el.scanBtn.disabled) {
      el.shutdownDialog.close();
      showNotice("当前仍在扫描，请等待扫描完成后再安全退出。");
      return;
    }

    state.shutdownInProgress = true;
    el.shutdownConfirmBtn.disabled = true;
    el.shutdownConfirmBtn.textContent = "正在安全退出…";
    el.shutdownError.hidden = true;
    el.shutdownError.textContent = "";

    // 先释放正在播放的视频请求，避免退出时仍有媒体连接占用服务。
    if (el.videoDialog.open) {
      el.videoDialog.close();
    } else {
      stopVideoElements();
    }

    try {
      const resp = await fetch("/api/shutdown", {
        method: "POST",
        headers: { "Accept": "application/json" },
        cache: "no-store"
      });
      const data = await resp.json().catch(() => ({}));
      if (!resp.ok) {
        throw new Error(data.error || `安全退出失败 (${resp.status})`);
      }

      el.shutdownDialog.close();
      el.shutdownOverlay.hidden = false;
      document.body.classList.add("is-shutdown");
    } catch (err) {
      state.shutdownInProgress = false;
      el.shutdownConfirmBtn.disabled = false;
      el.shutdownConfirmBtn.textContent = "安全退出";
      el.shutdownError.textContent = err.message || "安全退出失败，请检查本机服务状态。";
      el.shutdownError.hidden = false;
    }
  }

  function stopVideoElements() {
    el.videoImage.onload = null;
    el.videoImage.onerror = null;
    el.videoImage.removeAttribute("src");
    el.videoImage.hidden = true;

    el.videoPlayer.onloadeddata = null;
    el.videoPlayer.onplaying = null;
    el.videoPlayer.onerror = null;
    el.videoPlayer.pause();
    el.videoPlayer.removeAttribute("src");
    el.videoPlayer.load();
    el.videoPlayer.hidden = true;
  }

  async function playItemTopic(item, topic) {
    const finFiles = Array.isArray(item.finFiles) ? item.finFiles : [];
    if (finFiles.length === 0) {
      showError("该目录没有可播放的 FIN.mcap 文件。");
      return;
    }
    const fileName = finFiles.find((name) => name === "FIN.mcap") || finFiles[0];
    const filePath = item.filePath || (item.path.replace(/[\\/]+$/, "") + (item.path.includes("\\") ? "\\" : "/") + fileName);
    const baseQuery = `file=${encodeURIComponent(filePath)}&topic=${encodeURIComponent(topic)}`;

    const token = ++videoPlayToken;
    stopVideoElements();
    el.videoTitle.textContent = `${shortTopicName(topic)} · ${item.name}`;
    el.videoStatus.textContent = "正在探测 MCAP 视频格式…";
    if (!el.videoDialog.open) {
      el.videoDialog.showModal();
    }

    try {
      const resp = await fetch(`/api/video/probe?${baseQuery}`);
      const data = await resp.json().catch(() => ({}));
      if (token !== videoPlayToken) return;
      if (!resp.ok) {
        el.videoStatus.textContent = data.error || `视频探测失败 (${resp.status})`;
        return;
      }

      if (data.mode === "mp4") {
        const canPlayH265 = Boolean(
          el.videoPlayer.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
          el.videoPlayer.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
        );
        let useTranscode = data.codec === "h265" && !canPlayH265 && Boolean(data.ffmpegAvailable);
        let retriedTranscode = useTranscode;

        const startMP4 = () => {
          const playUrl = useTranscode
            ? `/api/video/play?${baseQuery}&transcode=h264`
            : `/api/video/play?${baseQuery}`;
          el.videoImage.hidden = true;
          el.videoPlayer.hidden = false;
          el.videoStatus.textContent = useTranscode
            ? "浏览器不支持原生 H.265，正在转码为 H.264 播放…"
            : `正在加载 ${String(data.codec || "MP4").toUpperCase()} 视频…`;
          el.videoPlayer.onloadeddata = () => {
            if (token !== videoPlayToken) return;
            el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "mp4").toUpperCase()})`;
          };
          el.videoPlayer.onplaying = () => {
            if (token !== videoPlayToken) return;
            el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "mp4").toUpperCase()})`;
          };
          el.videoPlayer.onerror = () => {
            if (token !== videoPlayToken) return;
            if (data.codec === "h265" && !retriedTranscode && data.ffmpegAvailable) {
              retriedTranscode = true;
              useTranscode = true;
              startMP4();
              return;
            }
            el.videoStatus.textContent = data.codec === "h265" && !data.ffmpegAvailable
              ? "当前浏览器不支持 H.265/HEVC 硬解，且本机未检测到 ffmpeg 转码。"
              : `视频播放失败（schema: ${data.schema || "未知"}, codec: ${data.codec || "未知"}）。`;
          };
          el.videoPlayer.src = playUrl;
          el.videoPlayer.play().catch(() => {});
        };

        startMP4();
        return;
      }

      el.videoPlayer.hidden = true;
      el.videoImage.hidden = false;
      el.videoStatus.textContent = "正在读取 MCAP 图像流…";
      el.videoImage.onload = () => {
        if (token !== videoPlayToken) return;
        el.videoStatus.textContent = `正在播放：${topic} (${String(data.codec || "image").toUpperCase()})`;
      };
      el.videoImage.onerror = () => {
        if (token !== videoPlayToken) return;
        el.videoStatus.textContent = `图像流读取失败（schema: ${data.schema || "未知"}, encoding: ${data.encoding || "未知"}）。`;
      };
      el.videoImage.src = `/api/video/play?${baseQuery}`;
    } catch (err) {
      if (token !== videoPlayToken) return;
      el.videoStatus.textContent = err.message || "视频探测请求失败";
    }
  }

  window.addEventListener("mcap:play-episode", (event) => {
    const detail = event.detail || {};
    const filePath = String(detail.filePath || "");
    if (!filePath) return;
    void playItemTopic({
      name: String(detail.name || "MCAP"),
      path: filePath.replace(/[\\/][^\\/]+$/, ""),
      filePath,
      finFiles: [filePath.split(/[\\/]/).pop()]
    }, String(detail.topic || "/cam_arm_l/color/video"));
  });

  async function openItemFolder(item, triggerBtn) {
    showError("");
    const origText = triggerBtn.textContent;
    triggerBtn.disabled = true;
    try {
      const resp = await fetch("/api/fs/open", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path: item.path })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || "打开文件夹失败");
      }
      showNotice(`已打开文件夹：${item.name}`);
    } catch (err) {
      showError(err.message || "打开文件夹失败");
    } finally {
      triggerBtn.disabled = false;
      triggerBtn.textContent = origText;
    }
  }

  function requestDeleteItem(groupIndex, item) {
    if (!state.scanResult) return;
    state.pendingDelete = {
      groupIndex,
      path: item.path,
      name: item.name
    };
    el.deleteItemName.textContent = item.name;
    el.deleteItemPath.textContent = item.path;
    const sizeText = item.fileSize > 0 ? formatBytes(item.fileSize) : "无 FIN 文件";
    const statusText = STATUS_LABELS[item.status] || item.status;
    el.deleteItemInfo.textContent = `${statusText} · ${sizeText}`;
    el.deleteError.hidden = true;
    el.deleteError.textContent = "";
    el.deleteConfirmBtn.disabled = false;
    el.deleteConfirmBtn.textContent = "确认永久删除";
    el.deleteDialog.showModal();
  }

  async function handleConfirmDelete() {
    if (!state.pendingDelete || !state.scanResult) return;
    const { groupIndex, path, name } = state.pendingDelete;

    el.deleteError.hidden = true;
    el.deleteConfirmBtn.disabled = true;
    el.deleteConfirmBtn.textContent = "删除中...";

    try {
      const resp = await fetch("/api/fs/delete", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          path,
          rootPath: state.scanResult.groups[groupIndex]?.rootPath || state.scanResult.rootPath,
          level: state.scanResult.groups[groupIndex]?.level || state.scanResult.level
        })
      });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error || `删除失败 (${resp.status})`);
      }

      const group = state.scanResult.groups[groupIndex];
      if (group && Array.isArray(group.items)) {
        group.items = group.items.filter((it) => it.path !== path);
        if (group.items.length === 0) {
          group.isEmpty = true;
        }
      }
      el.deleteDialog.close("deleted");
      renderResults();
      showNotice(`已从磁盘永久删除：${name}`);
    } catch (err) {
      el.deleteError.textContent = err.message || "删除失败";
      el.deleteError.hidden = false;
      el.deleteConfirmBtn.disabled = false;
      el.deleteConfirmBtn.textContent = "确认永久删除";
    }
  }

  async function loadDirectory(targetPath, fallbackToRootOnError) {
    el.dirError.hidden = true;
    try {
      const url = `/api/fs/list?path=${encodeURIComponent(targetPath || "")}`;
      const resp = await fetch(url);
      const data = await resp.json();
      if (!resp.ok) {
        if (fallbackToRootOnError && targetPath) {
          await loadDirectory("", false);
          return;
        }
        throw new Error(data.error || "读取目录失败");
      }

      state.dirBrowseCurrent = data.currentPath || "";
      state.dirBrowseParent = data.parentPath || "";
      state.dirBrowseIsRoot = Boolean(data.isRootList);

      el.dirCurrentPath.textContent = data.isRootList ? "盘符 / 根入口" : data.currentPath;
      el.dirUpBtn.disabled = Boolean(data.isRootList);
      el.dirConfirmBtn.disabled = Boolean(data.isRootList || !data.currentPath);

      renderDirList(data.entries || []);
    } catch (err) {
      el.dirError.textContent = err.message || "目录读取失败";
      el.dirError.hidden = false;
    }
  }

  function renderDirList(entries) {
    el.dirList.replaceChildren();
    if (entries.length === 0) {
      const li = document.createElement("li");
      li.className = "dir-empty-msg";
      li.textContent = "该目录下无子目录";
      el.dirList.appendChild(li);
      return;
    }

    for (const entry of entries) {
      const li = document.createElement("li");
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "dir-item-btn";

      const nameSpan = document.createElement("span");
      nameSpan.className = "mono";
      nameSpan.textContent = entry.name;

      const arrow = document.createElement("span");
      arrow.textContent = "进入 →";
      arrow.className = "dialog-hint";

      btn.appendChild(nameSpan);
      btn.appendChild(arrow);
      btn.addEventListener("click", () => loadDirectory(entry.path, false));

      li.appendChild(btn);
      el.dirList.appendChild(li);
    }
  }

  function formatHMS(ns) {
    const totalSec = Math.max(0, Math.round(ns / 1e9));
    const hours = Math.floor(totalSec / 3600);
    const mins = Math.floor((totalSec % 3600) / 60);
    const secs = totalSec % 60;
    const hh = String(hours).padStart(2, "0");
    const mm = String(mins).padStart(2, "0");
    const ss = String(secs).padStart(2, "0");
    return `${hh}:${mm}:${ss}`;
  }

  function formatBytes(bytes) {
    const units = ["B", "KB", "MB", "GB", "TB"];
    let val = bytes;
    let idx = 0;
    while (val >= 1024 && idx < units.length - 1) {
      val /= 1024;
      idx++;
    }
    return `${val.toFixed(idx === 0 ? 0 : 2)} ${units[idx]}`;
  }

  init();
})();
