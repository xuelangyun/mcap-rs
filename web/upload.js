(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const el = {
    root: $("uploadRootInput"),
    scan: $("uploadScanBtn"),
    batchQc: $("uploadBatchQcBtn"),
    undo: $("uploadQcUndoBtn"),
    batchSlots: $("uploadBatchSlots"),
    batchOpen: $("uploadBatchOpenBtn"),
    batchDialog: $("uploadBatchQcDialog"),
    batchStatus: $("uploadBatchQcStatus"),
    batchGrid: $("uploadBatchQcGrid"),
    taskVariation: $("uploadTaskVariationInput"),
    taskVariationHistory: $("uploadTaskVariationHistory"),
    notice: $("uploadReviewNotice"),
    error: $("uploadReviewError"),
    count: $("uploadReviewCount"),
    table: $("uploadReviewTable"),
    syncPending: $("reviewSyncPending"),
    syncFailed: $("reviewSyncFailed"),
    syncFailures: $("reviewSyncFailures"),
    logBox: $("uploadLogBox"),
    logCount: $("uploadLogCount"),
    copyLog: $("uploadCopyLogBtn"),
    clearLog: $("uploadClearLogBtn")
  };
  let snapshot = null;
  let busy = false;
  let batchQcActive = false;
  let uploadTasks = new Map();
  let loadingTasks = false;
  let uploadEvents = null;
  let uploadLogEvents = null;
  let uploadLogs = [];
  let uploadLogSeq = 0;
  let uploadLogFrame = 0;
  let uploadLogDirtyWhileHidden = false;
  let uploadLogPendingReset = false;
  let uploadLogPendingAppend = [];
  const UPLOAD_LOG_VISIBLE_LIMIT = 300;
  const reviewStartedAt = new Map();
  const reviewUndoStack = [];
  const REVIEW_UNDO_LIMIT = 50;
  const VARIATION_MEMORY_KEY = "mcap_rs_qc_variation_memory_v1";
  const VARIATION_HISTORY_LIMIT = 100;
  const VARIATION_TASK_LIMIT = 200;
  let variationMemory = readVariationMemory();
  let activeVariationTaskKey = "";
  let batchSlots = [];
  let batchQueue = [];
  let batchTask = "";
  let batchSlotCount = 4;
  let batchSessionToken = 0;

  function normalizeVariationKey(value) {
    const text = String(value || "").trim();
    return (typeof text.normalize === "function" ? text.normalize("NFKC") : text).toLowerCase();
  }

  function readVariationMemory() {
    try {
      const parsed = JSON.parse(localStorage.getItem(VARIATION_MEMORY_KEY) || "{}");
      const variations = Array.isArray(parsed.variations)
        ? parsed.variations.map((value) => String(value || "").trim()).filter(Boolean).slice(0, VARIATION_HISTORY_LIMIT)
        : [];
      const lastByTask = {};
      if (parsed.lastByTask && typeof parsed.lastByTask === "object") {
        for (const [key, value] of Object.entries(parsed.lastByTask).slice(-VARIATION_TASK_LIMIT)) {
          const text = String(value || "").trim();
          if (key && text) lastByTask[key] = text;
        }
      }
      return { variations, lastByTask };
    } catch (_) {
      return { variations: [], lastByTask: {} };
    }
  }

  function writeVariationMemory() {
    try {
      localStorage.setItem(VARIATION_MEMORY_KEY, JSON.stringify(variationMemory));
    } catch (_) {
      // 浏览器隐私模式或存储配额不足时不影响质检。
    }
  }

  function variationTaskKey(item) {
    const task = String(item?.task || "").trim();
    if (task) return normalizeVariationKey(task);
    const directory = String(item?.directory || "").replace(/[\\/]+$/, "");
    const index = Math.max(directory.lastIndexOf("/"), directory.lastIndexOf("\\"));
    const taskDirectory = index >= 0 ? directory.slice(0, index) : directory;
    return normalizeVariationKey(taskDirectory || item?.id || "");
  }

  function syncVariationTask(item) {
    const key = variationTaskKey(item);
    if (!key) return;
    const changedTask = key !== activeVariationTaskKey;
    activeVariationTaskKey = key;
    if (changedTask && el.taskVariation) el.taskVariation.value = variationMemory.lastByTask[key] || "";
    if (el.taskVariationHistory) {
      const seen = new Set();
      const options = [];
      const add = (raw) => {
        const value = String(raw || "").trim();
        const normalized = normalizeVariationKey(value);
        if (!value || seen.has(normalized)) return;
        seen.add(normalized);
        const option = document.createElement("option");
        option.value = value;
        options.push(option);
      };
      add(variationMemory.lastByTask[key]);
      for (const value of variationMemory.variations) add(value);
      el.taskVariationHistory.replaceChildren(...options);
    }
  }

  function rememberVariation(item, rawValue) {
    const value = String(rawValue || "").trim();
    if (!value) return;
    const key = variationTaskKey(item);
    const normalized = normalizeVariationKey(value);
    const next = [value];
    const seen = new Set([normalized]);
    for (const previous of variationMemory.variations) {
      const previousKey = normalizeVariationKey(previous);
      if (!previousKey || seen.has(previousKey)) continue;
      seen.add(previousKey);
      next.push(previous);
      if (next.length >= VARIATION_HISTORY_LIMIT) break;
    }
    const lastByTask = { ...variationMemory.lastByTask };
    if (key) {
      delete lastByTask[key];
      lastByTask[key] = value;
      const keys = Object.keys(lastByTask);
      while (keys.length > VARIATION_TASK_LIMIT) delete lastByTask[keys.shift()];
    }
    variationMemory = { variations: next, lastByTask };
    writeVariationMemory();
    syncVariationTask(item);
  }

  function showNotice(message) {
    el.notice.textContent = message || "";
    el.notice.hidden = !message;
    el.error.hidden = true;
  }

  function showError(message) {
    el.error.textContent = message || "操作失败";
    el.error.hidden = false;
    el.notice.hidden = true;
  }

  async function request(url, body) {
    const response = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json", "Accept": "application/json" },
      body: JSON.stringify(body),
      cache: "no-store"
    });
    const data = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(data.error || "请求失败 (" + response.status + ")");
    return data;
  }

  function cell(row, value, className) {
    const td = document.createElement("td");
    td.textContent = value == null ? "-" : String(value);
    if (className) td.className = className;
    row.append(td);
    return td;
  }

  function button(label, status, row) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "btn btn-secondary btn-sm";
    btn.textContent = label;
    btn.disabled = busy || row.uploaded || Boolean(row.error) || row.status === status;
    btn.addEventListener("click", () => review(row, status));
    return btn;
  }

  function episodeTaskName(item) {
    const task = String(item?.task || "").trim();
    if (task) return task;
    const id = String(item?.id || "");
    const slash = id.indexOf("/");
    return slash > 0 ? id.slice(0, slash) : "";
  }

  function episodeTimeKey(item) {
    const source = String(item?.relativeDirectory || item?.id || "");
    const leaf = source.split(/[\\/]/).filter(Boolean).pop() || "";
    const match = /^(\d{4})(\d{2})(\d{2})_(\d{2})(\d{2})(\d{2})(?:_(\d{3}))?/.exec(leaf);
    return match ? match.slice(1, 7).join("") + (match[7] || "000") : "";
  }

  function compareEpisodeTime(a, b) {
    const ta = episodeTimeKey(a);
    const tb = episodeTimeKey(b);
    if (ta && tb && ta !== tb) return ta.localeCompare(tb);
    if (ta && !tb) return -1;
    if (!ta && tb) return 1;
    return String(a?.id || "").localeCompare(String(b?.id || ""));
  }

  function sortEpisodesByTask(episodes) {
    const groups = new Map();
    for (const item of episodes) {
      const task = episodeTaskName(item);
      if (!groups.has(task)) groups.set(task, []);
      groups.get(task).push(item);
    }
    const ordered = Array.from(groups, ([task, items]) => ({
      task,
      items: items.sort(compareEpisodeTime)
    }));
    ordered.sort((a, b) => compareEpisodeTime(a.items[0], b.items[0]) || a.task.localeCompare(b.task));
    return ordered.flatMap((group) => group.items);
  }

  function batchEligible(item) {
    if (!item || !item.file || item.uploaded || item.error || item.status !== "pending") return false;
    const task = uploadTasks.get(String(item.id || "").split("\\").join("/"));
    return !task || !["queued", "preparing", "authorizing", "uploading", "verifying", "completing", "completed", "paused"].includes(task.status);
  }

  function batchQueueForSnapshot() {
    const rows = snapshot && Array.isArray(snapshot.episodes) ? snapshot.episodes : [];
    const eligible = rows.filter(batchEligible);
    const groups = new Map();
    for (const item of eligible) {
      const task = episodeTaskName(item);
      if (!groups.has(task)) groups.set(task, []);
      groups.get(task).push(item);
    }
    const ordered = Array.from(groups, ([task, items]) => ({
      task,
      items: items.sort(compareEpisodeTime)
    }));
    ordered.sort((a, b) => compareEpisodeTime(a.items[0], b.items[0]) || a.task.localeCompare(b.task));
    return ordered.flatMap(group => group.items);
  }

  let batchPrefetchController = null;

  function scheduleBatchPrefetch() {
    if (!el.batchDialog?.open || batchQueue.length === 0) return;
    const sameTask = batchQueue.filter(item => episodeTaskName(item) === batchTask);
    const target = sameTask.length ? sameTask : batchQueue.filter(item => episodeTaskName(item) === episodeTaskName(batchQueue[0]));
    const files = target.slice(0, Math.max(batchSlotCount, 2)).map(item => item.file).filter(Boolean);
    if (!files.length) return;
    batchPrefetchController?.abort();
    const controller = new AbortController();
    batchPrefetchController = controller;
    const probe = document.createElement("video");
    const canPlayH265 = Boolean(
      probe.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
      probe.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
    );
    void fetch("/api/video/prefetch/cancel", { method: "POST" })
      .catch(() => {})
      .then(() => {
        if (controller.signal.aborted) return;
        return fetch("/api/video/prefetch", {
          method: "POST",
          headers: { "Content-Type": "application/json", "Accept": "application/json" },
          body: JSON.stringify({ files, transcode: canPlayH265 ? "" : "h264" }),
          signal: controller.signal
        });
      })
      .catch(() => {});
  }

  function updateBatchStatus() {
    if (!el.batchStatus) return;
    const active = batchSlots.filter(slot => slot.item && !slot.decision).length;
    const completed = batchSlots.filter(slot => slot.item && slot.decision).length;
    const remaining = batchQueue.filter(item => episodeTaskName(item) === batchTask).length;
    el.batchStatus.textContent = batchTask
      ? "当前任务：" + batchTask + " · 本批已判 " + completed + "/" + batchSlots.filter(slot => slot.item).length + " · 播放中 " + active + " · 后续待检 " + remaining
      : "当前批次已完成";
  }

  function stopBatchSlot(slot) {
    slot.token++;
    if (slot.video) {
      slot.video.pause();
      slot.video.removeAttribute("src");
      slot.video.load();
    }
    if (slot.image) slot.image.removeAttribute("src");
    slot.item = null;
    slot.decision = null;
    for (const button of [slot.pass, slot.fail, slot.skip]) button.disabled = false;
    slot.status.textContent = "等待数据";
    slot.title.textContent = "槽位 " + (slot.index + 1);
  }

  function releaseBatchSlotMedia(slot) {
    slot.token++;
    if (slot.video) {
      slot.video.pause();
      slot.video.removeAttribute("src");
      slot.video.load();
      slot.video.hidden = true;
    }
    if (slot.image) {
      slot.image.removeAttribute("src");
      slot.image.hidden = true;
    }
  }

  function createBatchSlot(index) {
    const card = document.createElement("article");
    card.className = "upload-batch-slot";
    const title = document.createElement("div");
    title.className = "upload-batch-slot-title";
    title.textContent = "槽位 " + (index + 1);
    const media = document.createElement("div");
    media.className = "upload-batch-media";
    const video = document.createElement("video");
    video.controls = true;
    video.playsInline = true;
    video.muted = true;
    video.preload = "metadata";
    video.hidden = true;
    const image = document.createElement("img");
    image.alt = "MCAP 左眼视频";
    image.hidden = true;
    const status = document.createElement("p");
    status.className = "upload-batch-slot-status";
    status.textContent = "等待数据";
    const actions = document.createElement("div");
    actions.className = "upload-batch-slot-actions";
    const pass = document.createElement("button");
    pass.type = "button"; pass.className = "btn btn-primary btn-sm"; pass.textContent = "合格";
    const fail = document.createElement("button");
    fail.type = "button"; fail.className = "btn btn-secondary btn-sm"; fail.textContent = "不合格";
    const skip = document.createElement("button");
    skip.type = "button"; skip.className = "btn btn-ghost btn-sm"; skip.textContent = "跳过";
    actions.append(pass, fail, skip);
    media.append(video, image);
    card.append(title, media, status, actions);
    el.batchGrid.append(card);
    const slot = { index, card, title, video, image, status, pass, fail, skip, item: null, decision: null, token: 0 };
    pass.addEventListener("click", () => void decideBatchSlot(slot, "pass"));
    fail.addEventListener("click", () => void decideBatchSlot(slot, "fail"));
    skip.addEventListener("click", () => void decideBatchSlot(slot, "skip"));
    return slot;
  }

  async function playBatchSlot(slot, item) {
    stopBatchSlot(slot);
    slot.item = item;
    if (!reviewStartedAt.has(item.id)) reviewStartedAt.set(item.id, new Date().toISOString());
    const token = ++slot.token;
    slot.title.textContent = item.id;
    slot.status.textContent = "正在探测左眼视频…";
    for (const button of [slot.pass, slot.fail, slot.skip]) button.disabled = false;
    const params = new URLSearchParams({ file: item.file, topic: "/cam_arm_l/color/video" });
    try {
      const response = await fetch("/api/video/probe?" + params.toString(), { cache: "no-store" });
      const data = await response.json().catch(() => ({}));
      if (token !== slot.token) return;
      if (!response.ok) throw new Error(data.error || "视频探测失败");
      if (data.mode === "mp4") {
        let transcode = data.codec === "h265" && !(
          slot.video.canPlayType('video/mp4; codecs="hvc1.1.6.L93.B0"') ||
          slot.video.canPlayType('video/mp4; codecs="hev1.1.6.L93.B0"')
        ) && Boolean(data.ffmpegAvailable);
        const start = () => {
          const playParams = new URLSearchParams({ file: item.file, topic: "/cam_arm_l/color/video" });
          if (transcode) playParams.set("transcode", "h264");
          slot.video.src = "/api/video/play?" + playParams.toString();
          slot.video.hidden = false;
          slot.image.hidden = true;
          slot.status.textContent = transcode ? "H.265 转码播放中" : "正在播放 " + String(data.codec || "MP4").toUpperCase();
          slot.video.play().catch(() => { slot.status.textContent += " · 点击播放"; });
        };
        slot.video.onerror = () => {
          if (token !== slot.token) return;
          if (!transcode && data.codec === "h265" && data.ffmpegAvailable) {
            transcode = true;
            start();
          } else slot.status.textContent = "视频播放失败：" + (data.schema || "未知格式");
        };
        start();
      } else {
        slot.image.hidden = false;
        slot.video.hidden = true;
        slot.image.onerror = () => { if (token === slot.token) slot.status.textContent = "图像流播放失败"; };
        slot.image.onload = () => { if (token === slot.token) slot.status.textContent = "正在播放 MJPEG"; };
        slot.image.src = "/api/video/play?" + params.toString();
      }
    } catch (error) {
      if (token === slot.token) slot.status.textContent = error.message;
    }
    updateBatchStatus();
  }

  function loadNextBatch() {
    for (const slot of batchSlots) stopBatchSlot(slot);
    let nextIndex = batchTask
      ? batchQueue.findIndex(item => episodeTaskName(item) === batchTask)
      : -1;
    if (nextIndex < 0) nextIndex = batchQueue.length ? 0 : -1;
    if (nextIndex < 0) {
      batchTask = "";
      updateBatchStatus();
      showNotice("当前目录中没有其他待质检数据。");
      return;
    }
    const [first] = batchQueue.splice(nextIndex, 1);
    batchTask = episodeTaskName(first);
    void playBatchSlot(batchSlots[0], first);
    for (let index = 1; index < batchSlots.length; index++) {
      const next = batchQueue.findIndex(item => episodeTaskName(item) === batchTask);
      if (next < 0) break;
      const [item] = batchQueue.splice(next, 1);
      void playBatchSlot(batchSlots[index], item);
    }
    updateBatchStatus();
    scheduleBatchPrefetch();
  }

  function advanceBatchIfComplete() {
    const occupied = batchSlots.filter(slot => slot.item);
    if (!occupied.length || occupied.some(slot => !slot.decision)) return false;
    loadNextBatch();
    return true;
  }

  async function decideBatchSlot(slot, status) {
    const item = slot.item;
    if (!item || busy) return;
    if (status === "skip") {
      slot.decision = "skip";
      releaseBatchSlotMedia(slot);
      slot.status.textContent = "已跳过";
      for (const button of [slot.pass, slot.fail, slot.skip]) button.disabled = true;
      advanceBatchIfComplete();
      updateBatchStatus();
      scheduleBatchPrefetch();
      return;
    }
    if (status === "pass") syncVariationTask(item);
    const variation = status === "pass" && el.taskVariation ? el.taskVariation.value.trim() : "";
    if (Array.from(variation).length > 2048) {
      showError("任务变化说明不能超过 2048 个字符。");
      return;
    }
    busy = true;
    for (const current of batchSlots) for (const button of [current.pass, current.fail, current.skip]) button.disabled = true;
    render();
    try {
      const data = await request("/api/upload/review", {
        root: item.root,
        id: item.id,
        status,
        startedAt: reviewStartedAt.get(item.id) || new Date().toISOString(),
        autoUpload: status === "pass" && batchQcActive,
        ...(status === "pass" && variation ? { taskVariation: variation } : {})
      });
      snapshot = data.snapshot;
      if (status === "pass" && variation) rememberVariation(item, variation);
      reviewStartedAt.delete(item.id);
      reviewUndoStack.push({ id: item.id, root: item.root, status });
      if (reviewUndoStack.length > REVIEW_UNDO_LIMIT) reviewUndoStack.shift();
      showNotice(data.warning || "质检状态已更新。");
      slot.decision = status;
      releaseBatchSlotMedia(slot);
      slot.status.textContent = status === "pass" ? "已判定：合格" : "已判定：不合格";
      for (const button of [slot.pass, slot.fail, slot.skip]) button.disabled = true;
      render();
      await loadReviewSync();
      await loadUploadTasks();
    } catch (error) {
      showError(error.message);
    } finally {
      busy = false;
      for (const current of batchSlots) {
        for (const button of [current.pass, current.fail, current.skip]) {
          button.disabled = !current.item || Boolean(current.decision) || busy;
        }
      }
      advanceBatchIfComplete();
      updateBatchStatus();
      scheduleBatchPrefetch();
      render();
    }
  }

  function openBatchQc() {
    if (!batchQcActive || !snapshot || !el.batchDialog) return;
    batchSessionToken++;
    batchQueue = batchQueueForSnapshot();
    batchSlots.forEach(stopBatchSlot);
    for (const slot of batchSlots) slot.card?.remove();
    batchSlots = [];
    batchTask = "";
    batchSlotCount = Math.max(1, Math.min(4, Number(el.batchSlots?.value) || 4));
    el.batchGrid.replaceChildren();
    for (let index = 0; index < batchSlotCount; index++) batchSlots.push(createBatchSlot(index));
    const first = batchQueue.shift();
    if (first) {
      batchTask = episodeTaskName(first);
      void playBatchSlot(batchSlots[0], first);
      for (let index = 1; index < batchSlots.length; index++) {
        const nextIndex = batchQueue.findIndex(item => episodeTaskName(item) === batchTask);
        if (nextIndex < 0) break;
        const [next] = batchQueue.splice(nextIndex, 1);
        void playBatchSlot(batchSlots[index], next);
      }
    }
    el.batchDialog.showModal();
    updateBatchStatus();
    scheduleBatchPrefetch();
  }

  function closeBatchQc() {
    batchSessionToken++;
    batchPrefetchController?.abort();
    batchPrefetchController = null;
    void fetch("/api/video/prefetch/cancel", { method: "POST" }).catch(() => {});
    for (const slot of batchSlots) {
      stopBatchSlot(slot);
      slot.card?.remove();
    }
    batchSlots = [];
    batchQueue = [];
    batchTask = "";
    updateBatchStatus();
  }

  function render() {
    const rows = snapshot && Array.isArray(snapshot.episodes) ? snapshot.episodes : [];
    const displayRows = batchQcActive ? sortEpisodesByTask(rows) : rows;
    if (el.undo) {
      el.undo.disabled = busy || !batchQcActive || reviewUndoStack.length === 0;
      if (el.batchOpen) el.batchOpen.disabled = busy || !batchQcActive || !rows.some(batchEligible);
      el.undo.textContent = reviewUndoStack.length ? "撤销上一条 (" + reviewUndoStack.length + ")" : "撤销上一条";
    }
    const warningCount = snapshot && Array.isArray(snapshot.warnings) ? snapshot.warnings.length : 0;
    el.count.textContent = rows.length.toLocaleString() + " 条" + (warningCount ? " · " + warningCount + " 条扫描警告" : "");
    el.table.replaceChildren();
    if (!rows.length) {
      const empty = document.createElement("p");
      empty.className = "results-empty-note";
      empty.textContent = "没有找到可质检的数据条目。";
      el.table.append(empty);
      return;
    }

    const table = document.createElement("table");
    table.className = "upload-review-table";
    const thead = document.createElement("thead");
    const head = document.createElement("tr");
    for (const title of ["任务 / UUID", "质检状态", "时长", "上传状态", "上传队列", "操作"]) {
      const th = document.createElement("th");
      th.scope = "col";
      th.textContent = title;
      head.append(th);
    }
    thead.append(head);
    table.append(thead);
    const tbody = document.createElement("tbody");
    for (const item of displayRows) {
      const tr = document.createElement("tr");
      const identity = cell(tr, item.id, "mono");
      identity.title = item.directory || "";
      cell(tr, item.status === "pass" ? "合格" : item.status === "fail" ? "不合格" : "待质检");
      cell(tr, Number(item.durationSeconds || 0).toFixed(1) + " 秒", "tabular");
      cell(tr, item.uploaded ? "已上传" : "未上传");
      const taskCell = document.createElement("td");
      const task = uploadTasks.get(item.id.split("\\").join("/"));
      const taskLabels = { queued: "排队中", preparing: "准备中", authorizing: "授权中", uploading: "上传中", verifying: "校验中", completing: "云端确认中", completed: "已完成", paused: "已暂停", error: "失败", cancelled: "已取消" };
      if (!task) {
        taskCell.textContent = "-";
      } else {
        const status = taskLabels[task.status] || task.status;
        const total = Math.max(0, Number(task.totalBytes) || 0);
        const transferred = Math.max(0, Number(task.transferredBytes) || 0);
        const percent = total > 0 ? Math.min(100, Math.max(0, transferred / total * 100)) : 0;
        taskCell.textContent = ["uploading", "verifying", "completing"].includes(task.status) && total > 0
          ? status + " · " + percent.toFixed(1) + "%"
          : status;
        if (task.currentFile) taskCell.title = task.currentFile;
        if (task.errorMessage) taskCell.title = [taskCell.title, task.errorMessage].filter(Boolean).join("\n");
      }
      tr.append(taskCell);
      const actions = document.createElement("td");
      actions.className = "upload-review-actions";
      const play = document.createElement("button");
      play.type = "button";
      play.className = "btn btn-secondary btn-sm";
      play.textContent = "播放左眼";
      play.disabled = !item.file || Boolean(item.error);
      if (item.error) play.title = item.error;
      play.addEventListener("click", () => {
        if (!reviewStartedAt.has(item.id)) {
          reviewStartedAt.set(item.id, new Date().toISOString());
        }
        window.dispatchEvent(new CustomEvent("mcap:play-episode", {
          detail: { filePath: item.file, name: item.id, topic: "/cam_arm_l/color/video" }
        }));
      });
      const enqueue = document.createElement("button");
      enqueue.type = "button";
      enqueue.className = "btn btn-primary btn-sm";
      enqueue.textContent = task && ["error", "cancelled"].includes(task.status) ? "重新入队" : task ? "上传任务" : "加入上传队列";
      enqueue.disabled = busy || item.status !== "pass" || item.uploaded || Boolean(item.error)
        || Boolean(task && ["queued", "preparing", "authorizing", "uploading", "verifying", "completing", "completed", "paused"].includes(task.status));
      enqueue.addEventListener("click", () => enqueueUpload(item, enqueue));
      actions.append(play, enqueue);
      if (task && ["queued", "preparing", "authorizing", "uploading", "verifying"].includes(task.status)) {
        const pause = document.createElement("button");
        pause.type = "button";
        pause.className = "btn btn-secondary btn-sm";
        pause.textContent = "暂停";
        pause.addEventListener("click", () => uploadTaskAction(item.id, "pause", pause));
        actions.append(pause);
      } else if (task && task.status === "paused") {
        const resume = document.createElement("button");
        resume.type = "button";
        resume.className = "btn btn-secondary btn-sm";
        resume.textContent = "恢复";
        resume.addEventListener("click", () => uploadTaskAction(item.id, "resume", resume));
        actions.append(resume);
      }
      if (task && !["completed", "completing", "cancelled"].includes(task.status)) {
        const cancel = document.createElement("button");
        cancel.type = "button";
        cancel.className = "btn btn-ghost btn-sm";
        cancel.textContent = "取消上传";
        cancel.addEventListener("click", () => uploadTaskAction(item.id, "cancel", cancel));
        actions.append(cancel);
      }
      actions.append(
        button("合格", "pass", item),
        button("不合格", "fail", item),
        button("撤销质检", "pending", item)
      );
      if (item.uploaded) actions.title = "已上传条目禁止修改质检状态";
      tr.append(actions);
      tbody.append(tr);
    }
    table.append(tbody);
    el.table.append(table);
  }

  async function loadReviewSync() {
    if (!el.syncFailures) return;
    try {
      const response = await fetch("/api/upload/review-sync", { cache: "no-store" });
      if (response.status === 401) {
        el.syncPending.textContent = "待同步 —";
        el.syncFailed.textContent = "失败 —";
        el.syncFailures.textContent = "登录云端账号后可查看同步失败记录。";
        return;
      }
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || "读取质检同步状态失败");
      const failures = Array.isArray(data.failed) ? data.failed : [];
      el.syncPending.textContent = "待同步 " + Number(data.pending || 0).toLocaleString() + " 条";
      el.syncFailed.textContent = "失败 " + failures.length.toLocaleString() + " 条";
      el.syncFailures.replaceChildren();
      if (!failures.length) {
        const note = document.createElement("span");
        note.className = "muted-text";
        note.textContent = "没有需要人工处理的云端质检失败记录。";
        el.syncFailures.append(note);
        return;
      }
      for (const failure of failures) {
        const item = document.createElement("div");
        item.className = "review-sync-failure";
        const main = document.createElement("div");
        main.className = "review-sync-failure-main";
        const id = document.createElement("span");
        id.className = "review-sync-failure-id mono";
        id.textContent = failure.sourceId || "未知条目";
        const error = document.createElement("span");
        error.className = "review-sync-failure-error";
        error.textContent = failure.error || "云端拒绝了该记录";
        main.append(id, error);
        const retry = document.createElement("button");
        retry.type = "button";
        retry.className = "btn btn-secondary btn-sm";
        retry.textContent = "重新提交";
        retry.addEventListener("click", () => retryReviewSync(failure.sourceId, retry));
        item.append(main, retry);
        el.syncFailures.append(item);
      }
    } catch (error) {
      el.syncFailures.textContent = "读取云端质检同步状态失败：" + error.message;
    }
  }

  async function retryReviewSync(sourceId, button) {
    if (!sourceId || button.disabled) return;
    button.disabled = true;
    button.textContent = "提交中…";
    try {
      await request("/api/upload/review-sync/retry", { sourceId });
      showNotice("已重新加入云端质检同步队列。");
      await loadReviewSync();
    } catch (error) {
      showError(error.message);
      button.disabled = false;
      button.textContent = "重新提交";
    }
  }

  function scheduleUploadLogRender() {
    if (!el.logBox) return;
    if (document.hidden) { uploadLogDirtyWhileHidden = true; return; }
    if (uploadLogFrame) return;
    uploadLogFrame = requestAnimationFrame(renderUploadLogs);
  }

  function renderUploadLogs() {
    uploadLogFrame = 0;
    if (!el.logBox) return;
    if (document.hidden) { uploadLogDirtyWhileHidden = true; return; }
    uploadLogDirtyWhileHidden = false;
    const box = el.logBox;
    const atBottom = uploadLogPendingReset || box.scrollHeight - box.scrollTop - box.clientHeight < 28;
    const batch = uploadLogPendingReset ? uploadLogs : uploadLogPendingAppend;
    if (uploadLogPendingReset) {
      uploadLogPendingReset = false;
      uploadLogPendingAppend = [];
      const fragment = document.createDocumentFragment();
      for (const line of batch) {
        const node = document.createElement("div");
        node.className = "upload-log-line";
        node.textContent = line;
        fragment.append(node);
      }
      box.replaceChildren(fragment);
    } else if (batch.length) {
      uploadLogPendingAppend = [];
      const fragment = document.createDocumentFragment();
      for (const line of batch) {
        const node = document.createElement("div");
        node.className = "upload-log-line";
        node.textContent = line;
        fragment.append(node);
      }
      box.append(fragment);
      while (box.childElementCount > UPLOAD_LOG_VISIBLE_LIMIT) box.firstElementChild.remove();
    }
    el.logCount.textContent = String(uploadLogs.length);
    if (atBottom) box.scrollTop = box.scrollHeight;
  }

  function applyUploadLogEvent(payload) {
    if (!payload || !Number.isSafeInteger(payload.seq)) return;
    if (payload.seq < uploadLogSeq) return;
    const incoming = Array.isArray(payload.logs) ? payload.logs.filter((line) => typeof line === "string") : [];
    if (payload.reset) {
      uploadLogs = incoming.slice(-UPLOAD_LOG_VISIBLE_LIMIT);
      uploadLogPendingReset = true;
      uploadLogPendingAppend = [];
    } else if (payload.seq > uploadLogSeq && incoming.length) {
      uploadLogs.push(...incoming);
      uploadLogPendingAppend.push(...incoming);
      if (uploadLogs.length > UPLOAD_LOG_VISIBLE_LIMIT || uploadLogPendingAppend.length >= UPLOAD_LOG_VISIBLE_LIMIT) {
        uploadLogs = uploadLogs.slice(-UPLOAD_LOG_VISIBLE_LIMIT);
        uploadLogPendingReset = true;
        uploadLogPendingAppend = [];
      }
    } else {
      uploadLogSeq = payload.seq;
      return;
    }
    uploadLogSeq = payload.seq;
    scheduleUploadLogRender();
  }

  function connectUploadLogEvents() {
    if (uploadLogEvents || !el.logBox) return;
    const source = new EventSource("/api/upload/log-events");
    uploadLogEvents = source;
    source.addEventListener("log", (event) => {
      try { applyUploadLogEvent(JSON.parse(event.data)); }
      catch (error) { console.warn("解析上传日志事件失败：", error); }
    });
    source.addEventListener("error", () => {
      if (source.readyState === EventSource.CLOSED && uploadLogEvents === source) uploadLogEvents = null;
    });
  }

  function connectUploadEvents() {
    if (uploadEvents) return;
    const source = new EventSource("/api/upload/events");
    uploadEvents = source;
    connectUploadLogEvents();
    source.addEventListener("tasks", (event) => {
      try {
        const data = JSON.parse(event.data);
        if (Array.isArray(data.tasks)) {
          uploadTasks = new Map(data.tasks.map((task) => [
            String(task.sourceId || "").split("\\").join("/"),
            task
          ]));
          render();
        } else if (data.error) {
          showError(data.error);
        }
      } catch (error) {
        console.warn("解析上传实时事件失败：", error);
        loadUploadTasks();
      }
    });
    source.addEventListener("patch", (event) => {
      try {
        const data = JSON.parse(event.data);
        for (const sourceId of Array.isArray(data.removed) ? data.removed : []) {
          uploadTasks.delete(String(sourceId || "").split("\\").join("/"));
        }
        for (const task of Array.isArray(data.tasks) ? data.tasks : []) {
          const key = String(task.sourceId || "").split("\\").join("/");
          if (key) uploadTasks.set(key, task);
        }
        render();
      } catch (error) {
        console.warn("解析上传任务增量事件失败：", error);
        loadUploadTasks();
      }
    });
    source.addEventListener("progress", (event) => {
      try {
        const data = JSON.parse(event.data);
        for (const progress of Array.isArray(data.activeTasks) ? data.activeTasks : []) {
          const key = String(progress.sourceId || "").split("\\").join("/");
          if (!key) continue;
          const current = uploadTasks.get(key);
          if (current) uploadTasks.set(key, { ...current, ...progress });
        }
        render();
      } catch (error) {
        console.warn("解析上传进度事件失败：", error);
        loadUploadTasks();
      }
    });
    source.addEventListener("error", () => {
      if (source.readyState === EventSource.CLOSED && uploadEvents === source) uploadEvents = null;
    });
  }
  async function loadUploadTasks() {
    if (loadingTasks || document.hidden) return;
    loadingTasks = true;
    try {
      const response = await fetch("/api/upload/tasks", { cache: "no-store" });
      if (response.status === 401) {
        uploadTasks = new Map();
        uploadEvents?.close();
        uploadEvents = null;
        uploadLogEvents?.close();
        uploadLogEvents = null;
        uploadLogs = [];
        uploadLogSeq = 0;
        scheduleUploadLogRender();
        render();
        return;
      }
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || "读取上传任务失败");
      uploadTasks = new Map((Array.isArray(data.tasks) ? data.tasks : [])
        .map((task) => [String(task.sourceId || "").split("\\").join("/"), task]));
      render();
      connectUploadEvents();
    } catch (error) {
      showError("读取上传任务失败：" + error.message);
    } finally {
      loadingTasks = false;
    }
  }

  async function uploadTaskAction(sourceId, action, button) {
    if (!sourceId || button.disabled) return;
    const labels = { pause: "暂停", resume: "恢复", cancel: "取消" };
    if (action === "cancel" && !window.confirm("确定取消该上传任务？已上传的分片断点会保留。")) return;
    button.disabled = true;
    try {
      const result = await request("/api/upload/" + action, { sourceId });
      showNotice(result.message || "上传任务状态已更新。");
      await loadUploadTasks();
    } catch (error) {
      showError(error.message);
      button.disabled = false;
      button.textContent = labels[action] || "重试";
    }
  }

  async function enqueueUpload(item, button) {
    if (busy || !item || item.uploaded || item.status !== "pass") return;
    button.disabled = true;
    button.textContent = "正在入队…";
    try {
      const response = await fetch("/api/upload/enqueue", {
        method: "POST",
        headers: { "Content-Type": "application/json", "Accept": "application/json" },
        body: JSON.stringify({ sourceId: item.id }),
        cache: "no-store"
      });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || "加入上传队列失败");
      showNotice(data.message || "已加入上传队列。");
      await loadUploadTasks();
    } catch (error) {
      showError(error.message);
      button.disabled = false;
      button.textContent = "加入上传队列";
    }
  }

  async function scan() {
    const root = el.root.value.trim();
    if (!root) {
      showError("请先输入采集根目录路径。");
      el.root.focus();
      return;
    }
    busy = true;
    el.scan.disabled = true;
    el.scan.textContent = "正在扫描…";
    try {
      snapshot = await request("/api/upload/library/scan", { path: root });
      reviewUndoStack.length = 0;
      showNotice("扫描完成：" + (snapshot.episodes || []).length.toLocaleString() + " 条数据。");
      render();
    } catch (error) {
      showError(error.message);
    } finally {
      busy = false;
      el.scan.disabled = false;
      el.scan.textContent = "扫描目录";
      render();
    }
  }

  async function setBatchQcActive(active) {
    if (busy || !el.batchQc) return;
    const next = Boolean(active);
    el.batchQc.disabled = true;
    try {
      await request("/api/upload/qc/session", { active: next });
      batchQcActive = next;
      if (!next) {
        reviewUndoStack.length = 0;
        if (el.batchDialog?.open) el.batchDialog.close();
        else closeBatchQc();
      }
      el.batchQc.textContent = next ? "退出批量质检模式" : "进入批量质检模式";
      el.batchQc.setAttribute("aria-pressed", String(next));
      showNotice(next
        ? "批量质检模式已开启：合格且云端同步成功的数据将自动单条串行上传。"
        : "批量质检模式已关闭：恢复默认上传并发。");
      render();
    } catch (error) {
      showError(error.message);
    } finally {
      el.batchQc.disabled = false;
    }
  }

  if (el.batchQc) {
    el.batchQc.addEventListener("click", () => setBatchQcActive(!batchQcActive));
    window.addEventListener("pagehide", () => {
      if (!batchQcActive || typeof navigator.sendBeacon !== "function") return;
      const payload = new Blob([JSON.stringify({ active: false })], { type: "application/json" });
      navigator.sendBeacon("/api/upload/qc/session", payload);
    });
  }

  async function undoLastReview() {
    if (busy || !batchQcActive || reviewUndoStack.length === 0) return;
    const last = reviewUndoStack[reviewUndoStack.length - 1];
    busy = true;
    render();
    try {
      const data = await request("/api/upload/review/undo", {
        root: last.root,
        id: last.id,
        cancelUpload: true
      });
      snapshot = data.snapshot;
      reviewUndoStack.pop();
      reviewStartedAt.delete(last.id);
      const restored = Array.isArray(snapshot?.episodes)
        ? snapshot.episodes.find(item => item.id === last.id)
        : null;
      if (restored && el.batchDialog?.open) {
        const task = episodeTaskName(restored);
        const decidedSlot = batchSlots.find(slot => slot.item?.id === last.id && slot.decision);
        const emptySlot = batchSlots.find(slot => !slot.item && (!batchTask || task === batchTask));
        if (decidedSlot) {
          void playBatchSlot(decidedSlot, restored);
        } else if (emptySlot) {
          if (!batchTask) batchTask = task;
          void playBatchSlot(emptySlot, restored);
        } else if (!batchQueue.some(item => item.id === last.id)) {
          batchQueue.unshift(restored);
          if (!batchSlots.some(slot => slot.item && !slot.decision)) loadNextBatch();
        }
        updateBatchStatus();
        scheduleBatchPrefetch();
      }
      showNotice(data.warning || ("已撤销最近一次质检：" + last.id));
      render();
      await loadReviewSync();
      await loadUploadTasks();
    } catch (error) {
      showError("撤销失败：" + error.message);
    } finally {
      busy = false;
      render();
    }
  }

  el.undo?.addEventListener("click", undoLastReview);
  el.batchOpen?.addEventListener("click", openBatchQc);
  el.batchDialog?.addEventListener("close", closeBatchQc);
  document.addEventListener("keydown", (event) => {
    if (!(event.key === "z" || event.key === "Z") || event.altKey || event.ctrlKey || event.metaKey) return;
    const target = event.target;
    if (target && (target.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(target.tagName))) return;
    if (event.repeat || busy || !batchQcActive || reviewUndoStack.length === 0) return;
    event.preventDefault();
    void undoLastReview();
  });

  async function review(item, status) {
    if (busy || item.uploaded) return;
    if (status === "pass") syncVariationTask(item);
    const variation = status === "pass" && el.taskVariation ? el.taskVariation.value.trim() : "";
    if (Array.from(variation).length > 2048) {
      showError("任务变化说明不能超过 2048 个字符。");
      return;
    }
    const labels = { pass: "标记为合格", fail: "标记为不合格并移入 fail_data", pending: "撤销质检并恢复待质检" };
    if (!window.confirm("确定将 " + item.id + " " + labels[status] + "？")) return;
    busy = true;
    render();
    try {
      const data = await request(
        status === "pending" ? "/api/upload/review/undo" : "/api/upload/review",
        status === "pending"
          ? { root: item.root, id: item.id, cancelUpload: true }
          : {
              root: item.root,
              id: item.id,
              status,
              startedAt: reviewStartedAt.get(item.id) || new Date().toISOString(),
              autoUpload: batchQcActive,
              ...(status === "pass" && el.taskVariation && el.taskVariation.value.trim()
                ? { taskVariation: el.taskVariation.value.trim() }
                : {})
            }
      );
      snapshot = data.snapshot;
      if (status === "pass" && variation) rememberVariation(item, variation);
      reviewStartedAt.delete(item.id);
      if (batchQcActive && (status === "pass" || status === "fail")) {
        reviewUndoStack.push({ id: item.id, root: item.root, status });
        if (reviewUndoStack.length > REVIEW_UNDO_LIMIT) reviewUndoStack.shift();
      }
      showNotice(data.warning || "质检状态已更新。");
      render();
      await loadReviewSync();
    } catch (error) {
      showError(error.message);
    } finally {
      busy = false;
      render();
    }
  }

  fetch("/api/upload/state", { cache: "no-store" })
    .then((response) => response.ok ? response.json() : null)
    .then((data) => {
      const roots = data && Array.isArray(data.roots) ? data.roots : [];
      if (roots.length && !el.root.value) el.root.value = roots[0];
    })
    .catch(() => {});

  loadReviewSync();
  loadUploadTasks();
  window.addEventListener("focus", () => {
    loadReviewSync();
    loadUploadTasks();
  });
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden) {
      loadUploadTasks();
      if (uploadLogDirtyWhileHidden) scheduleUploadLogRender();
    }
  });
  el.copyLog?.addEventListener("click", async (event) => {
    event.preventDefault();
    event.stopPropagation();
    try {
      await navigator.clipboard.writeText(uploadLogs.join("\n"));
      showNotice("已复制全部上传日志。");
    } catch (_) { showError("当前浏览器不支持剪贴板写入。"); }
  });
  el.clearLog?.addEventListener("click", async (event) => {
    event.preventDefault();
    event.stopPropagation();
    el.clearLog.disabled = true;
    try {
      const response = await fetch("/api/upload/logs/clear", { method: "POST", cache: "no-store" });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || "清空上传日志失败");
      applyUploadLogEvent({ seq: Number(data.seq), logs: [], reset: true });
      showNotice("上传日志已清空。");
    } catch (error) { showError(error.message); }
    finally { el.clearLog.disabled = false; }
  });
  el.scan.addEventListener("click", scan);
  el.root.addEventListener("keydown", (event) => {
    if (event.key === "Enter") {
      event.preventDefault();
      scan();
    }
  });
})();
