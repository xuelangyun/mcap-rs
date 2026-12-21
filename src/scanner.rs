use crate::{mcap_reader::{self, TopicDuration}, qcmeta};
use rayon::prelude::*;
use serde::Serialize;
use std::{collections::BTreeSet, fs, path::{Path, PathBuf}, time::Instant};

pub type McapCacheLookup =
    dyn Fn(&str, &str, u64, u64) -> Option<(u64, u64, u64, u64, Vec<TopicDuration>)> + Sync;
fn is_empty_string(value: &String) -> bool { value.is_empty() }
fn is_zero_u64(value: &u64) -> bool { *value == 0 }
fn is_zero_i64(value: &i64) -> bool { *value == 0 }
fn is_false(value: &bool) -> bool { !*value }
fn is_null(value: &serde_json::Value) -> bool { value.is_null() }

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Item {
    pub name: String,
    pub path: String,
    pub status: String,
    pub error_message: String,
    pub fin_files: Vec<String>,
    pub file_size: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub fin_mtime_ns: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub global_start_ns: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub global_end_ns: u64,
    pub global_duration_ns: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub total_messages: u64,
    pub video_topics: Vec<TopicDuration>,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub primary_topic: String,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub primary_duration_ns: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    pub primary_frame_count: u64,
    #[serde(skip_serializing_if = "is_false")]
    pub cache_hit: bool,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub source_bucket: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub task_dir: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub task_code: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub site_code: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub dir_operator_suffix: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub operate_time: String,
    #[serde(skip_serializing_if = "is_zero_i64")]
    pub operate_unix_ns: i64,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub operate_date: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub operate_time_source: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub operator_code: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub operator_source: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub matched_schedule_rule: String,
    #[serde(skip_serializing_if = "is_false")]
    pub schedule_uncovered: bool,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub schedule_warning: String,
    #[serde(rename = "qcInfo", skip_serializing_if = "is_null")]
    pub qc_info: serde_json::Value,
    #[serde(skip)]
    pub qc_metadata: serde_json::Value,
    #[serde(skip)]
    fin_path: Option<PathBuf>,
    #[serde(skip)]
    file_count: usize,
    #[serde(skip)]
    other_mcap: Vec<String>,
    #[serde(skip)]
    scan_error: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Group {
    pub name: String,
    pub path: String,
    pub root_path: String,
    pub level: String,
    #[serde(skip_serializing_if = "is_empty_string")]
    pub source_bucket: String,
    pub is_empty: bool,
    pub items: Vec<Item>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultData {
    pub root_path: String,
    pub level: String,
    pub elapsed_ms: u128,
    pub workers: usize,
    pub available_topics: Vec<String>,
    pub default_topic: String,
    pub groups: Vec<Group>,
    pub schedule_info: String,
    pub schedule_uncovered_count: usize,
    pub schedule_warnings: Vec<serde_json::Value>,
}

fn fin(name: &str) -> bool { name == "FIN.mcap" || name.ends_with(".FIN.mcap") }
fn base(path: &Path) -> String { path.file_name().unwrap_or_default().to_string_lossy().to_string() }
fn infer_source_bucket(path: &Path) -> String {
    for component in path.components() {
        let value = component.as_os_str().to_string_lossy();
        if value.eq_ignore_ascii_case("fail_data") { return "fail_data".into(); }
        if value.eq_ignore_ascii_case("data_original") { return "data_original".into(); }
    }
    "custom".into()
}

// Directory planning records each item's FIN file and diagnostics once. The scan phase
// never walks an item directory again.
struct DirectoryInfo {
    fin_path: Option<PathBuf>,
    children: Vec<PathBuf>,
    file_count: usize,
    other_mcap: Vec<String>,
}

fn dirs(p: &Path) -> anyhow::Result<DirectoryInfo> {
    let mut info = DirectoryInfo {
        fin_path: None,
        children: Vec::new(),
        file_count: 0,
        other_mcap: Vec::new(),
    };
    for entry in fs::read_dir(p)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            if entry.file_name().to_string_lossy().trim().eq_ignore_ascii_case("yujian") {
                continue;
            }
            info.children.push(entry.path());
            continue;
        }
        // Match Go os.DirEntry.IsDir: symlinks and other non-directory
        // entries are still counted and filename-matched. In particular,
        // a symlink named *.FIN.mcap is opened through its target later.
        info.file_count += 1;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if fin(&name) {
            // The data contract guarantees one FIN file per task directory.
            // Keep the first match deterministically if a malformed directory violates it.
            if info.fin_path.is_none() {
                info.fin_path = Some(entry.path());
            }
        } else if name.ends_with(".mcap") {
            info.other_mcap.push(name.into_owned());
        }
    }
    info.children.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    info.other_mcap.sort();
    Ok(info)
}

fn item(p: &Path, result: anyhow::Result<DirectoryInfo>) -> Item {
    match result {
        Ok(info) => {
            let fin_files = info.fin_path.as_ref().map(|path| vec![base(path)]).unwrap_or_default();
            Item {
                name: base(p),
                path: p.display().to_string(),
                status: String::new(),
                error_message: String::new(),
                fin_files,
                file_size: 0,
                fin_mtime_ns: 0,
                cache_hit: false,
                global_start_ns: 0,
                global_end_ns: 0,
                global_duration_ns: 0,
                total_messages: 0,
                video_topics: Vec::new(),
                primary_topic: String::new(),
                primary_duration_ns: 0,
                primary_frame_count: 0,
                source_bucket: infer_source_bucket(p),
                task_dir: String::new(),
                task_code: String::new(),
                site_code: String::new(),
                dir_operator_suffix: String::new(),
                operate_time: String::new(),
                operate_unix_ns: 0,
                operate_date: String::new(),
                operate_time_source: String::new(),
                operator_code: String::new(),
                operator_source: String::new(),
                matched_schedule_rule: String::new(),
                schedule_uncovered: false,
                schedule_warning: String::new(),
                qc_info: serde_json::Value::Null,
                qc_metadata: serde_json::Value::Null,
                fin_path: info.fin_path,
                file_count: info.file_count,
                other_mcap: info.other_mcap,
                scan_error: None,
            }
        }
        Err(error) => Item {
            name: base(p),
            path: p.display().to_string(),
            status: String::new(),
            error_message: String::new(),
            fin_files: Vec::new(),
            file_size: 0,
            fin_mtime_ns: 0,
            cache_hit: false,
            global_start_ns: 0,
            global_end_ns: 0,
            global_duration_ns: 0,
            total_messages: 0,
            video_topics: Vec::new(),
            primary_topic: String::new(),
            primary_duration_ns: 0,
            primary_frame_count: 0,
            source_bucket: infer_source_bucket(p),
            task_dir: String::new(),
            task_code: String::new(),
            site_code: String::new(),
            dir_operator_suffix: String::new(),
            operate_time: String::new(),
            operate_unix_ns: 0,
            operate_date: String::new(),
            operate_time_source: String::new(),
            operator_code: String::new(),
            operator_source: String::new(),
            matched_schedule_rule: String::new(),
            schedule_uncovered: false,
            schedule_warning: String::new(),
            qc_info: serde_json::Value::Null,
            qc_metadata: serde_json::Value::Null,
            fin_path: None,
            file_count: 0,
            other_mcap: Vec::new(),
            scan_error: Some(error.to_string()),
        },
    }
}

fn plan(p: &Path) -> anyhow::Result<(String, Vec<Group>)> {
    let root_info = dirs(p)?;
    let name = base(p);
    if root_info.fin_path.is_some() {
        return Ok(("item".into(), vec![Group {
            name,
            path: p.display().to_string(),
            root_path: p.display().to_string(),
            level: "item".into(),
            source_bucket: infer_source_bucket(p),
            is_empty: false,
            items: vec![item(p, Ok(root_info))],
        }]));
    }

    let children = root_info.children;
    if children.is_empty() {
        return Ok(("batch".into(), vec![Group {
            name,
            path: p.display().to_string(),
            root_path: p.display().to_string(),
            level: "batch".into(),
            source_bucket: infer_source_bucket(p),
            is_empty: true,
            items: vec![],
        }]));
    }

    let mut detail = Vec::with_capacity(children.len());
    let mut has_fin = false;
    let mut deep = false;
    for child in &children {
        let child_info = dirs(child);
        if let Ok(info) = &child_info {
            has_fin |= info.fin_path.is_some();
            deep |= !info.children.is_empty();
        }
        detail.push((child.clone(), child_info));
    }

    if has_fin || !deep {
        let items = detail.into_iter()
            .map(|(path, info)| item(&path, info))
            .collect();
        return Ok(("batch".into(), vec![Group {
            name,
            path: p.display().to_string(),
            root_path: p.display().to_string(),
            level: "batch".into(),
            source_bucket: infer_source_bucket(p),
            is_empty: false,
            items,
        }]));
    }

    let mut groups = Vec::with_capacity(detail.len());
    for (group_path, group_info) in detail {
        let subdirs = group_info.map(|info| info.children).unwrap_or_default();
        let mut items = Vec::with_capacity(subdirs.len());
        for subdir in &subdirs {
            items.push(item(subdir, dirs(subdir)));
        }
        groups.push(Group {
            name: base(&group_path),
            path: group_path.display().to_string(),
            root_path: p.display().to_string(),
            level: "root".into(),
            source_bucket: infer_source_bucket(p),
            is_empty: items.is_empty(),
            items,
        });
    }
    Ok(("root".into(), groups))
}

fn scan_item(mut item: Item, cache_lookup: Option<&McapCacheLookup>) -> Item {
    if let Some(error) = item.scan_error.take() {
        item.status = "invalid_mcap".into();
        item.error_message = format!("读取目录失败: {error}");
        set_primary_video(&mut item);
        item.qc_metadata = qcmeta::enrich(&item.name, Path::new(&item.path), &item.video_topics, item.global_start_ns);
        populate_api_fields(&mut item);
        return item;
    }

    let Some(path) = item.fin_path.take() else {
        item.status = "missing_fin".into();
        item.error_message = if item.file_count == 0 {
            "空目录，未找到 *.FIN.mcap".into()
        } else if !item.other_mcap.is_empty() {
            format!("缺失 *.FIN.mcap（仅存在: {}）", item.other_mcap.join(", "))
        } else {
            "未找到 *.FIN.mcap".into()
        };
        set_primary_video(&mut item);
        item.qc_metadata = qcmeta::enrich(&item.name, Path::new(&item.path), &item.video_topics, item.global_start_ns);
        populate_api_fields(&mut item);
        return item;
    };

    if let Ok(metadata) = fs::metadata(&path) {
        item.file_size = metadata.len();
        item.fin_mtime_ns = metadata.modified().ok()
            .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_nanos().min(u64::MAX as u128) as u64)
            .unwrap_or_default();
    }
    let fin_file = base(&path);
    if let Some((global_start_ns, global_end_ns, duration_ns, total_messages, topics)) = cache_lookup.and_then(|lookup| {
        lookup(&item.name, &fin_file, item.file_size, item.fin_mtime_ns)
    }) {
        item.global_start_ns = global_start_ns;
        item.global_end_ns = global_end_ns;
        item.global_duration_ns = duration_ns;
        item.total_messages = total_messages;
        item.video_topics = topics;
        item.cache_hit = true;
        item.status = if item.video_topics.is_empty() { "no_video_topic" } else { "ok" }.into();
        if item.status == "no_video_topic" { item.error_message = "MCAP 中未识别到视频 topic".into(); }
        set_primary_video(&mut item);
        item.qc_metadata = qcmeta::enrich(&item.name, Path::new(&item.path), &item.video_topics, item.global_start_ns);
        populate_api_fields(&mut item);
        return item;
    }

    match mcap_reader::inspect(&path) {
        Err(error) => {
            item.status = "invalid_mcap".into();
            item.error_message = error.to_string();
        }
        Ok(stats) => {
            item.file_size = stats.file_size;
            item.global_start_ns = stats.global_start_ns;
            item.global_end_ns = stats.global_end_ns;
            item.global_duration_ns = stats.global_duration_ns;
            item.total_messages = stats.total_messages;
            item.video_topics = stats.video_topics;
            if item.video_topics.is_empty() {
                item.status = "no_video_topic".into();
                item.error_message = "MCAP 中未识别到视频 topic".into();
            } else {
                item.status = "ok".into();
            }
        }
    }
    // Enrich after MCAP inspection so the first video frame can be used as a
    // fallback operation timestamp when the folder name has no timestamp.
    set_primary_video(&mut item);
    item.qc_metadata = qcmeta::enrich(&item.name, Path::new(&item.path), &item.video_topics, item.global_start_ns);
    populate_api_fields(&mut item);
    item
}

fn set_primary_video(item: &mut Item) {
    item.primary_topic.clear();
    item.primary_duration_ns = 0;
    item.primary_frame_count = 0;
    let topic_names = item.video_topics.iter().map(|topic| topic.topic.clone()).collect::<Vec<_>>();
    item.primary_topic = pick_default_topic(&topic_names);
    if let Some(primary) = item.video_topics.iter().find(|topic| topic.topic == item.primary_topic) {
        item.primary_duration_ns = primary.duration_ns;
        item.primary_frame_count = primary.frame_count;
    }
}

fn populate_api_fields(item: &mut Item) {
    item.task_dir = Path::new(&item.path).parent()
        .and_then(Path::file_name)
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_default();

    let task_info = item.qc_metadata.get("taskDir");
    item.task_code = task_info
        .and_then(|value| value.get("taskCode"))
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty())
        .or_else(|| item.qc_metadata.get("taskId").and_then(serde_json::Value::as_str))
        .unwrap_or("")
        .to_string();
    item.site_code = task_info
        .and_then(|value| value.get("siteCode"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();
    item.dir_operator_suffix = task_info
        .and_then(|value| value.get("operatorSuffix"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();

    let operate = item.qc_metadata.get("operateTime");
    item.operate_time = operate
        .and_then(|value| value.get("operateTime"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();
    item.operate_unix_ns = operate
        .and_then(|value| value.get("operateUnixNs"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    item.operate_date = operate
        .and_then(|value| value.get("operateDate"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();
    item.operate_time_source = operate
        .and_then(|value| value.get("timeSource"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("")
        .to_string();

    // The Go scanner returns task/time/schedule fields at ItemResult level and
    // keeps the QC/meta/upload snapshot in the nested qcInfo object.
    let mut qc_info = item.qc_metadata.clone();
    if let Some(object) = qc_info.as_object_mut() {
        for key in [
            "operateTime",
            "taskDir",
            "operatorCode",
            "operatorSource",
            "matchedScheduleRule",
            "scheduleUncovered",
            "scheduleWarning",
            "isInFailDir",
            "metaTaskId",
            "collector",
            "inspector",
            "meta",
            "qcRecord",
            "uploadReceipt",
        ] {
            object.remove(key);
        }
    }
    item.qc_info = qc_info;
}

fn pick_default_topic(topics: &[String]) -> String {
    topics.iter()
        .find(|t| {
            let lower = t.to_ascii_lowercase();
            lower.contains("/cam_head_f/") && lower.contains("/video")
        })
        .or_else(|| topics.iter().find(|t| t.to_ascii_lowercase().contains("/video")))
        .or_else(|| topics.iter().find(|t| t.to_ascii_lowercase().contains("video")))
        .cloned()
        .unwrap_or_default()
}
fn default_topic_for_roots(roots: &[PathBuf], groups: &[Group]) -> String {
    for root in roots {
        let root_path = root.to_string_lossy();
        let mut topics = BTreeSet::new();
        for group in groups.iter().filter(|group| group.root_path == root_path.as_ref()) {
            for item in &group.items {
                for topic in &item.video_topics {
                    topics.insert(topic.topic.clone());
                }
            }
        }
        if !topics.is_empty() {
            let ordered: Vec<String> = topics.into_iter().collect();
            return pick_default_topic(&ordered);
        }
    }
    String::new()
}

pub fn scan_many(paths: &[PathBuf], workers: usize) -> anyhow::Result<ResultData> {
    scan_many_with_cache(paths, workers, None)
}

pub fn scan_many_with_cache(paths: &[PathBuf], workers: usize, cache_lookup: Option<&McapCacheLookup>) -> anyhow::Result<ResultData> {
    let start = Instant::now();
    let effective_workers = workers.max(1);
    let mut groups = Vec::new();
    let mut roots = Vec::with_capacity(paths.len());
    let mut level = "multi".to_string();

    for path in paths {
        let root = crate::discover::absolute_clean(path)
            .map_err(|error| anyhow::anyhow!("访问路径失败 {}: {error}", path.display()))?;
        if !root.is_dir() {
            anyhow::bail!("指定路径不是目录: {}", root.display());
        }
        if root.components().any(|part| part.as_os_str().to_string_lossy().trim().eq_ignore_ascii_case("yujian")) {
            continue;
        }
        let (detected_level, mut planned_groups) = plan(&root)?;
        roots.push(root);
        if paths.len() == 1 {
            level = detected_level;
        }
        groups.append(&mut planned_groups);
    }

    // Flatten Items in display order. Vec's indexed parallel iterator preserves
    // collection order, so workers can return plain Items without per-item index
    // tuples, Option slots, or a second reconstruction allocation.
    let mut group_counts = Vec::with_capacity(groups.len());
    let total_items: usize = groups.iter().map(|group| group.items.len()).sum();
    let mut tasks = Vec::<Item>::with_capacity(total_items);
    for group in &mut groups {
        group_counts.push(group.items.len());
        tasks.append(&mut group.items);
    }

    // Never create more worker threads than there are independent task folders.
    // This also prevents an accidental very large -workers value from exhausting
    // process resources on a small scan.
    let pool_workers = effective_workers.min(tasks.len());
    let scanned: Vec<Item> = if pool_workers > 1 {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(pool_workers)
            .build()?;
        pool.install(|| tasks.into_par_iter().map(|item| scan_item(item, cache_lookup)).collect())
    } else {
        tasks.into_iter().map(|item| scan_item(item, cache_lookup)).collect()
    };

    let mut topics = BTreeSet::new();
    let mut scanned_items = scanned.into_iter();
    for (group, count) in groups.iter_mut().zip(group_counts) {
        group.items = scanned_items.by_ref().take(count).collect();
        for item in &group.items {
            for topic in &item.video_topics {
                topics.insert(topic.topic.clone());
            }
        }
    }

    let available_topics: Vec<String> = topics.into_iter().collect();
    // The Go HTTP handler combines per-target scans and keeps the default Topic
    // from the first target that contains video Topics. Do not reselect globally:
    // a later target may contain a higher-priority camera Topic.
    let default_topic = default_topic_for_roots(&roots, &groups);
    Ok(ResultData {
        root_path: roots.iter().map(|p| p.display().to_string()).collect::<Vec<_>>().join("; "),
        level,
        elapsed_ms: start.elapsed().as_millis(),
        workers: effective_workers,
        available_topics,
        default_topic,
        groups,
        schedule_info: String::new(),
        schedule_uncovered_count: 0,
        schedule_warnings: Vec::new(),
    })
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fin_names() {
        assert!(fin("FIN.mcap"));
        assert!(fin("R01.FIN.mcap"));
        assert!(!fin("R01.CANCELED.mcap"));
    }

    fn test_dir(label: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "mcap-rs-scanner-{label}-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn missing_fin_diagnostics_match_go() {
        let dir = test_dir("missing-fin");
        let empty = scan_item(item(&dir, dirs(&dir)), None);
        assert_eq!(empty.status, "missing_fin");
        assert_eq!(empty.error_message, "空目录，未找到 *.FIN.mcap");

        fs::write(dir.join("capture.mcap"), []).unwrap();
        let missing = scan_item(item(&dir, dirs(&dir)), None);
        assert_eq!(missing.status, "missing_fin");
        assert_eq!(
            missing.error_message,
            "缺失 *.FIN.mcap（仅存在: capture.mcap）"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[cfg(unix)]
    #[test]
    fn symlink_mcap_entries_are_counted_and_fin_symlinks_are_recognized_like_go() {
        use std::os::unix::fs::symlink;

        let root = test_dir("symlink-mcap");
        let target = root.join("target.mcap");
        fs::write(&target, []).unwrap();

        let missing_dir = root.join("missing");
        fs::create_dir_all(&missing_dir).unwrap();
        symlink(&target, missing_dir.join("capture.mcap")).unwrap();
        let missing = scan_item(item(&missing_dir, dirs(&missing_dir)), None);
        assert_eq!(missing.status, "missing_fin");
        assert_eq!(
            missing.error_message,
            "缺失 *.FIN.mcap（仅存在: capture.mcap）"
        );

        let fin_dir = root.join("fin");
        fs::create_dir_all(&fin_dir).unwrap();
        symlink(&target, fin_dir.join("episode.FIN.mcap")).unwrap();
        let fin = scan_item(item(&fin_dir, dirs(&fin_dir)), None);
        assert_eq!(fin.fin_files, vec!["episode.FIN.mcap"]);
        assert_eq!(fin.status, "invalid_mcap");

        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn ignores_yujian_subdirectories_like_go() {
        let root = test_dir("custom-yujian");
        let task = root.join("yujian").join("task-001");
        fs::create_dir_all(&task).unwrap();
        fs::write(task.join("episode.FIN.mcap"), []).unwrap();

        let (level, groups) = plan(&root).unwrap();
        assert_eq!(level, "batch");
        assert!(groups[0].items.is_empty());
        let direct = scan_many(&[root.join("yujian")], 1).unwrap();
        assert!(direct.groups.is_empty());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scan_plan_caches_the_single_fin_file() {
        let root = test_dir("single-fin");
        let task = root.join("task-001");
        fs::create_dir_all(&task).unwrap();
        fs::write(task.join("episode.FIN.mcap"), []).unwrap();

        let (level, mut groups) = plan(&root).unwrap();
        assert_eq!(level, "batch");
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].items.len(), 1);
        assert_eq!(groups[0].items[0].fin_files, vec!["episode.FIN.mcap"]);
        let planned_item = groups[0].items.pop().unwrap();
        let scanned = scan_item(planned_item, None);
        assert_eq!(scanned.status, "invalid_mcap");
        assert!(!scanned.error_message.is_empty());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn group_json_includes_nonempty_source_bucket_like_go() {
        let group = Group {
            name: "group-a".into(),
            path: "/data_original/group-a".into(),
            root_path: "/data_original".into(),
            level: "root".into(),
            source_bucket: "data_original".into(),
            is_empty: true,
            items: Vec::new(),
        };
        let value = serde_json::to_value(&group).unwrap();
        assert_eq!(value["sourceBucket"], "data_original");
        let empty = Group { source_bucket: String::new(), ..group };
        assert!(serde_json::to_value(empty).unwrap().get("sourceBucket").is_none());
    }

    #[cfg(unix)]
    #[test]
    fn scan_result_preserves_symlink_root_path_like_go() {
        use std::os::unix::fs::symlink;
        let root = test_dir("symlink-root");
        let real = root.join("real");
        let alias = root.join("alias");
        fs::create_dir_all(&real).unwrap();
        symlink(&real, &alias).unwrap();

        let result = scan_many(&[alias.clone()], 1).unwrap();
        assert_eq!(result.root_path, alias.to_string_lossy());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn root_plan_preserves_group_and_item_order() {
        let root = test_dir("root-order");
        for group in ["group-b", "group-a"] {
            let task = root.join(group).join("task-001");
            fs::create_dir_all(&task).unwrap();
            fs::write(task.join("FIN.mcap"), []).unwrap();
        }

        let (level, groups) = plan(&root).unwrap();
        assert_eq!(level, "root");
        assert_eq!(groups[0].name, "group-a");
        assert_eq!(groups[1].name, "group-b");
        assert_eq!(groups[0].items[0].name, "task-001");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn multi_root_default_topic_comes_from_first_target_with_video_topics() {
        let root_first = test_dir("default-topic-first");
        let root_second = test_dir("default-topic-second");
        let mut first_item = item(&root_first, dirs(&root_first));
        first_item.video_topics.push(TopicDuration {
            channel_id: 1,
            topic: "/cam_arm_l/color/video".into(),
            schema_name: "foxglove.CompressedVideo".into(),
            first_frame_ns: 100,
            end_frame_ns: 200,
            duration_ns: 100,
            frame_count: 2,
        });
        let mut second_item = item(&root_second, dirs(&root_second));
        second_item.video_topics.push(TopicDuration {
            channel_id: 2,
            topic: "/cam_head_f/stereo/video".into(),
            schema_name: "foxglove.CompressedVideo".into(),
            first_frame_ns: 100,
            end_frame_ns: 200,
            duration_ns: 100,
            frame_count: 2,
        });
        let groups = vec![
            Group {
                name: "first".into(),
                path: root_first.display().to_string(),
                root_path: root_first.display().to_string(),
                level: "item".into(),
                source_bucket: "custom".into(),
                is_empty: false,
                items: vec![first_item],
            },
            Group {
                name: "second".into(),
                path: root_second.display().to_string(),
                root_path: root_second.display().to_string(),
                level: "item".into(),
                source_bucket: "custom".into(),
                is_empty: false,
                items: vec![second_item],
            },
        ];
        assert_eq!(
            default_topic_for_roots(&[root_first.clone(), root_second.clone()], &groups),
            "/cam_arm_l/color/video"
        );
        let _ = fs::remove_dir_all(root_first);
        let _ = fs::remove_dir_all(root_second);
    }

    #[test]
    fn parallel_scan_preserves_item_order_with_large_worker_request() {
        let root = test_dir("parallel-order");
        fs::create_dir_all(root.join("task-b")).unwrap();
        fs::create_dir_all(root.join("task-a")).unwrap();

        let result = scan_many(&[root.clone()], 10_000).unwrap();
        assert_eq!(result.groups[0].items[0].name, "task-a");
        assert_eq!(result.groups[0].items[1].name, "task-b");
        assert_eq!(result.groups[0].items[0].status, "missing_fin");
        assert_eq!(result.groups[0].items[1].status, "missing_fin");
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn scan_item_serializes_go_compatible_top_level_metadata() {
        let root = test_dir("api-shape");
        let task = root.join("PRT-544_site_001_room_op02");
        let episode = task.join("20261203_142530_123");
        fs::create_dir_all(&episode).unwrap();
        let mut scanned = item(&episode, dirs(&episode));
        scanned.qc_metadata = serde_json::json!({
            "qcStatus": "pass",
            "qcStatusSource": ".qc_pass",
            "inspectorUsername": "inspector-a",
            "operateTime": {
                "operateTime": "2026-12-03 14:25:30.123",
                "operateUnixNs": 1796307930123000000_i64,
                "operateDate": "2026-12-03",
                "timeSource": "folder_name",
                "valid": true,
                "secondOfDay": 51930
            },
            "taskDir": {
                "taskCode": "PRT-544",
                "siteCode": "site_001",
                "operatorSuffix": "op02"
            },
            "operatorCode": "op02",
            "operatorSource": "dir_suffix",
            "matchedScheduleRule": "",
            "scheduleUncovered": false,
            "scheduleWarning": ""
        });
        populate_api_fields(&mut scanned);
        scanned.operator_code = "op02".into();
        scanned.operator_source = "dir_suffix".into();

        let value = serde_json::to_value(&scanned).unwrap();
        assert_eq!(value["taskDir"], "PRT-544_site_001_room_op02");
        assert_eq!(value["taskCode"], "PRT-544");
        assert_eq!(value["siteCode"], "site_001");
        assert_eq!(value["dirOperatorSuffix"], "op02");
        assert_eq!(value["operateTime"], "2026-12-03 14:25:30.123");
        assert_eq!(value["operateDate"], "2026-12-03");
        assert_eq!(value["operateTimeSource"], "folder_name");
        assert_eq!(value["operatorCode"], "op02");
        assert_eq!(value["operatorSource"], "dir_suffix");
        assert_eq!(value["qcInfo"]["qcStatus"], "pass");
        assert_eq!(value["qcInfo"]["inspectorUsername"], "inspector-a");
        assert!(value.get("qcMetadata").is_none());
        assert!(value.get("finMtimeNs").is_none());
        assert!(value.get("globalStartNs").is_none());
        assert!(value.get("globalEndNs").is_none());
        assert!(value.get("totalMessages").is_none());
        assert!(value.get("cacheHit").is_none());
        assert!(value.get("scheduleUncovered").is_none());
        assert!(value["qcInfo"].get("operateTime").is_none());
        assert!(value["qcInfo"].get("taskDir").is_none());
        assert!(value["qcInfo"].get("operatorCode").is_none());
        for key in ["isInFailDir", "metaTaskId", "collector", "inspector", "meta", "qcRecord", "uploadReceipt"] {
            assert!(value["qcInfo"].get(key).is_none(), "unexpected qcInfo field: {key}");
        }
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn cache_hit_skips_parsing_and_restores_cached_video_topics() {
        let root = test_dir("cache-hit");
        let task = root.join("task-001");
        fs::create_dir_all(&task).unwrap();
        fs::write(task.join("episode.FIN.mcap"), b"not an MCAP file").unwrap();
        let lookup = |_episode: &str, fin_file: &str, size: u64, mtime: u64| {
            assert_eq!(fin_file, "episode.FIN.mcap");
            assert!(size > 0);
            assert!(mtime > 0);
            Some((1_000_000_000, 10_000_000_000, 9_000_000_000, 90, vec![TopicDuration {
                channel_id: 1,
                topic: "/cam_head_f/stereo/video".into(),
                schema_name: "foxglove.CompressedVideo".into(),
                first_frame_ns: 1,
                end_frame_ns: 9_000_000_001,
                duration_ns: 9_000_000_000,
                frame_count: 90,
            }]))
        };
        let result = scan_many_with_cache(&[root.clone()], 1, Some(&lookup)).unwrap();
        let item = &result.groups[0].items[0];
        assert_eq!(item.status, "ok");
        assert!(item.cache_hit);
        assert_eq!(item.file_size, b"not an MCAP file".len() as u64);
        assert_eq!(item.video_topics[0].frame_count, 90);
        assert_eq!(item.primary_topic, "/cam_head_f/stereo/video");
        assert_eq!(item.primary_duration_ns, 9_000_000_000);
        assert_eq!(item.primary_frame_count, 90);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn default_topic_priority_matches_go() {
        let topics = vec![
            "/cam_arm_l/color/video".to_string(),
            "/cam_head_f/stereo/video".to_string(),
            "/other/video".to_string(),
        ];
        assert_eq!(pick_default_topic(&topics), "/cam_head_f/stereo/video");
    }
}
