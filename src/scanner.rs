use crate::mcap_reader::{self,TopicDuration};
use rayon::prelude::*;
use serde::Serialize;
use std::{collections::BTreeSet,fs,path::{Path,PathBuf},time::Instant};
#[derive(Serialize)] #[serde(rename_all="camelCase")] pub struct Item{pub name:String,pub path:String,pub status:String,pub error_message:String,pub fin_files:Vec<String>,pub file_size:u64,pub global_duration_ns:u64,pub video_topics:Vec<TopicDuration>,#[serde(skip)] fin_path:Option<PathBuf>}
#[derive(Serialize)] #[serde(rename_all="camelCase")] pub struct Group{pub name:String,pub path:String,pub root_path:String,pub level:String,pub is_empty:bool,pub items:Vec<Item>}
#[derive(Serialize)] #[serde(rename_all="camelCase")] pub struct ResultData{pub root_path:String,pub level:String,pub elapsed_ms:u128,pub workers:usize,pub available_topics:Vec<String>,pub default_topic:String,pub groups:Vec<Group>}
fn fin(n:&str)->bool{n=="FIN.mcap"||n.ends_with(".FIN.mcap")}
fn base(p:&Path)->String{p.file_name().unwrap_or_default().to_string_lossy().to_string()}
// Directory planning records the FIN file once; scan_item never walks the directory again.
fn dirs(p: &Path) -> anyhow::Result<(Option<PathBuf>, Vec<PathBuf>)> {
    let mut fin_path = None;
    let mut children = Vec::new();
    for entry in fs::read_dir(p)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            children.push(entry.path());
        } else if kind.is_file() && fin_path.is_none() {
            let name = entry.file_name();
            if fin(&name.to_string_lossy()) {
                fin_path = Some(entry.path());
            }
        }
    }
    children.sort_by(|a, b| a.file_name().cmp(&b.file_name()));
    Ok((fin_path, children))
}

fn item(p: &Path, fin_path: Option<PathBuf>) -> Item {
    let fin_files = fin_path.as_ref().map(|path| vec![base(path)]).unwrap_or_default();
    Item {
        name: base(p),
        path: p.display().to_string(),
        status: String::new(),
        error_message: String::new(),
        fin_files,
        file_size: 0,
        global_duration_ns: 0,
        video_topics: Vec::new(),
        fin_path,
    }
}

fn plan(p: &Path) -> anyhow::Result<(String, Vec<Group>)> {
    let (direct_fin, children) = dirs(p)?;
    let name = base(p);
    if let Some(fin_path) = direct_fin {
        return Ok(("item".into(), vec![Group {
            name,
            path: p.display().to_string(),
            root_path: p.display().to_string(),
            level: "item".into(),
            is_empty: false,
            items: vec![item(p, Some(fin_path))],
        }]));
    }

    if children.is_empty() {
        return Ok(("batch".into(), vec![Group {
            name,
            path: p.display().to_string(),
            root_path: p.display().to_string(),
            level: "batch".into(),
            is_empty: true,
            items: vec![],
        }]));
    }

    let mut detail = Vec::with_capacity(children.len());
    let mut has_fin = false;
    let mut deep = false;
    for child in &children {
        let (child_fin, subdirs) = dirs(child)?;
        has_fin |= child_fin.is_some();
        deep |= !subdirs.is_empty();
        detail.push((child.clone(), child_fin, subdirs));
    }

    if has_fin || !deep {
        let items = detail.into_iter()
            .map(|(path, fin_path, _)| item(&path, fin_path))
            .collect();
        return Ok(("batch".into(), vec![Group {
            name,
            path: p.display().to_string(),
            root_path: p.display().to_string(),
            level: "batch".into(),
            is_empty: false,
            items,
        }]));
    }

    let mut groups = Vec::with_capacity(detail.len());
    for (group_path, _, subdirs) in detail {
        let mut items = Vec::with_capacity(subdirs.len());
        for subdir in &subdirs {
            let (fin_path, _) = dirs(subdir)?;
            items.push(item(subdir, fin_path));
        }
        groups.push(Group {
            name: base(&group_path),
            path: group_path.display().to_string(),
            root_path: p.display().to_string(),
            level: "root".into(),
            is_empty: items.is_empty(),
            items,
        });
    }
    Ok(("root".into(), groups))
}

fn scan_item(mut item: Item) -> Item {
    let Some(path) = item.fin_path.take() else {
        item.status = "missing_fin".into();
        item.error_message = "未找到 *.FIN.mcap".into();
        return item;
    };

    match mcap_reader::inspect(&path) {
        Err(error) => {
            item.status = "invalid_mcap".into();
            item.error_message = error.to_string();
        }
        Ok(stats) => {
            item.file_size = fs::metadata(&path).map(|metadata| metadata.len()).unwrap_or(0);
            item.global_duration_ns = stats.global_duration_ns;
            item.video_topics = stats.video_topics;
            if item.video_topics.is_empty() {
                item.status = "no_video_topic".into();
                item.error_message = "MCAP 中未识别到视频 topic".into();
            } else {
                item.status = "ok".into();
            }
        }
    }
    item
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
pub fn scan_many(paths: &[PathBuf], workers: usize) -> anyhow::Result<ResultData> {
    let start = Instant::now();
    let effective_workers = workers.max(1);
    let mut groups = Vec::new();
    let mut level = "multi".to_string();

    for path in paths {
        let root = path.canonicalize()?;
        if !root.is_dir() {
            anyhow::bail!("不是目录: {}", root.display());
        }
        let (detected_level, mut planned_groups) = plan(&root)?;
        if paths.len() == 1 {
            level = detected_level;
        }
        groups.append(&mut planned_groups);
    }

    // Flatten all groups into one task vector. Keep stable indices to restore the
    // original UI order after parallel scanning, without cloning completed Items.
    let mut tasks = Vec::<(usize, usize, Item)>::new();
    for (group_index, group) in groups.iter_mut().enumerate() {
        for (item_index, task) in std::mem::take(&mut group.items).into_iter().enumerate() {
            tasks.push((group_index, item_index, task));
        }
    }

    let mut slots: Vec<Vec<Option<Item>>> = groups.iter()
        .map(|group| (0..group.items.capacity().max(0)).map(|_| None).collect())
        .collect();
    // Group item vectors were moved out above; use the recorded task indices to size slots.
    for (group_index, item_index, _) in &tasks {
        if slots[*group_index].len() <= *item_index {
            slots[*group_index].resize_with(item_index + 1, || None);
        }
    }

    let scanned: Vec<(usize, usize, Item)> = if effective_workers > 1 && !tasks.is_empty() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(effective_workers)
            .build()?;
        pool.install(|| tasks.into_par_iter()
            .map(|(group, index, task)| (group, index, scan_item(task)))
            .collect())
    } else {
        tasks.into_iter()
            .map(|(group, index, task)| (group, index, scan_item(task)))
            .collect()
    };

    let mut topics = BTreeSet::new();
    for (group_index, item_index, scanned_item) in scanned {
        for topic in &scanned_item.video_topics {
            topics.insert(topic.topic.clone());
        }
        slots[group_index][item_index] = Some(scanned_item);
    }
    for (group, group_slots) in groups.iter_mut().zip(slots) {
        group.items = group_slots.into_iter().flatten().collect();
    }

    let available_topics: Vec<String> = topics.into_iter().collect();
    let default_topic = pick_default_topic(&available_topics);
    Ok(ResultData {
        root_path: paths.iter().map(|p| p.display().to_string()).collect::<Vec<_>>().join("; "),
        level,
        elapsed_ms: start.elapsed().as_millis(),
        workers: effective_workers,
        available_topics,
        default_topic,
        groups,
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

    #[test]
    fn multi_fin_topic_stats_match_go_aggregation() {
        let mut merged = std::collections::HashMap::new();
        let make = |first, end, duration, count| TopicDuration {
            channel_id: 1,
            topic: "/cam_head_f/video".into(),
            schema_name: "CompressedImage".into(),
            first_frame_ns: first,
            end_frame_ns: end,
            duration_ns: duration,
            frame_count: count,
        };
        merge_topic_stats(&mut merged, make(100, 200, 100, 2));
        merge_topic_stats(&mut merged, make(50, 300, 250, 3));
        let result = merged.get("/cam_head_f/video").unwrap();
        assert_eq!(result.first_frame_ns, 50);
        assert_eq!(result.end_frame_ns, 300);
        assert_eq!(result.duration_ns, 350);
        assert_eq!(result.frame_count, 5);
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
