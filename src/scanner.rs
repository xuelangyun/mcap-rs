use crate::mcap_reader::{self,TopicDuration};
use rayon::prelude::*;
use serde::Serialize;
use std::{collections::BTreeSet,fs,path::{Path,PathBuf},time::Instant};
#[derive(Clone,Serialize)] #[serde(rename_all="camelCase")] pub struct Item{pub name:String,pub path:String,pub status:String,pub error_message:String,pub fin_files:Vec<String>,pub file_size:u64,pub global_duration_ns:u64,pub video_topics:Vec<TopicDuration>}
#[derive(Serialize)] #[serde(rename_all="camelCase")] pub struct Group{pub name:String,pub path:String,pub root_path:String,pub level:String,pub is_empty:bool,pub items:Vec<Item>}
#[derive(Serialize)] #[serde(rename_all="camelCase")] pub struct ResultData{pub root_path:String,pub level:String,pub elapsed_ms:u128,pub workers:usize,pub available_topics:Vec<String>,pub default_topic:String,pub groups:Vec<Group>}
fn fin(n:&str)->bool{n=="FIN.mcap"||n.ends_with(".FIN.mcap")}
fn base(p:&Path)->String{p.file_name().unwrap_or_default().to_string_lossy().to_string()}
fn dirs(p:&Path)->anyhow::Result<(bool,Vec<PathBuf>)>{let(mut f,mut d)=(false,Vec::new());for e in fs::read_dir(p)?{let e=e?;if e.file_type()?.is_dir(){d.push(e.path())}else if e.file_type()?.is_file()&&fin(&e.file_name().to_string_lossy()){f=true}}d.sort_by(|a,b|a.file_name().cmp(&b.file_name()));Ok((f,d))}
fn item(p:&Path)->Item{Item{name:base(p),path:p.display().to_string(),status:String::new(),error_message:String::new(),fin_files:vec![],file_size:0,global_duration_ns:0,video_topics:vec![]}}
fn plan(p:&Path)->anyhow::Result<(String,Vec<Group>)>{let(direct,children)=dirs(p)?;let name=base(p);if direct{return Ok(("item".into(),vec![Group{name,path:p.display().to_string(),root_path:p.display().to_string(),level:"item".into(),is_empty:false,items:vec![item(p)]}]))}if children.is_empty(){return Ok(("batch".into(),vec![Group{name,path:p.display().to_string(),root_path:p.display().to_string(),level:"batch".into(),is_empty:true,items:vec![]}]))}
 let mut detail=Vec::new();let(mut has_fin,mut deep)=(false,false);for c in &children{let(f,sub)=dirs(c)?;has_fin|=f;deep|=!sub.is_empty();detail.push((c.clone(),sub))}
 if has_fin||!deep{return Ok(("batch".into(),vec![Group{name,path:p.display().to_string(),root_path:p.display().to_string(),level:"batch".into(),is_empty:false,items:children.iter().map(|x|item(x)).collect()}]))}
 Ok(("root".into(),detail.into_iter().map(|(g,sub)|Group{name:base(&g),path:g.display().to_string(),root_path:p.display().to_string(),level:"root".into(),is_empty:sub.is_empty(),items:sub.iter().map(|x|item(x)).collect()}).collect()))
}
fn scan_item(mut i: Item) -> Item {
    let mut files = Vec::new();
    match fs::read_dir(&i.path) {
        Ok(rd) => {
            for entry in rd.flatten() {
                if entry.file_type().map(|t| t.is_file()).unwrap_or(false)
                    && fin(&entry.file_name().to_string_lossy())
                {
                    files.push(entry.path());
                }
            }
        }
        Err(e) => {
            i.status = "invalid_mcap".into();
            i.error_message = format!("读取目录失败: {e}");
            return i;
        }
    }
    files.sort();
    i.fin_files = files.iter().map(|p| base(p)).collect();

    if files.is_empty() {
        i.status = "missing_fin".into();
        i.error_message = "未找到 *.FIN.mcap".into();
        return i;
    }

    if files.len() == 1 {
        let path = &files[0];
        match mcap_reader::inspect(path) {
            Err(e) => {
                i.status = "invalid_mcap".into();
                i.error_message = e.to_string();
            }
            Ok(stats) => {
                if let Ok(meta) = fs::metadata(path) {
                    i.file_size = meta.len();
                }
                i.global_duration_ns = stats.global_duration_ns;
                i.video_topics = stats.video_topics;
                if i.video_topics.is_empty() {
                    i.status = "no_video_topic".into();
                    i.error_message = "MCAP 中未识别到视频 topic".into();
                } else {
                    i.status = "ok".into();
                }
            }
        }
        return i;
    }

    // 与 Go scanMultipleFinFiles 一致：只累计成功解析文件，按 Topic 合并。
    let mut merged = std::collections::HashMap::<String, TopicDuration>::new();
    let mut total_size = 0u64;
    let mut total_global_ns = 0u64;
    let mut parsed_count = 0usize;
    let mut failed = Vec::new();

    for path in &files {
        match mcap_reader::inspect(path) {
            Err(e) => failed.push(format!("{}: {}", base(path), e)),
            Ok(stats) => {
                parsed_count += 1;
                total_size = total_size.saturating_add(
                    fs::metadata(path).map(|m| m.len()).unwrap_or(0),
                );
                total_global_ns = total_global_ns.saturating_add(stats.global_duration_ns);

                for topic in stats.video_topics {
                    merge_topic_stats(&mut merged, topic);
                }
            }
        }
    }

    if parsed_count == 0 {
        i.status = "invalid_mcap".into();
        i.error_message = format!(
            "全部 {} 个 FIN.mcap 解析失败（{}）",
            files.len(),
            failed.join("; ")
        );
        return i;
    }

    i.file_size = total_size;
    i.global_duration_ns = total_global_ns;
    i.video_topics = merged.into_values().collect();
    i.video_topics.sort_by(|a, b| a.topic.cmp(&b.topic));
    i.status = "multi_fin".into();
    i.error_message = format!(
        "存在 {} 个 FIN.mcap 文件，已累加时长{}",
        files.len(),
        if failed.is_empty() {
            String::new()
        } else {
            format!("（部分失败: {}）", failed.join("; "))
        }
    );
    i
}
fn merge_topic_stats(
    merged: &mut std::collections::HashMap<String, TopicDuration>,
    topic: TopicDuration,
) {
    match merged.get_mut(&topic.topic) {
        None => {
            merged.insert(topic.topic.clone(), topic);
        }
        Some(current) => {
            if current.first_frame_ns == 0
                || (topic.first_frame_ns > 0 && topic.first_frame_ns < current.first_frame_ns)
            {
                current.first_frame_ns = topic.first_frame_ns;
            }
            current.end_frame_ns = current.end_frame_ns.max(topic.end_frame_ns);
            current.duration_ns = current.duration_ns.saturating_add(topic.duration_ns);
            current.frame_count = current.frame_count.saturating_add(topic.frame_count);
        }
    }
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

    // 与 Go 一致：先将所有分组中的条目展平，再由一个固定大小的 worker pool 扫描。
    // 避免每个 group 单独创建线程池，导致多个小 group 无法充分并行。
    let mut tasks = Vec::<(usize, usize, Item)>::new();
    for (group_index, group) in groups.iter_mut().enumerate() {
        for (item_index, item) in std::mem::take(&mut group.items).into_iter().enumerate() {
            tasks.push((group_index, item_index, item));
        }
    }

    let scanned: Vec<(usize, usize, Item)> = if effective_workers > 1 && !tasks.is_empty() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(effective_workers)
            .build()?;
        pool.install(|| {
            tasks.into_par_iter()
                .map(|(g, i, item)| (g, i, scan_item(item)))
                .collect()
        })
    } else {
        tasks.into_iter()
            .map(|(g, i, item)| (g, i, scan_item(item)))
            .collect()
    };

    let mut topics = BTreeSet::new();
    for (group_index, item_index, item) in scanned {
        for topic in &item.video_topics {
            topics.insert(topic.topic.clone());
        }
        groups[group_index].items.resize_with(item_index + 1, || item.clone());
        groups[group_index].items[item_index] = item;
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
