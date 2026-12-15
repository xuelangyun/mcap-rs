use anyhow::{Context, Result, bail};
use std::{
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};

pub const BUCKET_DATA_ORIGINAL: &str = "data_original";
pub const BUCKET_FAIL_DATA: &str = "fail_data";
pub const BUCKET_CUSTOM: &str = "custom";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanTarget {
    pub path: PathBuf,
    pub source_bucket: String,
}

fn path_key(path: &Path) -> String {
    let value = path.to_string_lossy().into_owned();
    if cfg!(windows) {
        value.to_lowercase()
    } else {
        value
    }
}

fn add_target(
    targets: &mut Vec<ScanTarget>,
    seen: &mut HashSet<String>,
    path: &Path,
    source_bucket: &str,
) -> Result<()> {
    let canonical = path
        .canonicalize()
        .with_context(|| format!("访问扫描目录失败: {}", path.display()))?;
    if !canonical.is_dir() {
        bail!("指定路径不是目录: {}", canonical.display());
    }

    let key = path_key(&canonical);
    if seen.insert(key) {
        targets.push(ScanTarget {
            path: canonical,
            source_bucket: source_bucket.to_owned(),
        });
    }
    Ok(())
}

fn is_existing_dir(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|metadata| metadata.is_dir())
}

fn name_is(path: &Path, expected: &str) -> bool {
    path.file_name()
        .is_some_and(|name| name.to_string_lossy().eq_ignore_ascii_case(expected))
}

fn infer_bucket(path: &Path) -> &'static str {
    for component in path.components() {
        let value = component.as_os_str().to_string_lossy();
        if value.eq_ignore_ascii_case(BUCKET_FAIL_DATA) {
            return BUCKET_FAIL_DATA;
        }
        if value.eq_ignore_ascii_case(BUCKET_DATA_ORIGINAL) {
            return BUCKET_DATA_ORIGINAL;
        }
    }
    BUCKET_CUSTOM
}

/// Expand user-selected directories into physical scan targets.
/// Selecting a storage root or a data_original subtree can also include its
/// matching fail_data sibling, unless the caller disables that behavior.
pub fn discover_scan_targets(raw_paths: &[String], auto_include_fail: bool) -> Result<Vec<ScanTarget>> {
    let mut targets = Vec::with_capacity(raw_paths.len() * 2);
    let mut seen = HashSet::with_capacity(raw_paths.len() * 2);

    for raw in raw_paths {
        let cleaned = raw
            .trim()
            .trim_matches('"')
            .trim_matches(char::from(39));
        if cleaned.is_empty() {
            continue;
        }

        let path = PathBuf::from(cleaned);
        let metadata = fs::metadata(&path)
            .with_context(|| format!("访问路径 {} 失败", path.display()))?;
        if !metadata.is_dir() {
            bail!("指定路径不是目录: {}", path.display());
        }

        // A storage root may contain both data_original and fail_data.
        let original_dir = path.join(BUCKET_DATA_ORIGINAL);
        let fail_dir = path.join(BUCKET_FAIL_DATA);
        let has_original = is_existing_dir(&original_dir);
        let has_fail = is_existing_dir(&fail_dir);
        if has_original || has_fail {
            if has_original {
                add_target(&mut targets, &mut seen, &original_dir, BUCKET_DATA_ORIGINAL)?;
            }
            if has_fail && (auto_include_fail || !has_original) {
                add_target(&mut targets, &mut seen, &fail_dir, BUCKET_FAIL_DATA)?;
            }
            continue;
        }

        let parent = path.parent().unwrap_or_else(|| Path::new(""));
        let grand_parent = parent.parent().unwrap_or_else(|| Path::new(""));
        let base_is_original = name_is(&path, BUCKET_DATA_ORIGINAL);
        let base_is_fail = name_is(&path, BUCKET_FAIL_DATA);
        let parent_is_original = name_is(parent, BUCKET_DATA_ORIGINAL);
        let parent_is_fail = name_is(parent, BUCKET_FAIL_DATA);
        let grand_parent_is_original = name_is(grand_parent, BUCKET_DATA_ORIGINAL);
        let grand_parent_is_fail = name_is(grand_parent, BUCKET_FAIL_DATA);

        if base_is_original {
            add_target(&mut targets, &mut seen, &path, BUCKET_DATA_ORIGINAL)?;
            if auto_include_fail {
                let sibling = parent.join(BUCKET_FAIL_DATA);
                if is_existing_dir(&sibling) {
                    add_target(&mut targets, &mut seen, &sibling, BUCKET_FAIL_DATA)?;
                }
            }
        } else if base_is_fail {
            add_target(&mut targets, &mut seen, &path, BUCKET_FAIL_DATA)?;
        } else if parent_is_original {
            // A selected task directory inside data_original.
            add_target(&mut targets, &mut seen, &path, BUCKET_DATA_ORIGINAL)?;
            if auto_include_fail {
                let sibling_task = grand_parent.join(BUCKET_FAIL_DATA).join(
                    path.file_name().unwrap_or_default(),
                );
                if is_existing_dir(&sibling_task) {
                    add_target(&mut targets, &mut seen, &sibling_task, BUCKET_FAIL_DATA)?;
                }
            }
        } else if parent_is_fail || grand_parent_is_fail {
            add_target(&mut targets, &mut seen, &path, BUCKET_FAIL_DATA)?;
        } else if grand_parent_is_original {
            // A selected data item inside data_original/task.
            add_target(&mut targets, &mut seen, &path, BUCKET_DATA_ORIGINAL)?;
            if auto_include_fail {
                let task_name = parent.file_name().unwrap_or_default();
                let item_name = path.file_name().unwrap_or_default();
                let sibling_item = grand_parent
                    .parent()
                    .unwrap_or_else(|| Path::new(""))
                    .join(BUCKET_FAIL_DATA)
                    .join(task_name)
                    .join(item_name);
                if is_existing_dir(&sibling_item) {
                    add_target(&mut targets, &mut seen, &sibling_item, BUCKET_FAIL_DATA)?;
                }
            }
        } else {
            add_target(&mut targets, &mut seen, &path, infer_bucket(&path))?;
        }
    }

    if targets.is_empty() {
        bail!("未发现有效的扫描目录");
    }
    Ok(targets)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(label: &str) -> PathBuf {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "mcap-rs-discover-{label}-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn selecting_storage_root_links_both_buckets_by_default() {
        let root = temp_root("storage-root");
        fs::create_dir_all(root.join(BUCKET_DATA_ORIGINAL).join("task-1")).unwrap();
        fs::create_dir_all(root.join(BUCKET_FAIL_DATA).join("task-1")).unwrap();

        let targets = discover_scan_targets(&[root.to_string_lossy().into_owned()], true).unwrap();
        assert_eq!(targets.len(), 2);
        assert_eq!(targets[0].path, root.join(BUCKET_DATA_ORIGINAL).canonicalize().unwrap());
        assert_eq!(targets[0].source_bucket, BUCKET_DATA_ORIGINAL);
        assert_eq!(targets[1].path, root.join(BUCKET_FAIL_DATA).canonicalize().unwrap());
        assert_eq!(targets[1].source_bucket, BUCKET_FAIL_DATA);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn selecting_storage_root_can_disable_fail_bucket() {
        let root = temp_root("no-fail");
        fs::create_dir_all(root.join(BUCKET_DATA_ORIGINAL)).unwrap();
        fs::create_dir_all(root.join(BUCKET_FAIL_DATA)).unwrap();

        let targets = discover_scan_targets(&[root.to_string_lossy().into_owned()], false).unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].source_bucket, BUCKET_DATA_ORIGINAL);
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn selecting_data_original_task_links_same_fail_task() {
        let root = temp_root("task-link");
        let original_task = root.join(BUCKET_DATA_ORIGINAL).join("task-1");
        let fail_task = root.join(BUCKET_FAIL_DATA).join("task-1");
        fs::create_dir_all(&original_task).unwrap();
        fs::create_dir_all(&fail_task).unwrap();

        let targets = discover_scan_targets(
            &[original_task.to_string_lossy().into_owned()],
            true,
        )
        .unwrap();
        assert_eq!(targets.len(), 2);
        assert_eq!(targets[0].source_bucket, BUCKET_DATA_ORIGINAL);
        assert_eq!(targets[1].source_bucket, BUCKET_FAIL_DATA);
        assert_eq!(targets[1].path, fail_task.canonicalize().unwrap());
        let _ = fs::remove_dir_all(root);
    }


    #[test]
    fn selecting_data_original_item_links_matching_fail_item() {
        let root = temp_root("item-link");
        let original_item = root.join(BUCKET_DATA_ORIGINAL).join("task-1").join("item-1");
        let fail_item = root.join(BUCKET_FAIL_DATA).join("task-1").join("item-1");
        fs::create_dir_all(&original_item).unwrap();
        fs::create_dir_all(&fail_item).unwrap();

        let targets = discover_scan_targets(
            &[original_item.to_string_lossy().into_owned()],
            true,
        )
        .unwrap();
        assert_eq!(targets.len(), 2);
        assert_eq!(targets[0].source_bucket, BUCKET_DATA_ORIGINAL);
        assert_eq!(targets[1].source_bucket, BUCKET_FAIL_DATA);
        assert_eq!(targets[1].path, fail_item.canonicalize().unwrap());
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn selecting_fail_bucket_does_not_add_data_original() {
        let root = temp_root("fail-only");
        let original = root.join(BUCKET_DATA_ORIGINAL);
        let fail = root.join(BUCKET_FAIL_DATA);
        fs::create_dir_all(&original).unwrap();
        fs::create_dir_all(&fail).unwrap();

        let targets = discover_scan_targets(&[fail.to_string_lossy().into_owned()], true).unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].source_bucket, BUCKET_FAIL_DATA);
        let _ = fs::remove_dir_all(root);
    }
}
