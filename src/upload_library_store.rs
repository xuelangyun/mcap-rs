use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::Mutex,
};

use crate::uploader_library::{
    LibrarySnapshot, UploadDirectorySummary, scan_upload_library,
};

#[derive(Serialize, Deserialize)]
struct PersistedRoots {
    roots: Vec<String>,
}

pub struct UploadLibraryStore {
    state_path: PathBuf,
    roots: Mutex<Vec<String>>,
}

impl UploadLibraryStore {
    pub fn open(state_path: impl AsRef<Path>) -> Result<Self> {
        let state_path = state_path.as_ref().to_path_buf();
        if let Some(parent) = state_path.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("创建上传目录配置目录失败: {}", parent.display()))?;
        }
        let roots = match fs::read(&state_path) {
            Ok(bytes) => serde_json::from_slice::<PersistedRoots>(&bytes)
                .context("读取已挂载上传目录配置失败")?.roots,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error).context("读取已挂载上传目录配置失败"),
        };
        let store = Self { state_path, roots: Mutex::new(Vec::new()) };
        {
            let mut current = store.roots.lock().unwrap_or_else(|p| p.into_inner());
            for root in roots {
                if let Ok(path) = canonical_root(&root) {
                    if !current.iter().any(|existing| path_key(existing) == path_key(&path)) {
                        current.push(path);
                    }
                }
            }
        }
        Ok(store)
    }

    pub fn roots(&self) -> Vec<String> {
        self.roots.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn open_root(&self, raw: &str) -> Result<LibrarySnapshot> {
        let root = canonical_root(raw)?;
        let snapshot = scan_upload_library(Path::new(&root))?;
        self.replace_roots(vec![root])?;
        Ok(snapshot)
    }

    pub fn add_root(&self, raw: &str) -> Result<LibrarySnapshot> {
        let root = canonical_root(raw)?;
        let mut roots = self.roots();
        if !roots.iter().any(|existing| path_key(existing) == path_key(&root)) {
            roots.push(root);
        }
        let snapshot = self.scan_roots(&roots);
        self.replace_roots(roots)?;
        Ok(snapshot)
    }

    pub fn remove_root(&self, raw: &str) -> Result<LibrarySnapshot> {
        let key = path_key(raw);
        let roots = self.roots().into_iter()
            .filter(|root| path_key(root) != key)
            .collect::<Vec<_>>();
        let snapshot = self.scan_roots(&roots);
        self.replace_roots(roots)?;
        Ok(snapshot)
    }

    pub fn refresh(&self) -> LibrarySnapshot {
        self.scan_roots(&self.roots())
    }

    fn replace_roots(&self, roots: Vec<String>) -> Result<()> {
        let bytes = serde_json::to_vec_pretty(&PersistedRoots { roots: roots.clone() })?;
        let parent = self.state_path.parent().unwrap_or_else(|| Path::new("."));
        let mut temp = tempfile::NamedTempFile::new_in(parent)
            .context("创建上传目录配置临时文件失败")?;
        use std::io::Write;
        temp.write_all(&bytes).context("写入上传目录配置失败")?;
        temp.write_all(b"\n").context("写入上传目录配置换行失败")?;
        temp.as_file().sync_all().context("同步上传目录配置失败")?;
        temp.persist(&self.state_path)
            .map_err(|error| error.error)
            .context("保存上传目录配置失败")?;
        *self.roots.lock().unwrap_or_else(|p| p.into_inner()) = roots;
        Ok(())
    }

    fn scan_roots(&self, roots: &[String]) -> LibrarySnapshot {
        let mut combined = LibrarySnapshot {
            root: roots.first().cloned().unwrap_or_default(),
            fail_root: String::new(),
            directories: Vec::with_capacity(roots.len()),
            warnings: Vec::new(),
            episodes: Vec::new(),
        };
        let mut seen = BTreeSet::new();
        for root in roots {
            match scan_upload_library(Path::new(root)) {
                Ok(snapshot) => {
                    if combined.fail_root.is_empty() {
                        combined.fail_root = snapshot.fail_root.clone();
                    }
                    let mut summary = snapshot.directories.first().cloned().unwrap_or(
                        UploadDirectorySummary {
                            path: root.clone(),
                            name: Path::new(root).file_name().unwrap_or_default().to_string_lossy().into_owned(),
                            error: String::new(),
                            count: 0,
                            duplicates: 0,
                        },
                    );
                    for episode in snapshot.episodes {
                        if seen.insert(episode.id.clone()) {
                            combined.episodes.push(episode);
                            summary.count += 1;
                        } else {
                            summary.duplicates += 1;
                        }
                    }
                    combined.warnings.extend(snapshot.warnings);
                    combined.directories.push(summary);
                }
                Err(error) => {
                    combined.directories.push(UploadDirectorySummary {
                        path: root.clone(),
                        name: Path::new(root).file_name().unwrap_or_default().to_string_lossy().into_owned(),
                        error: error.to_string(),
                        count: 0,
                        duplicates: 0,
                    });
                    combined.warnings.push(format!("扫描上传目录 {root} 失败: {error}"));
                }
            }
        }
        combined.episodes.sort_by(|a, b| a.id.cmp(&b.id));
        combined
    }
}

fn canonical_root(raw: &str) -> Result<String> {
    if raw.trim().is_empty() {
        bail!("缺少上传采集根目录路径");
    }
    let path = Path::new(raw.trim()).canonicalize()
        .with_context(|| format!("访问上传采集根目录失败: {}", raw.trim()))?;
    if !path.is_dir() {
        bail!("请选择有效的上传采集根目录");
    }
    Ok(path.to_string_lossy().into_owned())
}

fn path_key(raw: &str) -> String {
    let normalized = raw.replace('\\', "/");
    if cfg!(windows) { normalized.to_lowercase() } else { normalized }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn roots_are_persisted_and_deduplicated() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("dataset");
        fs::create_dir(&root).unwrap();
        let state = temp.path().join("state").join("roots.json");
        let store = UploadLibraryStore::open(&state).unwrap();
        store.add_root(root.to_str().unwrap()).unwrap();
        store.add_root(root.to_str().unwrap()).unwrap();
        assert_eq!(store.roots().len(), 1);
        drop(store);
        let reopened = UploadLibraryStore::open(&state).unwrap();
        assert_eq!(reopened.roots().len(), 1);
    }

    #[test]
    fn remove_root_clears_persisted_mount() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("dataset");
        fs::create_dir(&root).unwrap();
        let state = temp.path().join("roots.json");
        let store = UploadLibraryStore::open(&state).unwrap();
        store.add_root(root.to_str().unwrap()).unwrap();
        store.remove_root(root.to_str().unwrap()).unwrap();
        assert!(store.roots().is_empty());
    }
}
