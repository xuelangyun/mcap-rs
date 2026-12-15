use anyhow::{Context, Result};
use rusqlite::{params, Connection};
use serde::Serialize;
use std::{path::Path, sync::Mutex, time::{SystemTime, UNIX_EPOCH}};

use crate::scanner::ResultData;

pub struct Store {
    connection: Mutex<Connection>,
    path: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Overview {
    pub total_count: i64,
    pub ok_count: i64,
    pub error_count: i64,
    pub total_duration_ns: i64,
    pub scan_runs: i64,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("创建 SQLite 数据库目录失败: {}", parent.display()))?;
        }
        let connection = Connection::open(path)
            .with_context(|| format!("打开 SQLite 数据库失败: {}", path.display()))?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        connection.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA foreign_keys=ON;
             CREATE TABLE IF NOT EXISTS scan_runs (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               root_path TEXT NOT NULL,
               total_count INTEGER NOT NULL DEFAULT 0,
               ok_count INTEGER NOT NULL DEFAULT 0,
               elapsed_ms INTEGER NOT NULL DEFAULT 0,
               created_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS episodes (
               episode_id TEXT PRIMARY KEY,
               path TEXT NOT NULL,
               group_name TEXT NOT NULL DEFAULT '',
               scan_status TEXT NOT NULL,
               fin_file TEXT NOT NULL DEFAULT '',
               file_size INTEGER NOT NULL DEFAULT 0,
               global_duration_ns INTEGER NOT NULL DEFAULT 0,
               primary_topic TEXT NOT NULL DEFAULT '',
               primary_duration_ns INTEGER NOT NULL DEFAULT 0,
               metadata_json TEXT NOT NULL DEFAULT '{}',
               task_dir TEXT NOT NULL DEFAULT '',
               task_code TEXT NOT NULL DEFAULT '',
               task_name TEXT NOT NULL DEFAULT '',
               qc_status TEXT NOT NULL DEFAULT 'pending',
               uploaded INTEGER NOT NULL DEFAULT 0,
               inspector_username TEXT NOT NULL DEFAULT '',
               device_sn TEXT NOT NULL DEFAULT '',
               operate_time TEXT NOT NULL DEFAULT '',
               operate_unix_ns INTEGER NOT NULL DEFAULT 0,
               operate_date TEXT NOT NULL DEFAULT '',
               operate_time_source TEXT NOT NULL DEFAULT '',
               operator_code TEXT NOT NULL DEFAULT '',
               operator_source TEXT NOT NULL DEFAULT '',
               matched_schedule_rule TEXT NOT NULL DEFAULT '',
               schedule_uncovered INTEGER NOT NULL DEFAULT 0,
               schedule_warning TEXT NOT NULL DEFAULT '',
               primary_frame_count INTEGER NOT NULL DEFAULT 0,
               first_seen_at INTEGER NOT NULL,
               last_seen_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_episodes_status ON episodes(scan_status);
             CREATE INDEX IF NOT EXISTS idx_episodes_path ON episodes(path);
             CREATE TABLE IF NOT EXISTS episode_video_topics (
               episode_id TEXT NOT NULL REFERENCES episodes(episode_id) ON DELETE CASCADE,
               topic TEXT NOT NULL,
               channel_id INTEGER NOT NULL,
               schema_name TEXT NOT NULL DEFAULT '',
               first_frame_ns INTEGER NOT NULL DEFAULT 0,
               end_frame_ns INTEGER NOT NULL DEFAULT 0,
               duration_ns INTEGER NOT NULL DEFAULT 0,
               frame_count INTEGER NOT NULL DEFAULT 0,
               PRIMARY KEY (episode_id, topic)
             );
             CREATE INDEX IF NOT EXISTS idx_video_topics_topic ON episode_video_topics(topic);"
        ).context("初始化 SQLite 数据表失败")?;
        let has_metadata_column: i64 = connection.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('episodes') WHERE name='metadata_json'",
            [],
            |row| row.get(0),
        )?;
        if has_metadata_column == 0 {
            connection.execute(
                "ALTER TABLE episodes ADD COLUMN metadata_json TEXT NOT NULL DEFAULT '{}'",
                [],
            )?;
        }
        // Add assignment columns to databases created by earlier Rust versions.
        for (name, definition) in [
            ("task_dir", "TEXT NOT NULL DEFAULT ''"),
            ("task_code", "TEXT NOT NULL DEFAULT ''"),
            ("task_name", "TEXT NOT NULL DEFAULT ''"),
            ("qc_status", "TEXT NOT NULL DEFAULT 'pending'"),
            ("uploaded", "INTEGER NOT NULL DEFAULT 0"),
            ("inspector_username", "TEXT NOT NULL DEFAULT ''"),
            ("device_sn", "TEXT NOT NULL DEFAULT ''"),
            ("operate_time", "TEXT NOT NULL DEFAULT ''"),
            ("operate_unix_ns", "INTEGER NOT NULL DEFAULT 0"),
            ("operate_date", "TEXT NOT NULL DEFAULT ''"),
            ("operate_time_source", "TEXT NOT NULL DEFAULT ''"),
            ("operator_code", "TEXT NOT NULL DEFAULT ''"),
            ("operator_source", "TEXT NOT NULL DEFAULT ''"),
            ("matched_schedule_rule", "TEXT NOT NULL DEFAULT ''"),
            ("schedule_uncovered", "INTEGER NOT NULL DEFAULT 0"),
            ("schedule_warning", "TEXT NOT NULL DEFAULT ''"),
            ("primary_frame_count", "INTEGER NOT NULL DEFAULT 0"),
        ] {
            let exists: i64 = connection.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('episodes') WHERE name=?1",
                [name],
                |row| row.get(0),
            )?;
            if exists == 0 {
                connection.execute_batch(&format!(
                    "ALTER TABLE episodes ADD COLUMN {name} {definition}"
                ))?;
            }
        }
        connection.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_episodes_operator ON episodes(operator_code);
             CREATE INDEX IF NOT EXISTS idx_episodes_operate_date ON episodes(operate_date);
             CREATE INDEX IF NOT EXISTS idx_episodes_task_code ON episodes(task_code);
             CREATE INDEX IF NOT EXISTS idx_episodes_qc_status ON episodes(qc_status);
             CREATE INDEX IF NOT EXISTS idx_episodes_schedule_uncovered ON episodes(schedule_uncovered);"
        )?;

        Ok(Self {
            connection: Mutex::new(connection),
            path: path.to_string_lossy().into_owned(),
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn count_episodes(&self) -> Result<i64> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.query_row("SELECT COUNT(*) FROM episodes", [], |row| row.get(0))?)
    }

    pub fn save_scan_result(&self, result: &ResultData) -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let mut connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let tx = connection.transaction()?;
        let total_count: usize = result.groups.iter().map(|g| g.items.len()).sum();
        let ok_count: usize = result.groups.iter()
            .flat_map(|g| &g.items)
            .filter(|item| item.status == "ok")
            .count();
        tx.execute(
            "INSERT INTO scan_runs(root_path,total_count,ok_count,elapsed_ms,created_at)
             VALUES(?1,?2,?3,?4,?5)",
            params![result.root_path, total_count as i64, ok_count as i64,
                result.elapsed_ms.min(i64::MAX as u128) as i64, now],
        )?;

        {
            let mut episode_stmt = tx.prepare(
                "INSERT INTO episodes(
                   episode_id,path,group_name,scan_status,fin_file,file_size,
                   global_duration_ns,primary_topic,primary_duration_ns,metadata_json,
                   task_dir,task_code,task_name,qc_status,uploaded,inspector_username,device_sn,
                   operate_time,operate_unix_ns,operate_date,operate_time_source,
                   operator_code,operator_source,matched_schedule_rule,schedule_uncovered,schedule_warning,
                   primary_frame_count,first_seen_at,last_seen_at
                 ) VALUES(
                   ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,
                   ?18,?19,?20,?21,?22,?23,?24,?25,?26,?27,?28,?28
                 )
                 ON CONFLICT(episode_id) DO UPDATE SET
                   path=excluded.path,group_name=excluded.group_name,
                   scan_status=excluded.scan_status,fin_file=excluded.fin_file,
                   file_size=excluded.file_size,global_duration_ns=excluded.global_duration_ns,
                   primary_topic=excluded.primary_topic,primary_duration_ns=excluded.primary_duration_ns,
                   metadata_json=excluded.metadata_json,
                   task_dir=excluded.task_dir,task_code=excluded.task_code,task_name=excluded.task_name,
                   qc_status=excluded.qc_status,uploaded=excluded.uploaded,
                   inspector_username=excluded.inspector_username,device_sn=excluded.device_sn,
                   operate_time=excluded.operate_time,operate_unix_ns=excluded.operate_unix_ns,
                   operate_date=excluded.operate_date,operate_time_source=excluded.operate_time_source,
                   operator_code=excluded.operator_code,operator_source=excluded.operator_source,
                   matched_schedule_rule=excluded.matched_schedule_rule,
                   schedule_uncovered=excluded.schedule_uncovered,schedule_warning=excluded.schedule_warning,
                   primary_frame_count=excluded.primary_frame_count,last_seen_at=excluded.last_seen_at"
            )?;
            let mut topic_stmt = tx.prepare(
                "INSERT INTO episode_video_topics(
                   episode_id,topic,channel_id,schema_name,first_frame_ns,end_frame_ns,duration_ns,frame_count
                 ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)"
            )?;

            for group in &result.groups {
                for item in &group.items {
                    let primary = item.video_topics.iter()
                        .find(|topic| topic.topic == result.default_topic)
                        .or_else(|| item.video_topics.first());
                    let primary_topic = primary.map(|topic| topic.topic.as_str()).unwrap_or("");
                    let primary_duration = primary.map(|topic| topic.duration_ns).unwrap_or(0);
                    let primary_frames = primary.map(|topic| topic.frame_count).unwrap_or(0);
                    let operate = item.qc_metadata.get("operateTime");
                    let operate_time = operate.and_then(|v| v.get("operateTime")).and_then(|v| v.as_str()).unwrap_or("");
                    let operate_unix_ns = operate.and_then(|v| v.get("operateUnixNs")).and_then(|v| v.as_i64()).unwrap_or(0);
                    let operate_date = operate.and_then(|v| v.get("operateDate")).and_then(|v| v.as_str()).unwrap_or("");
                    let operate_time_source = operate.and_then(|v| v.get("timeSource")).and_then(|v| v.as_str()).unwrap_or("");
                    let task_dir = Path::new(&item.path).parent()
                        .and_then(Path::file_name)
                        .map(|value| value.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    let task_info = item.qc_metadata.get("taskDir");
                    let task_code = task_info.and_then(|v| v.get("taskCode")).and_then(|v| v.as_str())
                        .filter(|value| !value.is_empty())
                        .or_else(|| item.qc_metadata.get("taskId").and_then(|v| v.as_str()))
                        .unwrap_or("");
                    let task_name = item.qc_metadata.get("taskName").and_then(|v| v.as_str()).unwrap_or("");
                    let qc_status = item.qc_metadata.get("qcStatus").and_then(|v| v.as_str()).unwrap_or("pending");
                    let uploaded = item.qc_metadata.get("uploaded").and_then(|v| v.as_bool()).unwrap_or(false);
                    let inspector_username = item.qc_metadata.get("inspector")
                        .and_then(|v| v.get("username")).and_then(|v| v.as_str()).unwrap_or("");
                    let device_sn = item.qc_metadata.get("meta")
                        .and_then(|v| v.get("device_sn")).and_then(|v| v.as_str()).unwrap_or("");
                    let operator_code = item.qc_metadata.get("operatorCode").and_then(|v| v.as_str()).unwrap_or("");
                    let operator_source = item.qc_metadata.get("operatorSource").and_then(|v| v.as_str()).unwrap_or("");
                    let matched_schedule_rule = item.qc_metadata.get("matchedScheduleRule").and_then(|v| v.as_str()).unwrap_or("");
                    let schedule_uncovered = item.qc_metadata.get("scheduleUncovered").and_then(|v| v.as_bool()).unwrap_or(false);
                    let schedule_warning = item.qc_metadata.get("scheduleWarning").and_then(|v| v.as_str()).unwrap_or("");
                    episode_stmt.execute(params![
                        item.name, item.path, group.name, item.status,
                        item.fin_files.first().map(String::as_str).unwrap_or(""),
                        item.file_size.min(i64::MAX as u64) as i64,
                        item.global_duration_ns.min(i64::MAX as u64) as i64,
                        primary_topic,
                        primary_duration.min(i64::MAX as u64) as i64,
                        serde_json::to_string(&item.qc_metadata)?,
                        task_dir, task_code, task_name, qc_status, if uploaded { 1i64 } else { 0i64 },
                        inspector_username, device_sn, operate_time, operate_unix_ns, operate_date,
                        operate_time_source, operator_code, operator_source, matched_schedule_rule,
                        if schedule_uncovered { 1i64 } else { 0i64 }, schedule_warning,
                        primary_frames.min(i64::MAX as u64) as i64, now
                    ])?;
                    tx.execute(
                        "DELETE FROM episode_video_topics WHERE episode_id=?1",
                        params![item.name],
                    )?;
                    for topic in &item.video_topics {
                        topic_stmt.execute(params![
                            item.name, topic.topic, topic.channel_id, topic.schema_name,
                            topic.first_frame_ns.min(i64::MAX as u64) as i64,
                            topic.end_frame_ns.min(i64::MAX as u64) as i64,
                            topic.duration_ns.min(i64::MAX as u64) as i64,
                            topic.frame_count.min(i64::MAX as u64) as i64
                        ])?;
                    }
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn overview(&self) -> Result<Overview> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut overview = connection.query_row(
            "SELECT COUNT(*),
                    COALESCE(SUM(CASE WHEN scan_status='ok' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN scan_status<>'ok' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(primary_duration_ns),0)
             FROM episodes",
            [],
            |row| Ok(Overview {
                total_count: row.get(0)?,
                ok_count: row.get(1)?,
                error_count: row.get(2)?,
                total_duration_ns: row.get(3)?,
                scan_runs: 0,
            }),
        )?;
        overview.scan_runs = connection.query_row("SELECT COUNT(*) FROM scan_runs", [], |row| row.get(0))?;
        Ok(overview)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn opens_database_and_initializes_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stats.sqlite");
        let store = Store::open(&path).unwrap();
        assert_eq!(store.count_episodes().unwrap(), 0);
        assert_eq!(store.overview().unwrap(), Overview::default());
        assert!(path.exists());
    }
}
