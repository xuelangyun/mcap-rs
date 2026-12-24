use anyhow::{Context, Result};
use chrono::TimeZone;
use rusqlite::{params, params_from_iter, types::Value as SqlValue, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Mutex, time::{SystemTime, UNIX_EPOCH}};

use crate::{mcap_reader::TopicDuration, scanner::ResultData, schedule};

fn timestamp_to_local_rfc3339(timestamp: i64) -> String {
    chrono::Local
        .timestamp_opt(timestamp, 0)
        .single()
        .map(|value| value.to_rfc3339())
        .unwrap_or_default()
}

pub struct Store {
    connection: Mutex<Connection>,
    path: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadRecord {
    pub source_id: String,
    pub episode_id: String,
    pub task_dir: String,
    pub owner_id: String,
    pub upload_id: String,
    pub review_id: String,
    pub bucket: String,
    pub region: String,
    pub endpoint: String,
    pub prefix: String,
    pub status: String,
    pub resumed: bool,
    pub file_count: i64,
    pub total_bytes: i64,
    pub duration_seconds: f64,
    pub elapsed_ms: i64,
    pub meta_json: String,
    pub qc_record_json: String,
    pub manifest_json: String,
    pub receipt_json: String,
    pub error_message: String,
    pub started_at: String,
    pub completed_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadTaskRecord {
    pub owner_id: String,
    pub source_id: String,
    pub episode_id: String,
    pub status: String,
    pub upload_id: String,
    pub prefix: String,
    pub progress: f64,
    pub transferred_bytes: i64,
    pub total_bytes: i64,
    pub speed_bytes_per_sec: f64,
    pub current_file: String,
    pub part_size: i64,
    pub part_count: i64,
    pub part_parallel: i64,
    pub error_message: String,
    pub recovery_note: String,
    pub retry_at_unix_ms: i64,
    pub retry_count: i64,
    pub manual_retry_only: bool,
    pub completed_at: String,
    pub updated_at: String,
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

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestSummary {
    pub scan_run_id: i64,
    pub total_scanned: usize,
    pub inserted_count: usize,
    pub updated_count: usize,
    pub cache_hit_count: usize,
    pub error_count: usize,
    pub schedule_source: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct StatsFilter {
    pub date_from: String,
    pub date_to: String,
    pub operator_code: String,
    pub task_code: String,
    pub qc_status: String,
    pub scan_status: String,
    pub uploaded: String,
    pub keyword: String,
    pub only_uncovered: bool,
    pub page: usize,
    pub page_size: usize,
    pub sort_by: String,
    pub sort_order: String,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsKpi {
    pub total_count: i64,
    pub total_duration_ns: i64,
    pub pass_count: i64,
    pub pass_duration_ns: i64,
    pub fail_count: i64,
    pub fail_duration_ns: i64,
    pub pending_count: i64,
    pub pending_duration_ns: i64,
    pub uploaded_count: i64,
    pub uploaded_duration_ns: i64,
    pub inspected_pass_rate: f64,
    pub total_pass_ratio: f64,
    pub operator_count: i64,
    pub task_count: i64,
    pub schedule_uncovered_count: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OperatorSummaryRow {
    pub operator_code: String,
    pub total_count: i64,
    pub total_duration_ns: i64,
    pub pass_count: i64,
    pub pass_duration_ns: i64,
    pub fail_count: i64,
    pub fail_duration_ns: i64,
    pub pending_count: i64,
    pub pending_duration_ns: i64,
    pub uploaded_count: i64,
    pub uploaded_duration_ns: i64,
    pub inspected_pass_rate: f64,
    pub total_pass_ratio: f64,
    pub work_days: i64,
    pub task_count: i64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DailyOperatorRow {
    pub operator_code: String,
    pub operate_date: String,
    pub total_count: i64,
    pub total_duration_ns: i64,
    pub pass_count: i64,
    pub pass_duration_ns: i64,
    pub fail_count: i64,
    pub fail_duration_ns: i64,
    pub pending_count: i64,
    pub pending_duration_ns: i64,
    pub inspected_pass_rate: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DailyOperatorResponse {
    pub rows: Vec<DailyOperatorRow>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsFilterOptions {
    pub operators: Vec<String>,
    pub tasks: Vec<String>,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsSummaryResponse {
    pub kpi: StatsKpi,
    pub operators: Vec<OperatorSummaryRow>,
    pub options: StatsFilterOptions,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsEpisodeItem {
    pub episode_id: String,
    pub relative_path: String,
    pub source_bucket: String,
    pub task_dir: String,
    pub task_code: String,
    pub task_name: String,
    pub operate_time: String,
    pub operate_date: String,
    pub operator_code: String,
    pub operator_source: String,
    pub scan_status: String,
    pub qc_status: String,
    pub uploaded: bool,
    pub upload_completed_at: String,
    pub primary_topic: String,
    pub primary_duration_ns: i64,
    pub primary_frame_count: i64,
    pub fin_file_size: i64,
    pub inspector_username: String,
    pub schedule_warning: String,
    pub last_seen_at: String,
}

#[derive(Clone, Debug, Default)]
pub struct StatsExportRow {
    pub episode_id: String,
    pub task_dir: String,
    pub task_code: String,
    pub task_name: String,
    pub site_code: String,
    pub operate_time: String,
    pub operate_date: String,
    pub operator_code: String,
    pub matched_schedule_rule: String,
    pub schedule_warning: String,
    pub dir_operator_suffix: String,
    pub qc_status: String,
    pub qc_status_source: String,
    pub uploaded: bool,
    pub primary_topic: String,
    pub primary_duration_ns: i64,
    pub primary_frame_count: i64,
    pub global_duration_ns: i64,
    pub qc_duration_seconds: f64,
    pub scan_status: String,
    pub scan_error: String,
    pub primary_fin_file: String,
    pub fin_file_size: i64,
    pub inspector_username: String,
    pub inspector_supplier: String,
    pub inspection_started_at: String,
    pub inspection_ended_at: String,
    pub upload_id: String,
    pub upload_prefix: String,
    pub upload_completed_at: String,
    pub device_sn: String,
    pub robot_id: String,
    pub scene_name: String,
    pub first_seen_at: String,
    pub last_seen_at: String,
}

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatsEpisodeResponse {
    pub total: i64,
    pub page: usize,
    pub page_size: usize,
    pub items: Vec<StatsEpisodeItem>,
}

fn log_episode_status_change(
    tx: &Transaction<'_>,
    episode_id: &str,
    old_qc_status: &str,
    new_qc_status: &str,
    old_operator_code: &str,
    new_operator_code: &str,
    old_relative_path: &str,
    new_relative_path: &str,
    changed_at: i64,
) -> Result<()> {
    if old_qc_status != new_qc_status
        || old_operator_code != new_operator_code
        || old_relative_path != new_relative_path
    {
        tx.execute(
            "INSERT INTO episode_status_logs(
                episode_id,old_qc_status,new_qc_status,old_operator_code,new_operator_code,
                old_relative_path,new_relative_path,changed_at
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![
                episode_id, old_qc_status, new_qc_status, old_operator_code,
                new_operator_code, old_relative_path, new_relative_path, changed_at
            ],
        )?;
    }
    Ok(())
}

fn json_text<'a>(value: &'a serde_json::Value, path: &[&str]) -> &'a str {
    let mut current = value;
    for key in path {
        let Some(next) = current.get(*key) else { return ""; };
        current = next;
    }
    current.as_str().unwrap_or("")
}

fn backfill_stats_columns(connection: &Connection) -> Result<()> {
    let records = {
        let mut statement = connection.prepare(
            "SELECT episode_id,path,metadata_json,primary_topic FROM episodes"
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()?
    };

    let mut update = connection.prepare(
        "UPDATE episodes SET
            task_dir=CASE WHEN task_dir='' THEN ?2 ELSE task_dir END,
            task_code=CASE WHEN task_code='' THEN ?3 ELSE task_code END,
            task_name=CASE WHEN task_name='' THEN ?4 ELSE task_name END,
            qc_status=CASE WHEN qc_status='pending' THEN ?5 ELSE qc_status END,
            uploaded=CASE WHEN uploaded=0 THEN ?6 ELSE uploaded END,
            inspector_username=CASE WHEN inspector_username='' THEN ?7 ELSE inspector_username END,
            device_sn=CASE WHEN device_sn='' THEN ?8 ELSE device_sn END,
            operate_time=CASE WHEN operate_time='' THEN ?9 ELSE operate_time END,
            operate_unix_ns=CASE WHEN operate_unix_ns=0 THEN ?10 ELSE operate_unix_ns END,
            operate_date=CASE WHEN operate_date='' THEN ?11 ELSE operate_date END,
            operate_time_source=CASE WHEN operate_time_source='' THEN ?12 ELSE operate_time_source END,
            operator_code=CASE WHEN operator_code='' THEN ?13 ELSE operator_code END,
            operator_source=CASE WHEN operator_source='' THEN ?14 ELSE operator_source END,
            matched_schedule_rule=CASE WHEN matched_schedule_rule='' THEN ?15 ELSE matched_schedule_rule END,
            schedule_uncovered=CASE WHEN schedule_uncovered=0 THEN ?16 ELSE schedule_uncovered END,
            schedule_warning=CASE WHEN schedule_warning='' THEN ?17 ELSE schedule_warning END,
            primary_frame_count=CASE WHEN primary_frame_count=0 THEN
                COALESCE((SELECT frame_count FROM episode_video_topics
                          WHERE episode_id=?1 AND topic=?18),0)
                ELSE primary_frame_count END
         WHERE episode_id=?1"
    )?;

    for (episode_id, path, metadata_json, primary_topic) in records {
        let metadata: serde_json::Value = serde_json::from_str(&metadata_json).unwrap_or_default();
        let operate = metadata.get("operateTime").cloned().unwrap_or_default();
        let task_dir = Path::new(&path).parent()
            .and_then(Path::file_name)
            .map(|value| value.to_string_lossy().into_owned())
            .unwrap_or_default();
        let task_code = json_text(&metadata, &["taskDir", "taskCode"]);
        let task_code = if task_code.is_empty() {
            json_text(&metadata, &["taskId"])
        } else { task_code };
        let qc_status = {
            let value = json_text(&metadata, &["qcStatus"]);
            if value.is_empty() { "pending" } else { value }
        };
        let uploaded = metadata.get("uploaded").and_then(serde_json::Value::as_bool).unwrap_or(false);
        let schedule_uncovered = metadata.get("scheduleUncovered")
            .and_then(serde_json::Value::as_bool).unwrap_or(false);
        let operate_unix_ns = operate.get("operateUnixNs")
            .and_then(serde_json::Value::as_i64).unwrap_or(0);
        update.execute(params![
            episode_id,
            task_dir,
            task_code,
            json_text(&metadata, &["taskName"]),
            qc_status,
            if uploaded { 1i64 } else { 0i64 },
            json_text(&metadata, &["inspector", "username"]),
            json_text(&metadata, &["meta", "device_sn"]),
            json_text(&operate, &["operateTime"]),
            operate_unix_ns,
            json_text(&operate, &["operateDate"]),
            json_text(&operate, &["timeSource"]),
            json_text(&metadata, &["operatorCode"]),
            json_text(&metadata, &["operatorSource"]),
            json_text(&metadata, &["matchedScheduleRule"]),
            if schedule_uncovered { 1i64 } else { 0i64 },
            json_text(&metadata, &["scheduleWarning"]),
            primary_topic
        ])?;
    }
    Ok(())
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
               schedule_source TEXT NOT NULL DEFAULT '',
               total_count INTEGER NOT NULL DEFAULT 0,
               ok_count INTEGER NOT NULL DEFAULT 0,
               inserted_count INTEGER NOT NULL DEFAULT 0,
               updated_count INTEGER NOT NULL DEFAULT 0,
               cache_hit_count INTEGER NOT NULL DEFAULT 0,
               error_count INTEGER NOT NULL DEFAULT 0,
               elapsed_ms INTEGER NOT NULL DEFAULT 0,
               created_at INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS episode_status_logs (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               episode_id TEXT NOT NULL,
               old_qc_status TEXT NOT NULL DEFAULT '',
               new_qc_status TEXT NOT NULL DEFAULT '',
               old_operator_code TEXT NOT NULL DEFAULT '',
               new_operator_code TEXT NOT NULL DEFAULT '',
               old_relative_path TEXT NOT NULL DEFAULT '',
               new_relative_path TEXT NOT NULL DEFAULT '',
               changed_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_episode_status_logs_ep ON episode_status_logs(episode_id);
             CREATE TABLE IF NOT EXISTS episodes (
               episode_id TEXT PRIMARY KEY,
               path TEXT NOT NULL,
               source_bucket TEXT NOT NULL DEFAULT '',
               group_name TEXT NOT NULL DEFAULT '',
               scan_status TEXT NOT NULL,
               scan_error TEXT NOT NULL DEFAULT '',
               fin_file TEXT NOT NULL DEFAULT '',
               fin_files_json TEXT NOT NULL DEFAULT '[]',
               file_size INTEGER NOT NULL DEFAULT 0,
               fin_mtime_ns INTEGER NOT NULL DEFAULT 0,
               global_start_ns INTEGER NOT NULL DEFAULT 0,
               global_end_ns INTEGER NOT NULL DEFAULT 0,
               global_duration_ns INTEGER NOT NULL DEFAULT 0,
               total_messages INTEGER NOT NULL DEFAULT 0,
               video_topic_count INTEGER NOT NULL DEFAULT 0,
               primary_topic TEXT NOT NULL DEFAULT '',
               primary_duration_ns INTEGER NOT NULL DEFAULT 0,
               metadata_json TEXT NOT NULL DEFAULT '{}',
               task_dir TEXT NOT NULL DEFAULT '',
               task_code TEXT NOT NULL DEFAULT '',
               site_code TEXT NOT NULL DEFAULT '',
               dir_operator_suffix TEXT NOT NULL DEFAULT '',
               task_name TEXT NOT NULL DEFAULT '',
               qc_status TEXT NOT NULL DEFAULT 'pending',
               uploaded INTEGER NOT NULL DEFAULT 0,
               has_upload_receipt INTEGER NOT NULL DEFAULT 0,
               upload_status TEXT NOT NULL DEFAULT '',
               upload_id TEXT NOT NULL DEFAULT '',
               upload_prefix TEXT NOT NULL DEFAULT '',
               upload_completed_at TEXT NOT NULL DEFAULT '',
               upload_final_file TEXT NOT NULL DEFAULT '',
               upload_final_size INTEGER NOT NULL DEFAULT 0,
               upload_record_sha256 TEXT NOT NULL DEFAULT '',
               upload_receipt_raw TEXT NOT NULL DEFAULT '',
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
             CREATE TABLE IF NOT EXISTS schedule_rules (
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               work_date TEXT NOT NULL DEFAULT '',
               operator_code TEXT NOT NULL,
               start_minute INTEGER NOT NULL,
               end_minute INTEGER NOT NULL,
               start_text TEXT NOT NULL,
               end_text TEXT NOT NULL,
               source TEXT NOT NULL DEFAULT 'manual',
               note TEXT NOT NULL DEFAULT '',
               updated_at TEXT NOT NULL DEFAULT ''
             );
             CREATE INDEX IF NOT EXISTS idx_schedule_rules_date_op
               ON schedule_rules(work_date, operator_code);
             CREATE TABLE IF NOT EXISTS episode_video_topics (
               episode_id TEXT NOT NULL REFERENCES episodes(episode_id) ON DELETE CASCADE,
               topic TEXT NOT NULL,
               channel_id INTEGER NOT NULL,
               schema_name TEXT NOT NULL DEFAULT '',
               first_frame_ns INTEGER NOT NULL DEFAULT 0,
               end_frame_ns INTEGER NOT NULL DEFAULT 0,
               duration_ns INTEGER NOT NULL DEFAULT 0,
               frame_count INTEGER NOT NULL DEFAULT 0,
               is_primary INTEGER NOT NULL DEFAULT 0,
               PRIMARY KEY (episode_id, topic)
             );
             CREATE INDEX IF NOT EXISTS idx_video_topics_topic ON episode_video_topics(topic);"
        ).context("初始化 SQLite 数据表失败")?;
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS upload_review_sync (
                owner_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                last_error TEXT NOT NULL DEFAULT '',
                updated_at INTEGER NOT NULL,
                PRIMARY KEY(owner_id, source_id)
             );
             CREATE INDEX IF NOT EXISTS idx_upload_review_sync_status
               ON upload_review_sync(owner_id, status, updated_at);
             CREATE TABLE IF NOT EXISTS upload_tasks (
                owner_id TEXT NOT NULL,
                source_id TEXT NOT NULL,
                episode_id TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'queued',
                upload_id TEXT NOT NULL DEFAULT '',
                prefix TEXT NOT NULL DEFAULT '',
                progress REAL NOT NULL DEFAULT 0,
                transferred_bytes INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER NOT NULL DEFAULT 0,
                speed_bytes_per_sec REAL NOT NULL DEFAULT 0,
                current_file TEXT NOT NULL DEFAULT '',
                part_size INTEGER NOT NULL DEFAULT 0,
                part_count INTEGER NOT NULL DEFAULT 0,
                part_parallel INTEGER NOT NULL DEFAULT 0,
                error_message TEXT NOT NULL DEFAULT '',
                recovery_note TEXT NOT NULL DEFAULT '',
                retry_at_unix_ms INTEGER NOT NULL DEFAULT 0,
                retry_count INTEGER NOT NULL DEFAULT 0,
                manual_retry_only INTEGER NOT NULL DEFAULT 0,
                completed_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT '',
                PRIMARY KEY(owner_id, source_id)
             );
             CREATE INDEX IF NOT EXISTS idx_upload_tasks_owner_status
               ON upload_tasks(owner_id, status, updated_at);
             CREATE TABLE IF NOT EXISTS upload_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                source_id TEXT NOT NULL DEFAULT '',
                episode_id TEXT NOT NULL,
                task_dir TEXT NOT NULL DEFAULT '',
                user_id TEXT NOT NULL DEFAULT '',
                upload_id TEXT NOT NULL DEFAULT '',
                review_id TEXT NOT NULL DEFAULT '',
                bucket TEXT NOT NULL DEFAULT '',
                region TEXT NOT NULL DEFAULT '',
                endpoint TEXT NOT NULL DEFAULT '',
                prefix TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT '',
                resumed INTEGER NOT NULL DEFAULT 0,
                file_count INTEGER NOT NULL DEFAULT 0,
                total_bytes INTEGER NOT NULL DEFAULT 0,
                duration_seconds REAL NOT NULL DEFAULT 0,
                elapsed_ms INTEGER NOT NULL DEFAULT 0,
                meta_json TEXT NOT NULL DEFAULT '',
                qc_record_json TEXT NOT NULL DEFAULT '',
                manifest_json TEXT NOT NULL DEFAULT '',
                receipt_json TEXT NOT NULL DEFAULT '',
                error_message TEXT NOT NULL DEFAULT '',
                started_at TEXT NOT NULL DEFAULT '',
                completed_at TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL DEFAULT ''
             );

             CREATE INDEX IF NOT EXISTS idx_upload_records_episode ON upload_records(episode_id);
             CREATE INDEX IF NOT EXISTS idx_upload_records_upload_id ON upload_records(upload_id);
             CREATE INDEX IF NOT EXISTS idx_upload_records_user_started
               ON upload_records(user_id, started_at DESC);
             CREATE TABLE IF NOT EXISTS upload_metadata_backups (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                episode_id TEXT NOT NULL DEFAULT '',
                directory_hash TEXT NOT NULL,
                backup_kind TEXT NOT NULL DEFAULT 'pending_save',
                status TEXT NOT NULL DEFAULT 'pending',
                before_meta_json TEXT NOT NULL DEFAULT '',
                before_qc_json TEXT NOT NULL DEFAULT '',
                after_meta_json TEXT NOT NULL DEFAULT '',
                after_qc_json TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL,
                updated_at INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_upload_metadata_backups_pending
               ON upload_metadata_backups(directory_hash, backup_kind, status, id);"
        ).context("初始化云端质检同步队列表失败")?;
        // Upload history belongs to a cloud account. The legacy two-column
        // index incorrectly made sessions globally unique across all accounts.
        connection.execute_batch(
            "DROP INDEX IF EXISTS idx_upload_records_source_upload;
             CREATE UNIQUE INDEX IF NOT EXISTS idx_upload_records_owner_source_upload
               ON upload_records(user_id, source_id, upload_id);"
        ).context("迁移上传历史账号隔离索引失败")?;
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
        for (name, definition) in [
            ("schedule_source", "TEXT NOT NULL DEFAULT ''"),
            ("inserted_count", "INTEGER NOT NULL DEFAULT 0"),
            ("updated_count", "INTEGER NOT NULL DEFAULT 0"),
            ("cache_hit_count", "INTEGER NOT NULL DEFAULT 0"),
            ("error_count", "INTEGER NOT NULL DEFAULT 0"),
        ] {
            let exists: i64 = connection.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('scan_runs') WHERE name=?1",
                [name],
                |row| row.get(0),
            )?;
            if exists == 0 {
                connection.execute_batch(&format!("ALTER TABLE scan_runs ADD COLUMN {name} {definition}"))?;
            }
        }

        // Add assignment columns to databases created by earlier Rust versions.
        let mut needs_stats_backfill = false;
        for (name, definition) in [
            ("source_bucket", "TEXT NOT NULL DEFAULT ''"),
            ("fin_mtime_ns", "INTEGER NOT NULL DEFAULT 0"),
            ("scan_error", "TEXT NOT NULL DEFAULT ''"),
            ("fin_files_json", "TEXT NOT NULL DEFAULT '[]'"),
            ("global_start_ns", "INTEGER NOT NULL DEFAULT 0"),
            ("global_end_ns", "INTEGER NOT NULL DEFAULT 0"),
            ("total_messages", "INTEGER NOT NULL DEFAULT 0"),
            ("video_topic_count", "INTEGER NOT NULL DEFAULT 0"),
            ("site_code", "TEXT NOT NULL DEFAULT ''"),
            ("dir_operator_suffix", "TEXT NOT NULL DEFAULT ''"),
            ("task_dir", "TEXT NOT NULL DEFAULT ''"),
            ("task_code", "TEXT NOT NULL DEFAULT ''"),
            ("task_name", "TEXT NOT NULL DEFAULT ''"),
            ("qc_status", "TEXT NOT NULL DEFAULT 'pending'"),
            ("uploaded", "INTEGER NOT NULL DEFAULT 0"),
            ("has_upload_receipt", "INTEGER NOT NULL DEFAULT 0"),
            ("upload_status", "TEXT NOT NULL DEFAULT ''"),
            ("upload_id", "TEXT NOT NULL DEFAULT ''"),
            ("upload_prefix", "TEXT NOT NULL DEFAULT ''"),
            ("upload_completed_at", "TEXT NOT NULL DEFAULT ''"),
            ("upload_final_file", "TEXT NOT NULL DEFAULT ''"),
            ("upload_final_size", "INTEGER NOT NULL DEFAULT 0"),
            ("upload_record_sha256", "TEXT NOT NULL DEFAULT ''"),
            ("upload_receipt_raw", "TEXT NOT NULL DEFAULT ''"),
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
                if matches!(name, "task_dir" | "task_code" | "qc_status" | "uploaded" | "primary_frame_count") {
                    needs_stats_backfill = true;
                }
                connection.execute_batch(&format!(
                    "ALTER TABLE episodes ADD COLUMN {name} {definition}"
                ))?;
            }
        }
        let has_primary_topic_column: i64 = connection.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('episode_video_topics') WHERE name='is_primary'",
            [],
            |row| row.get(0),
        )?;
        if has_primary_topic_column == 0 {
            connection.execute(
                "ALTER TABLE episode_video_topics ADD COLUMN is_primary INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        connection.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_episodes_operator ON episodes(operator_code);
             CREATE INDEX IF NOT EXISTS idx_episodes_operate_date ON episodes(operate_date);
             CREATE INDEX IF NOT EXISTS idx_episodes_task_code ON episodes(task_code);
             CREATE INDEX IF NOT EXISTS idx_episodes_qc_status ON episodes(qc_status);
             CREATE INDEX IF NOT EXISTS idx_episodes_schedule_uncovered ON episodes(schedule_uncovered);"
        )?;
        if needs_stats_backfill {
            backfill_stats_columns(&connection)?;
        }

        Ok(Self {
            connection: Mutex::new(connection),
            path: path.to_string_lossy().into_owned(),
        })
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn load_upload_tasks(&self, owner_id: &str) -> Result<Vec<UploadTaskRecord>> {
        if owner_id.trim().is_empty() {
            return Ok(Vec::new());
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut statement = connection.prepare(
            "SELECT owner_id, source_id, episode_id, status, upload_id, prefix,
                    progress, transferred_bytes, total_bytes, speed_bytes_per_sec,
                    current_file, part_size, part_count, part_parallel,
                    error_message, recovery_note, retry_at_unix_ms, retry_count,
                    manual_retry_only, completed_at, updated_at
             FROM upload_tasks WHERE owner_id=?1 ORDER BY rowid"
        )?;
        let rows = statement.query_map([owner_id.trim()], |row| {
            Ok(UploadTaskRecord {
                owner_id: row.get(0)?,
                source_id: row.get(1)?,
                episode_id: row.get(2)?,
                status: row.get(3)?,
                upload_id: row.get(4)?,
                prefix: row.get(5)?,
                progress: row.get(6)?,
                transferred_bytes: row.get(7)?,
                total_bytes: row.get(8)?,
                speed_bytes_per_sec: row.get(9)?,
                current_file: row.get(10)?,
                part_size: row.get(11)?,
                part_count: row.get(12)?,
                part_parallel: row.get(13)?,
                error_message: row.get(14)?,
                recovery_note: row.get(15)?,
                retry_at_unix_ms: row.get(16)?,
                retry_count: row.get(17)?,
                manual_retry_only: row.get::<_, i64>(18)? != 0,
                completed_at: row.get(19)?,
                updated_at: row.get(20)?,
            })
        })?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(Into::into)
    }

    /// Returns whether any account has a persisted upload task for this source.
    /// Used when logged out: QC undo must not bypass upload reconciliation merely
    /// because the task's owning cloud account is not currently available.
    pub fn has_upload_task_for_source(&self, source_id: &str) -> Result<bool> {
        if source_id.trim().is_empty() {
            return Ok(false);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let exists: i64 = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM upload_tasks WHERE source_id=?1)",
            [source_id.trim()],
            |row| row.get(0),
        )?;
        Ok(exists != 0)
    }

    /// Loads only the requested tasks for one owner. The composite primary key
    /// (owner_id, source_id) makes each lookup index-backed.
    pub fn load_upload_tasks_by_ids(
        &self,
        owner_id: &str,
        source_ids: &[String],
    ) -> Result<Vec<UploadTaskRecord>> {
        if owner_id.trim().is_empty() || source_ids.is_empty() {
            return Ok(Vec::new());
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut result = Vec::with_capacity(source_ids.len());
        // Stay below SQLite's conservative 999 bind-parameter limit.
        for chunk in source_ids.chunks(500) {
            let placeholders = (0..chunk.len())
                .map(|index| format!("?{}", index + 2))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SELECT owner_id, source_id, episode_id, status, upload_id, prefix,
                        progress, transferred_bytes, total_bytes, speed_bytes_per_sec,
                        current_file, part_size, part_count, part_parallel,
                        error_message, recovery_note, retry_at_unix_ms, retry_count,
                        manual_retry_only, completed_at, updated_at
                 FROM upload_tasks
                 WHERE owner_id=?1 AND source_id IN ({placeholders})"
            );
            let mut values = Vec::with_capacity(chunk.len() + 1);
            values.push(rusqlite::types::Value::Text(owner_id.trim().to_owned()));
            values.extend(chunk.iter().cloned().map(rusqlite::types::Value::Text));
            let mut statement = connection.prepare(&sql)?;
            let rows = statement.query_map(rusqlite::params_from_iter(values.iter()), |row| {
                Ok(UploadTaskRecord {
                    owner_id: row.get(0)?,
                    source_id: row.get(1)?,
                    episode_id: row.get(2)?,
                    status: row.get(3)?,
                    upload_id: row.get(4)?,
                    prefix: row.get(5)?,
                    progress: row.get(6)?,
                    transferred_bytes: row.get(7)?,
                    total_bytes: row.get(8)?,
                    speed_bytes_per_sec: row.get(9)?,
                    current_file: row.get(10)?,
                    part_size: row.get(11)?,
                    part_count: row.get(12)?,
                    part_parallel: row.get(13)?,
                    error_message: row.get(14)?,
                    recovery_note: row.get(15)?,
                    retry_at_unix_ms: row.get(16)?,
                    retry_count: row.get(17)?,
                    manual_retry_only: row.get::<_, i64>(18)? != 0,
                    completed_at: row.get(19)?,
                    updated_at: row.get(20)?,
                })
            })?;
            result.extend(rows.collect::<rusqlite::Result<Vec<_>>>()?);
        }
        Ok(result)
    }

    pub fn upsert_upload_task(&self, task: &UploadTaskRecord) -> Result<()> {
        if task.owner_id.trim().is_empty() || task.source_id.trim().is_empty() {
            anyhow::bail!("上传任务必须包含账号 ID 和数据 ID");
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.execute(
            "INSERT INTO upload_tasks (
                owner_id, source_id, episode_id, status, upload_id, prefix,
                progress, transferred_bytes, total_bytes, speed_bytes_per_sec,
                current_file, part_size, part_count, part_parallel,
                error_message, recovery_note, retry_at_unix_ms, retry_count,
                manual_retry_only, completed_at, updated_at
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                ?15, ?16, ?17, ?18, ?19, ?20, ?21
             )
             ON CONFLICT(owner_id, source_id) DO UPDATE SET
                episode_id=excluded.episode_id, status=excluded.status,
                upload_id=excluded.upload_id, prefix=excluded.prefix,
                progress=excluded.progress, transferred_bytes=excluded.transferred_bytes,
                total_bytes=excluded.total_bytes, speed_bytes_per_sec=excluded.speed_bytes_per_sec,
                current_file=excluded.current_file, part_size=excluded.part_size,
                part_count=excluded.part_count, part_parallel=excluded.part_parallel,
                error_message=excluded.error_message, recovery_note=excluded.recovery_note,
                retry_at_unix_ms=excluded.retry_at_unix_ms, retry_count=excluded.retry_count,
                manual_retry_only=excluded.manual_retry_only, completed_at=excluded.completed_at,
                updated_at=excluded.updated_at",
            params![
                task.owner_id.trim(), task.source_id.trim(), task.episode_id, task.status,
                task.upload_id, task.prefix, task.progress, task.transferred_bytes,
                task.total_bytes, task.speed_bytes_per_sec, task.current_file, task.part_size,
                task.part_count, task.part_parallel, task.error_message, task.recovery_note,
                task.retry_at_unix_ms, task.retry_count, if task.manual_retry_only { 1i64 } else { 0i64 },
                task.completed_at, task.updated_at
            ],
        )?;
        Ok(())
    }

    /// Insert a queued upload task, or replace only a retryable terminal task.
    /// The conditional UPSERT closes the check-then-write race in the HTTP enqueue path.
    pub fn enqueue_upload_task(&self, task: &UploadTaskRecord) -> Result<bool> {
        if task.owner_id.trim().is_empty() || task.source_id.trim().is_empty() {
            anyhow::bail!("上传任务必须包含账号 ID 和数据 ID");
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let changed = connection.execute(
            "INSERT INTO upload_tasks (
                owner_id, source_id, episode_id, status, upload_id, prefix,
                progress, transferred_bytes, total_bytes, speed_bytes_per_sec,
                current_file, part_size, part_count, part_parallel,
                error_message, recovery_note, retry_at_unix_ms, retry_count,
                manual_retry_only, completed_at, updated_at
             ) VALUES (
                ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                ?15, ?16, ?17, ?18, ?19, ?20, ?21
             )
             ON CONFLICT(owner_id, source_id) DO UPDATE SET
                episode_id=excluded.episode_id, status=excluded.status,
                upload_id=excluded.upload_id, prefix=excluded.prefix,
                progress=excluded.progress, transferred_bytes=excluded.transferred_bytes,
                total_bytes=excluded.total_bytes, speed_bytes_per_sec=excluded.speed_bytes_per_sec,
                current_file=excluded.current_file, part_size=excluded.part_size,
                part_count=excluded.part_count, part_parallel=excluded.part_parallel,
                error_message=excluded.error_message, recovery_note=excluded.recovery_note,
                retry_at_unix_ms=excluded.retry_at_unix_ms, retry_count=excluded.retry_count,
                manual_retry_only=excluded.manual_retry_only, completed_at=excluded.completed_at,
                updated_at=excluded.updated_at
             WHERE upload_tasks.status IN ('error', 'cancelled')",
            params![
                task.owner_id.trim(), task.source_id.trim(), task.episode_id, task.status,
                task.upload_id, task.prefix, task.progress, task.transferred_bytes,
                task.total_bytes, task.speed_bytes_per_sec, task.current_file, task.part_size,
                task.part_count, task.part_parallel, task.error_message, task.recovery_note,
                task.retry_at_unix_ms, task.retry_count, if task.manual_retry_only { 1i64 } else { 0i64 },
                task.completed_at, task.updated_at
            ],
        )?;
        Ok(changed == 1)
    }

    /// Change only the task status, preserving progress written by the active worker.
    pub fn control_upload_task_status(
        &self,
        owner_id: &str,
        source_id: &str,
        action: &str,
        updated_at: &str,
    ) -> Result<Option<String>> {
        if owner_id.trim().is_empty() || source_id.trim().is_empty() {
            return Ok(None);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let current: Option<String> = connection.query_row(
            "SELECT status FROM upload_tasks WHERE owner_id=?1 AND source_id=?2",
            params![owner_id.trim(), source_id.trim()],
            |row| row.get(0),
        ).optional()?;
        let Some(current) = current else { return Ok(None); };
        let next = match action {
            "pause" if matches!(current.as_str(), "queued" | "preparing" | "authorizing" | "uploading" | "verifying") => "paused",
            "resume" if current == "paused" => "queued",
            "cancel" if !matches!(current.as_str(), "completed" | "completing" | "cancelled") => "cancelled",
            _ => return Ok(None),
        };
        let changed = connection.execute(
            "UPDATE upload_tasks SET status=?3, error_message='', updated_at=?4
             WHERE owner_id=?1 AND source_id=?2 AND status=?5",
            params![owner_id.trim(), source_id.trim(), next, updated_at, current],
        )?;
        if changed == 1 { Ok(Some(next.to_owned())) } else { Ok(None) }
    }

    /// Mark an already-ingested episode as uploaded after its receipt is durably written.
    /// Missing scan rows are intentionally ignored; a later scan reads the receipt itself.
    pub fn mark_episode_uploaded(&self, episode_id: &str) -> Result<bool> {
        if episode_id.trim().is_empty() {
            return Ok(false);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.execute(
            "UPDATE episodes SET uploaded=1 WHERE episode_id=?1",
            params![episode_id.trim()],
        )? > 0)
    }

    /// Persist receipt metadata for an existing statistics row after the receipt file is durable.
    /// This is idempotent and deliberately does not create an unscanned episode.
    pub fn save_upload_receipt(
        &self,
        episode_id: &str,
        receipt: &crate::uploader::UploadReceipt,
    ) -> Result<bool> {
        if episode_id.trim().is_empty() {
            return Ok(false);
        }
        let receipt_json = serde_json::to_string(receipt)?;
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.execute(
            "UPDATE episodes SET
                uploaded=1, has_upload_receipt=1, upload_status=?2, upload_id=?3,
                upload_prefix=?4, upload_completed_at=?5, upload_final_file=?6,
                upload_final_size=?7, upload_record_sha256=?8, upload_receipt_raw=?9
             WHERE episode_id=?1",
            params![
                episode_id.trim(), receipt.status, receipt.upload_id, receipt.prefix,
                receipt.completed_at, receipt.identity.final_file,
                receipt.identity.size.min(i64::MAX as u64) as i64,
                receipt.identity.record_sha256.as_deref().unwrap_or(""),
                receipt_json
            ],
        )? > 0)
    }

    /// Insert or refresh one upload-history row for its owner and OSS session.
    pub fn upsert_upload_record(&self, record: &UploadRecord) -> Result<()> {
        if record.episode_id.trim().is_empty() {
            return Ok(());
        }
        let source_id = {
            let value = record.source_id.trim().replace('\\', "/");
            if value.is_empty() { record.episode_id.trim().to_owned() } else { value }
        };
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.execute(
            "INSERT INTO upload_records (
                source_id,episode_id,task_dir,user_id,upload_id,review_id,bucket,region,
                endpoint,prefix,status,resumed,file_count,total_bytes,duration_seconds,elapsed_ms,
                meta_json,qc_record_json,manifest_json,receipt_json,error_message,started_at,
                completed_at,updated_at
             ) VALUES (
                ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22,?23,?24
             )
             ON CONFLICT(user_id,source_id,upload_id) DO UPDATE SET
                episode_id=excluded.episode_id, task_dir=excluded.task_dir, user_id=excluded.user_id,
                review_id=COALESCE(NULLIF(excluded.review_id,''),upload_records.review_id),
                bucket=COALESCE(NULLIF(excluded.bucket,''),upload_records.bucket),
                region=COALESCE(NULLIF(excluded.region,''),upload_records.region),
                endpoint=COALESCE(NULLIF(excluded.endpoint,''),upload_records.endpoint),
                prefix=COALESCE(NULLIF(excluded.prefix,''),upload_records.prefix),
                status=excluded.status, resumed=excluded.resumed,
                file_count=CASE WHEN excluded.file_count>0 THEN excluded.file_count ELSE upload_records.file_count END,
                total_bytes=CASE WHEN excluded.total_bytes>0 THEN excluded.total_bytes ELSE upload_records.total_bytes END,
                duration_seconds=CASE WHEN excluded.duration_seconds>0 THEN excluded.duration_seconds ELSE upload_records.duration_seconds END,
                elapsed_ms=CASE WHEN excluded.elapsed_ms>0 THEN excluded.elapsed_ms ELSE upload_records.elapsed_ms END,
                meta_json=COALESCE(NULLIF(excluded.meta_json,''),upload_records.meta_json),
                qc_record_json=COALESCE(NULLIF(excluded.qc_record_json,''),upload_records.qc_record_json),
                manifest_json=COALESCE(NULLIF(excluded.manifest_json,''),upload_records.manifest_json),
                receipt_json=COALESCE(NULLIF(excluded.receipt_json,''),upload_records.receipt_json),
                error_message=excluded.error_message,
                started_at=COALESCE(NULLIF(excluded.started_at,''),upload_records.started_at),
                completed_at=COALESCE(NULLIF(excluded.completed_at,''),upload_records.completed_at),
                updated_at=excluded.updated_at",
            params![
                source_id, record.episode_id, record.task_dir, record.owner_id, record.upload_id,
                record.review_id, record.bucket, record.region, record.endpoint, record.prefix,
                record.status, if record.resumed {1i64} else {0i64}, record.file_count,
                record.total_bytes, record.duration_seconds, record.elapsed_ms, record.meta_json,
                record.qc_record_json, record.manifest_json, record.receipt_json, record.error_message,
                record.started_at, record.completed_at, chrono::Utc::now().to_rfc3339()
            ],
        )?;
        Ok(())
    }

    pub fn update_upload_record_status(
        &self, owner_id: &str, source_id: &str, upload_id: &str, status: &str,
        error_message: &str, completed_at: &str,
    ) -> Result<bool> {
        if upload_id.trim().is_empty() {
            return Ok(false);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let changed = connection.execute(
            "UPDATE upload_records SET status=?4,error_message=?5,
                completed_at=COALESCE(NULLIF(?6,''),completed_at),updated_at=?7
             WHERE user_id=?1 AND source_id=?2 AND upload_id=?3",
            params![owner_id, source_id.replace('\\', "/"), upload_id,
                status, error_message, completed_at, chrono::Utc::now().to_rfc3339()],
        )?;
        Ok(changed > 0)
    }

    /// Refresh an existing history row only for the exact cloud account and upload
    /// session confirmed by reconciliation. Never synthesize incomplete OSS metadata.
    pub fn reconcile_upload_record(
        &self,
        owner_id: &str,
        source_id: &str,
        upload_id: &str,
        receipt: &crate::uploader::UploadReceipt,
    ) -> Result<bool> {
        if owner_id.trim().is_empty()
            || source_id.trim().is_empty()
            || upload_id.trim().is_empty()
            || receipt.status != "complete"
            || receipt.upload_id != upload_id
        {
            return Ok(false);
        }
        let receipt_json = serde_json::to_string(receipt)?;
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let changed = connection.execute(
            "UPDATE upload_records SET
                status='completed', prefix=?4, receipt_json=?5, error_message='',
                completed_at=COALESCE(NULLIF(?6,''),completed_at),
                elapsed_ms=CASE
                    WHEN started_at<>'' AND ?6<>'' 
                         AND julianday(started_at) IS NOT NULL
                         AND julianday(?6) IS NOT NULL
                    THEN MAX(0, CAST(ROUND((julianday(?6)-julianday(started_at))*86400000) AS INTEGER))
                    ELSE elapsed_ms
                END,
                updated_at=?7
             WHERE user_id=?1 AND source_id=?2 AND upload_id=?3",
            params![
                owner_id.trim(),
                source_id.trim().replace('\\', "/"),
                upload_id.trim(),
                receipt.prefix,
                receipt_json,
                receipt.completed_at,
                chrono::Utc::now().to_rfc3339()
            ],
        )?;
        Ok(changed > 0)
    }

    /// Complete a persisted task only when it still refers to the exact cloud
    /// upload session and is not in an active worker phase.
    pub fn reconcile_upload_task(
        &self,
        owner_id: &str,
        source_id: &str,
        upload_id: &str,
        prefix: &str,
        completed_at: &str,
    ) -> Result<bool> {
        if owner_id.trim().is_empty() || source_id.trim().is_empty() || upload_id.trim().is_empty() {
            return Ok(false);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.execute(
            "UPDATE upload_tasks SET
                status='completed', prefix=COALESCE(NULLIF(?4,''),prefix), progress=1.0,
                transferred_bytes=CASE WHEN total_bytes>0 THEN total_bytes ELSE transferred_bytes END,
                speed_bytes_per_sec=0, current_file='', error_message='',
                retry_at_unix_ms=0, retry_count=0, manual_retry_only=0,
                completed_at=COALESCE(NULLIF(?5,''),completed_at), updated_at=?6
             WHERE owner_id=?1 AND source_id=?2 AND upload_id=?3
               AND status IN ('queued','paused','error','cancelled')",
            params![
                owner_id.trim(),
                source_id.trim().replace('\\', "/"),
                upload_id.trim(),
                prefix,
                completed_at,
                chrono::Utc::now().to_rfc3339()
            ],
        )? > 0)
    }

    pub fn update_upload_task_if_status(
        &self,
        task: &UploadTaskRecord,
        expected_status: &str,
    ) -> Result<bool> {
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.execute(
            "UPDATE upload_tasks SET episode_id=?3, status=?4, upload_id=?5, prefix=?6,
                    progress=?7, transferred_bytes=?8, total_bytes=?9, speed_bytes_per_sec=?10,
                    current_file=?11, part_size=?12, part_count=?13, part_parallel=?14,
                    error_message=?15, recovery_note=?16, retry_at_unix_ms=?17, retry_count=?18,
                    manual_retry_only=?19, completed_at=?20, updated_at=?21
             WHERE owner_id=?1 AND source_id=?2 AND status=?22",
            params![
                task.owner_id.trim(), task.source_id.trim(), task.episode_id, task.status,
                task.upload_id, task.prefix, task.progress, task.transferred_bytes,
                task.total_bytes, task.speed_bytes_per_sec, task.current_file, task.part_size,
                task.part_count, task.part_parallel, task.error_message, task.recovery_note,
                task.retry_at_unix_ms, task.retry_count, if task.manual_retry_only { 1i64 } else { 0i64 },
                task.completed_at, task.updated_at, expected_status
            ],
        )? > 0)
    }

    /// Update live transfer counters without overwriting a concurrent pause/cancel action.
    pub fn update_upload_task_progress(&self, task: &UploadTaskRecord) -> Result<bool> {
        if task.owner_id.trim().is_empty()
            || task.source_id.trim().is_empty()
            || task.upload_id.trim().is_empty()
        {
            return Ok(false);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.execute(
            "UPDATE upload_tasks SET progress=?3, transferred_bytes=?4, total_bytes=?5,
                    speed_bytes_per_sec=?6, current_file=?7, part_size=?8, part_count=?9,
                    part_parallel=?10, updated_at=?11
             WHERE owner_id=?1 AND source_id=?2 AND status='uploading' AND upload_id=?12",
            params![
                task.owner_id.trim(), task.source_id.trim(), task.progress,
                task.transferred_bytes, task.total_bytes, task.speed_bytes_per_sec,
                task.current_file, task.part_size, task.part_count, task.part_parallel,
                task.updated_at, task.upload_id.trim()
            ],
        )? > 0)
    }

    pub fn delete_upload_task(&self, owner_id: &str, source_id: &str) -> Result<bool> {
        if owner_id.trim().is_empty() || source_id.trim().is_empty() {
            return Ok(false);
        }
        let connection = self.connection.lock()
            .map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.execute(
            "DELETE FROM upload_tasks WHERE owner_id=?1 AND source_id=?2",
            params![owner_id.trim(), source_id.trim()],
        )? > 0)
    }

    pub fn enqueue_review_sync(&self, owner_id: &str, source_id: &str, payload_json: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.execute(
            "INSERT INTO upload_review_sync(owner_id,source_id,payload_json,status,last_error,updated_at)
             VALUES(?1,?2,?3,'pending','',?4)
             ON CONFLICT(owner_id,source_id) DO UPDATE SET
               payload_json=excluded.payload_json,status='pending',last_error='',updated_at=excluded.updated_at",
            params![owner_id, source_id, payload_json, SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64],
        )?;
        Ok(())
    }

    pub fn claim_unowned_review_sync(&self, owner_id: &str) -> Result<usize> {
        if owner_id.trim().is_empty() {
            return Ok(0);
        }
        let mut connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let transaction = connection.transaction()?;
        let changed = transaction.execute(
            "INSERT INTO upload_review_sync(owner_id,source_id,payload_json,status,last_error,updated_at)
             SELECT ?1,source_id,payload_json,status,last_error,updated_at
             FROM upload_review_sync WHERE owner_id='' AND status='pending'
             ON CONFLICT(owner_id,source_id) DO UPDATE SET
               payload_json=CASE WHEN excluded.updated_at >= upload_review_sync.updated_at
                                 THEN excluded.payload_json ELSE upload_review_sync.payload_json END,
               status=CASE WHEN excluded.updated_at >= upload_review_sync.updated_at
                           THEN 'pending' ELSE upload_review_sync.status END,
               last_error=CASE WHEN excluded.updated_at >= upload_review_sync.updated_at
                               THEN '' ELSE upload_review_sync.last_error END,
               updated_at=MAX(upload_review_sync.updated_at,excluded.updated_at)",
            params![owner_id],
        )?;
        transaction.execute(
            "DELETE FROM upload_review_sync WHERE owner_id='' AND status='pending'",
            [],
        )?;
        transaction.commit()?;
        Ok(changed)
    }

    pub fn review_sync_counts(&self, owner_id: &str) -> Result<(usize, usize)> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut statement = connection.prepare(
            "SELECT status,COUNT(*) FROM upload_review_sync
             WHERE owner_id=?1 AND status IN ('pending','failed') GROUP BY status"
        )?;
        let rows = statement.query_map(params![owner_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, usize>(1)?))
        })?;
        let mut pending = 0;
        let mut failed = 0;
        for row in rows {
            let (status, count) = row?;
            match status.as_str() {
                "pending" => pending = count,
                "failed" => failed = count,
                _ => {}
            }
        }
        Ok((pending, failed))
    }

    /// Return the pending/failed sync state for one episode only.
    /// A missing row means its review was successfully delivered or was never queued;
    /// the cloud authorization endpoint remains authoritative for review_id validity.
    pub fn review_sync_status(&self, owner_id: &str, source_id: &str) -> Result<Option<(String, String)>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut statement = connection.prepare(
            "SELECT status,last_error FROM upload_review_sync
             WHERE owner_id=?1 AND source_id=?2 LIMIT 1"
        )?;
        let mut rows = statement.query(params![owner_id, source_id])?;
        if let Some(row) = rows.next()? {
            Ok(Some((row.get(0)?, row.get(1)?)))
        } else {
            Ok(None)
        }
    }

    pub fn failed_review_sync(&self, owner_id: &str) -> Result<Vec<(String, String, i64)>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut statement = connection.prepare(
            "SELECT source_id,last_error,updated_at FROM upload_review_sync
             WHERE owner_id=?1 AND status='failed' ORDER BY updated_at DESC,source_id"
        )?;
        let rows = statement.query_map(params![owner_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn retry_review_sync(&self, owner_id: &str, source_id: &str) -> Result<bool> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let changed = connection.execute(
            "UPDATE upload_review_sync SET status='pending',last_error='',updated_at=?3
             WHERE owner_id=?1 AND source_id=?2 AND status='failed'",
            params![owner_id, source_id, SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64],
        )?;
        Ok(changed > 0)
    }

    pub fn pending_review_sync(&self, owner_id: &str) -> Result<Vec<(String, String)>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut statement = connection.prepare(
            "SELECT source_id,payload_json FROM upload_review_sync
             WHERE owner_id=?1 AND status='pending' ORDER BY updated_at,source_id"
        )?;
        let rows = statement.query_map(params![owner_id], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn finish_review_sync(&self, owner_id: &str, source_id: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.execute(
            "DELETE FROM upload_review_sync WHERE owner_id=?1 AND source_id=?2",
            params![owner_id, source_id],
        )?;
        Ok(())
    }

    pub fn fail_review_sync(&self, owner_id: &str, source_id: &str, error: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.execute(
            "UPDATE upload_review_sync SET last_error=?3,updated_at=?4
             WHERE owner_id=?1 AND source_id=?2",
            params![owner_id, source_id, error, SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64],
        )?;
        Ok(())
    }

    pub fn reject_review_sync(&self, owner_id: &str, source_id: &str, error: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.execute(
            "UPDATE upload_review_sync SET status='failed',last_error=?3,updated_at=?4
             WHERE owner_id=?1 AND source_id=?2",
            params![owner_id, source_id, error, SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64],
        )?;
        Ok(())
    }

    pub fn save_metadata_backup(
        &self, episode_id: &str, directory_hash: &str,
        before_meta: Option<&str>, before_qc: Option<&str>,
        after_meta: &str, after_qc: &str,
    ) -> Result<i64> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        connection.execute(
            "INSERT INTO upload_metadata_backups(
                episode_id,directory_hash,backup_kind,status,before_meta_json,before_qc_json,
                after_meta_json,after_qc_json,created_at,updated_at
             ) VALUES(?1,?2,'pending_save','pending',?3,?4,?5,?6,?7,?7)",
            params![episode_id,directory_hash,before_meta.unwrap_or(""),before_qc.unwrap_or(""),after_meta,after_qc,now],
        )?;
        Ok(connection.last_insert_rowid())
    }

    pub fn pending_metadata_backup(&self, directory_hash: &str) -> Result<Option<(i64,String,String,String,String,String,String)>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.query_row(
            "SELECT id,episode_id,status,before_meta_json,before_qc_json,after_meta_json,after_qc_json
             FROM upload_metadata_backups
             WHERE directory_hash=?1 AND backup_kind='pending_save' AND status='pending'
             ORDER BY id DESC LIMIT 1",
            params![directory_hash],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?)),
        ).optional().map_err(Into::into)
    }

    pub fn metadata_backup_status(&self, id: i64) -> Result<Option<String>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        connection.query_row(
            "SELECT status FROM upload_metadata_backups WHERE id=?1",
            params![id],
            |row| row.get(0),
        ).optional().map_err(Into::into)
    }

    pub fn update_metadata_backup_status(&self, id: i64, status: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        connection.execute(
            "UPDATE upload_metadata_backups SET status=?2,updated_at=?3 WHERE id=?1",
            params![id,status,now],
        )?;
        Ok(())
    }

    pub fn list_schedules(&self) -> Result<Vec<schedule::Rule>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut statement = connection.prepare(
            "SELECT id,work_date,operator_code,start_minute,end_minute,start_text,end_text,source,note,updated_at
             FROM schedule_rules
             ORDER BY CASE WHEN work_date='' THEN 1 ELSE 0 END, work_date DESC, start_minute ASC, operator_code ASC"
        )?;
        let rows = statement.query_map([], |row| Ok(schedule::Rule {
            id: row.get(0)?,
            work_date: row.get(1)?,
            operator_code: row.get(2)?,
            start_minute: row.get(3)?,
            end_minute: row.get(4)?,
            start_text: row.get(5)?,
            end_text: row.get(6)?,
            source: row.get(7)?,
            note: row.get(8)?,
            updated_at: row.get(9)?,
        }))?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn replace_schedules(&self, rules: &[schedule::Rule]) -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs().to_string();
        let mut connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let tx = connection.transaction()?;
        tx.execute("DELETE FROM schedule_rules", [])?;
        {
            let mut statement = tx.prepare(
                "INSERT INTO schedule_rules(
                    work_date,operator_code,start_minute,end_minute,start_text,end_text,source,note,updated_at
                 ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)"
            )?;
            for rule in rules {
                statement.execute(params![
                    rule.work_date.trim(),
                    rule.operator_code.trim(),
                    rule.start_minute,
                    rule.end_minute,
                    rule.start_text.trim(),
                    rule.end_text.trim(),
                    if rule.source.trim().is_empty() { "manual" } else { rule.source.trim() },
                    rule.note.trim(),
                    now,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn lookup_mcap_cache(&self, episode_id: &str, fin_file: &str, file_size: u64, fin_mtime_ns: u64) -> Result<Option<(u64, u64, u64, u64, Vec<TopicDuration>)>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let cached: Option<(i64, i64, i64, i64, i64, i64)> = connection.query_row(
            "SELECT file_size,fin_mtime_ns,global_start_ns,global_end_ns,global_duration_ns,total_messages FROM episodes
             WHERE episode_id=?1 AND fin_file=?2 AND scan_status='ok'",
            params![episode_id, fin_file], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?)),
        ).optional()?;
        let Some((stored_size, stored_mtime, global_start, global_end, duration, total_messages)) = cached else { return Ok(None); };
        if stored_size.max(0) as u64 != file_size || stored_mtime.max(0) as u64 != fin_mtime_ns { return Ok(None); }
        let mut statement = connection.prepare(
            "SELECT topic,channel_id,schema_name,first_frame_ns,end_frame_ns,duration_ns,frame_count,is_primary
             FROM episode_video_topics WHERE episode_id=?1 ORDER BY topic"
        )?;
        let rows = statement.query_map(params![episode_id], |row| {
            let channel_id: i64 = row.get(1)?;
            Ok(TopicDuration {
                topic: row.get(0)?, channel_id: u16::try_from(channel_id).unwrap_or_default(),
                schema_name: row.get(2)?, first_frame_ns: row.get::<_, i64>(3)?.max(0) as u64,
                end_frame_ns: row.get::<_, i64>(4)?.max(0) as u64,
                duration_ns: row.get::<_, i64>(5)?.max(0) as u64,
                frame_count: row.get::<_, i64>(6)?.max(0) as u64,
            })
        })?;
        let topics = rows.collect::<std::result::Result<Vec<_>, _>>()?;
        if topics.is_empty() {
            Ok(None)
        } else {
            Ok(Some((
                global_start.max(0) as u64,
                global_end.max(0) as u64,
                duration.max(0) as u64,
                total_messages.max(0) as u64,
                topics,
            )))
        }
    }

    pub fn count_episodes(&self) -> Result<i64> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        Ok(connection.query_row("SELECT COUNT(*) FROM episodes", [], |row| row.get(0))?)
    }

    pub fn save_scan_result(&self, result: &ResultData) -> Result<IngestSummary> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
        let mut connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let tx = connection.transaction()?;
        let total_count: usize = result.groups.iter().map(|g| g.items.len()).sum();
        let ok_count: usize = result.groups.iter()
            .flat_map(|g| &g.items)
            .filter(|item| item.status == "ok")
            .count();
        tx.execute(
            "INSERT INTO scan_runs(root_path,schedule_source,total_count,ok_count,elapsed_ms,created_at)
             VALUES(?1,?2,?3,?4,?5,?6)",
            params![
                schedule::strip_drive_to_relative_path(&result.root_path),
                result.schedule_info,
                total_count as i64,
                ok_count as i64,
                result.elapsed_ms.min(i64::MAX as u128) as i64,
                now
            ],
        )?;
        let scan_run_id = tx.last_insert_rowid();
        let mut inserted_count = 0usize;
        let mut updated_count = 0usize;
        let mut cache_hit_count = 0usize;
        let error_count = total_count.saturating_sub(ok_count);

        {
            let mut episode_stmt = tx.prepare(
                "INSERT INTO episodes(
                   episode_id,path,source_bucket,group_name,scan_status,scan_error,fin_file,fin_files_json,
                   file_size,fin_mtime_ns,global_start_ns,global_end_ns,global_duration_ns,total_messages,video_topic_count,
                   primary_topic,primary_duration_ns,metadata_json,
                   task_dir,task_code,site_code,dir_operator_suffix,task_name,qc_status,uploaded,inspector_username,device_sn,
                   operate_time,operate_unix_ns,operate_date,operate_time_source,
                   operator_code,operator_source,matched_schedule_rule,schedule_uncovered,schedule_warning,
                   primary_frame_count,first_seen_at,last_seen_at
                 ) VALUES(
                   ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,
                   ?21,?22,?23,?24,?25,?26,?27,?28,?29,?30,?31,?32,?33,?34,?35,?36,?37,?38,?39
                 )
                 ON CONFLICT(episode_id) DO UPDATE SET
                   path=excluded.path,source_bucket=excluded.source_bucket,group_name=excluded.group_name,
                   scan_status=excluded.scan_status,scan_error=excluded.scan_error,fin_file=excluded.fin_file,
                   fin_files_json=excluded.fin_files_json,file_size=excluded.file_size,
                   fin_mtime_ns=excluded.fin_mtime_ns,global_start_ns=excluded.global_start_ns,
                   global_end_ns=excluded.global_end_ns,global_duration_ns=excluded.global_duration_ns,
                   total_messages=excluded.total_messages,video_topic_count=excluded.video_topic_count,
                   primary_topic=excluded.primary_topic,primary_duration_ns=excluded.primary_duration_ns,
                   metadata_json=excluded.metadata_json,
                   task_dir=excluded.task_dir,task_code=excluded.task_code,site_code=excluded.site_code,
                   dir_operator_suffix=excluded.dir_operator_suffix,task_name=excluded.task_name,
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
                   episode_id,topic,channel_id,schema_name,first_frame_ns,end_frame_ns,duration_ns,frame_count,is_primary
                 ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)"
            )?;

            for group in &result.groups {
                for item in &group.items {
                    let relative_path = schedule::strip_drive_to_relative_path(&item.path);
                    let qc_status = item.qc_metadata.get("qcStatus").and_then(|v| v.as_str()).unwrap_or("pending");
                    let operator_code = item.qc_metadata.get("operatorCode").and_then(|v| v.as_str()).unwrap_or("");
                    let existing: Option<(String, String, String, i64)> = tx.query_row(
                        "SELECT qc_status,operator_code,path,first_seen_at FROM episodes WHERE episode_id=?1",
                        params![item.name],
                        |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
                    ).optional()?;
                    let first_seen_at = if let Some((old_qc,old_operator,old_path,first_seen)) = existing.as_ref() {
                        updated_count += 1;
                        log_episode_status_change(
                            &tx, &item.name, old_qc, qc_status, old_operator, operator_code,
                            old_path, &relative_path, now,
                        )?;
                        *first_seen
                    } else {
                        inserted_count += 1;
                        now
                    };
                    if item.cache_hit { cache_hit_count += 1; }

                    let primary_topic = item.primary_topic.as_str();
                    let primary_duration = item.primary_duration_ns;
                    let primary_frames = item.primary_frame_count;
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
                    let site_code = task_info.and_then(|v| v.get("siteCode")).and_then(|v| v.as_str()).unwrap_or("");
                    let dir_operator_suffix = task_info.and_then(|v| v.get("operatorSuffix")).and_then(|v| v.as_str()).unwrap_or("");
                    let task_name = item.qc_metadata.get("taskName").and_then(|v| v.as_str()).unwrap_or("");
                    let fin_files_json = serde_json::to_string(&item.fin_files)?;
                    let scan_error = item.error_message.as_str();
                    let video_topic_count = item.video_topics.len() as i64;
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
                        item.name, relative_path, item.source_bucket, group.name, item.status, scan_error,
                        item.fin_files.first().map(String::as_str).unwrap_or(""), fin_files_json,
                        item.file_size.min(i64::MAX as u64) as i64,
                        item.fin_mtime_ns.min(i64::MAX as u64) as i64,
                        item.global_start_ns.min(i64::MAX as u64) as i64,
                        item.global_end_ns.min(i64::MAX as u64) as i64,
                        item.global_duration_ns.min(i64::MAX as u64) as i64,
                        item.total_messages.min(i64::MAX as u64) as i64,
                        video_topic_count,
                        primary_topic,
                        primary_duration.min(i64::MAX as u64) as i64,
                        serde_json::to_string(&item.qc_metadata)?,
                        task_dir, task_code, site_code, dir_operator_suffix, task_name, qc_status, if uploaded { 1i64 } else { 0i64 },
                        inspector_username, device_sn, operate_time, operate_unix_ns, operate_date,
                        operate_time_source, operator_code, operator_source, matched_schedule_rule,
                        if schedule_uncovered { 1i64 } else { 0i64 }, schedule_warning,
                        primary_frames.min(i64::MAX as u64) as i64, first_seen_at, now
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
                            topic.frame_count.min(i64::MAX as u64) as i64,
                            if topic.topic == primary_topic && !primary_topic.is_empty() { 1i64 } else { 0i64 }
                        ])?;
                    }
                }
            }
        }
        tx.execute(
            "UPDATE scan_runs
             SET inserted_count=?1,updated_count=?2,cache_hit_count=?3,error_count=?4
             WHERE id=?5",
            params![
                inserted_count as i64,
                updated_count as i64,
                cache_hit_count as i64,
                error_count as i64,
                scan_run_id
            ],
        )?;
        tx.commit()?;
        Ok(IngestSummary {
            scan_run_id,
            total_scanned: total_count,
            inserted_count,
            updated_count,
            cache_hit_count,
            error_count,
            schedule_source: result.schedule_info.clone(),
        })
    }

    pub fn query_stats_summary(&self, filter: &StatsFilter) -> Result<StatsSummaryResponse> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let (where_sql, args) = build_stats_where(filter);

        let mut response = StatsSummaryResponse::default();
        response.kpi = connection.query_row(
            &format!(
                "SELECT
                    COUNT(*),
                    COALESCE(SUM(primary_duration_ns),0),
                    COALESCE(SUM(CASE WHEN qc_status='pass' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='pass' THEN primary_duration_ns ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='fail' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='fail' THEN primary_duration_ns ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='pending' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='pending' THEN primary_duration_ns ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN uploaded=1 THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN uploaded=1 THEN primary_duration_ns ELSE 0 END),0),
                    COUNT(DISTINCT CASE WHEN operator_code<>'' THEN operator_code END),
                    COUNT(DISTINCT CASE WHEN COALESCE(NULLIF(task_code,''),task_dir)<>'' THEN COALESCE(NULLIF(task_code,''),task_dir) END),
                    COALESCE(SUM(CASE WHEN schedule_warning<>'' THEN 1 ELSE 0 END),0)
                 FROM episodes {where_sql}"
            ),
            params_from_iter(args.iter()),
            |row| {
                let mut kpi = StatsKpi {
                    total_count: row.get(0)?,
                    total_duration_ns: row.get(1)?,
                    pass_count: row.get(2)?,
                    pass_duration_ns: row.get(3)?,
                    fail_count: row.get(4)?,
                    fail_duration_ns: row.get(5)?,
                    pending_count: row.get(6)?,
                    pending_duration_ns: row.get(7)?,
                    uploaded_count: row.get(8)?,
                    uploaded_duration_ns: row.get(9)?,
                    operator_count: row.get(10)?,
                    task_count: row.get(11)?,
                    schedule_uncovered_count: row.get(12)?,
                    ..Default::default()
                };
                kpi.inspected_pass_rate = percentage(kpi.pass_count, kpi.pass_count + kpi.fail_count);
                kpi.total_pass_ratio = percentage(kpi.pass_count, kpi.total_count);
                Ok(kpi)
            },
        )?;

        let operator_sql = format!(
            "SELECT
                operator_code, COUNT(*), COALESCE(SUM(primary_duration_ns),0),
                COALESCE(SUM(CASE WHEN qc_status='pass' THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN qc_status='pass' THEN primary_duration_ns ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN qc_status='fail' THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN qc_status='fail' THEN primary_duration_ns ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN qc_status='pending' THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN qc_status='pending' THEN primary_duration_ns ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN uploaded=1 THEN 1 ELSE 0 END),0),
                COALESCE(SUM(CASE WHEN uploaded=1 THEN primary_duration_ns ELSE 0 END),0),
                COUNT(DISTINCT CASE WHEN operate_date<>'' THEN operate_date END),
                COUNT(DISTINCT CASE WHEN COALESCE(NULLIF(task_code,''),task_dir)<>'' THEN COALESCE(NULLIF(task_code,''),task_dir) END)
             FROM episodes {where_sql}
             GROUP BY operator_code
             ORDER BY
                SUM(CASE WHEN qc_status='pass' THEN primary_duration_ns ELSE 0 END) DESC,
                SUM(primary_duration_ns) DESC,
                operator_code ASC"
        );
        let mut statement = connection.prepare(&operator_sql)?;
        let rows = statement.query_map(params_from_iter(args.iter()), |row| {
            let mut item = OperatorSummaryRow {
                operator_code: row.get(0)?,
                total_count: row.get(1)?,
                total_duration_ns: row.get(2)?,
                pass_count: row.get(3)?,
                pass_duration_ns: row.get(4)?,
                fail_count: row.get(5)?,
                fail_duration_ns: row.get(6)?,
                pending_count: row.get(7)?,
                pending_duration_ns: row.get(8)?,
                uploaded_count: row.get(9)?,
                uploaded_duration_ns: row.get(10)?,
                work_days: row.get(11)?,
                task_count: row.get(12)?,
                ..Default::default()
            };
            item.inspected_pass_rate = percentage(item.pass_count, item.pass_count + item.fail_count);
            item.total_pass_ratio = percentage(item.pass_count, item.total_count);
            Ok(item)
        })?;
        response.operators = rows.collect::<std::result::Result<Vec<_>, _>>()?;

        let mut operators = Vec::new();
        let mut statement = connection.prepare(
            "SELECT DISTINCT operator_code FROM episodes WHERE operator_code<>'' ORDER BY operator_code"
        )?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        for row in rows {
            operators.push(row?);
        }

        let mut tasks = Vec::new();
        let mut statement = connection.prepare(
            "SELECT DISTINCT CASE WHEN task_code<>'' THEN task_code ELSE task_dir END
             FROM episodes
             WHERE task_code<>'' OR task_dir<>''
             ORDER BY 1"
        )?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        for row in rows {
            tasks.push(row?);
        }
        response.options = StatsFilterOptions { operators, tasks };
        Ok(response)
    }

    pub fn query_daily_operator_summary(&self, filter: &StatsFilter) -> Result<DailyOperatorResponse> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let (where_sql, args) = build_stats_where(filter);
        let sql = format!(
            "SELECT operator_code,
                    CASE WHEN operate_date<>'' THEN operate_date ELSE '未知日期' END,
                    COUNT(*),
                    COALESCE(SUM(primary_duration_ns),0),
                    COALESCE(SUM(CASE WHEN qc_status='pass' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='pass' THEN primary_duration_ns ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='fail' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='fail' THEN primary_duration_ns ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='pending' THEN 1 ELSE 0 END),0),
                    COALESCE(SUM(CASE WHEN qc_status='pending' THEN primary_duration_ns ELSE 0 END),0)
             FROM episodes {where_sql}
             GROUP BY operator_code, CASE WHEN operate_date<>'' THEN operate_date ELSE '未知日期' END
             ORDER BY operator_code ASC, 2 ASC"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(args.iter()), |row| {
            let mut item = DailyOperatorRow {
                operator_code: row.get(0)?,
                operate_date: row.get(1)?,
                total_count: row.get(2)?,
                total_duration_ns: row.get(3)?,
                pass_count: row.get(4)?,
                pass_duration_ns: row.get(5)?,
                fail_count: row.get(6)?,
                fail_duration_ns: row.get(7)?,
                pending_count: row.get(8)?,
                pending_duration_ns: row.get(9)?,
                ..Default::default()
            };
            item.inspected_pass_rate = percentage(item.pass_count, item.pass_count + item.fail_count);
            Ok(item)
        })?;
        Ok(DailyOperatorResponse {
            rows: rows.collect::<std::result::Result<Vec<_>, _>>()?,
        })
    }

    pub fn query_episode_detail(&self, episode_id: &str) -> Result<Option<serde_json::Value>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let mut detail = connection.query_row(
            "SELECT episode_id,path,group_name,scan_status,fin_file,file_size,
                    global_duration_ns,primary_topic,primary_duration_ns,metadata_json,
                    task_dir,task_code,task_name,qc_status,uploaded,inspector_username,device_sn,
                    operate_time,operate_unix_ns,operate_date,operate_time_source,
                    operator_code,operator_source,matched_schedule_rule,schedule_uncovered,
                    schedule_warning,primary_frame_count,first_seen_at,last_seen_at,source_bucket,
                    scan_error,fin_files_json,fin_mtime_ns,global_start_ns,global_end_ns,total_messages,
                    video_topic_count,site_code,dir_operator_suffix
             FROM episodes WHERE episode_id=?1",
            [episode_id],
            |row| {
                let metadata_raw: String = row.get(9)?;
                let metadata = serde_json::from_str::<serde_json::Value>(&metadata_raw)
                    .unwrap_or_else(|_| serde_json::json!({ "raw": metadata_raw }));
                let first_seen: i64 = row.get(27)?;
                let last_seen: i64 = row.get(28)?;
                let to_iso = timestamp_to_local_rfc3339;
                Ok(serde_json::json!({
                    "episodeId": row.get::<_, String>(0)?,
                    "relativePath": row.get::<_, String>(1)?,
                    "groupName": row.get::<_, String>(2)?,
                    "scanStatus": row.get::<_, String>(3)?,
                    "finFile": row.get::<_, String>(4)?,
                    "finFileSize": row.get::<_, i64>(5)?,
                    "globalDurationNs": row.get::<_, i64>(6)?,
                    "primaryTopic": row.get::<_, String>(7)?,
                    "primaryDurationNs": row.get::<_, i64>(8)?,
                    "metadata": metadata,
                    "metadataRaw": metadata_raw,
                    "taskDir": row.get::<_, String>(10)?,
                    "taskCode": row.get::<_, String>(11)?,
                    "taskName": row.get::<_, String>(12)?,
                    "qcStatus": row.get::<_, String>(13)?,
                    "uploaded": row.get::<_, i64>(14)? == 1,
                    "inspectorUsername": row.get::<_, String>(15)?,
                    "deviceSn": row.get::<_, String>(16)?,
                    "operateTime": row.get::<_, String>(17)?,
                    "operateUnixNs": row.get::<_, i64>(18)?,
                    "operateDate": row.get::<_, String>(19)?,
                    "operateTimeSource": row.get::<_, String>(20)?,
                    "operatorCode": row.get::<_, String>(21)?,
                    "operatorSource": row.get::<_, String>(22)?,
                    "matchedScheduleRule": row.get::<_, String>(23)?,
                    "scheduleUncovered": row.get::<_, i64>(24)? == 1,
                    "scheduleWarning": row.get::<_, String>(25)?,
                    "primaryFrameCount": row.get::<_, i64>(26)?,
                    "firstSeenAt": to_iso(first_seen),
                    "lastSeenAt": to_iso(last_seen),
                    "sourceBucket": row.get::<_, String>(29)?,
                    "scanError": row.get::<_, String>(30)?,
                    "finFilesJson": row.get::<_, String>(31)?,
                    "primaryFinFile": row.get::<_, String>(4)?,
                    "finMtimeNs": row.get::<_, i64>(32)?,
                    "globalStartNs": row.get::<_, i64>(33)?,
                    "globalEndNs": row.get::<_, i64>(34)?,
                    "totalMessages": row.get::<_, i64>(35)?,
                    "videoTopicCount": row.get::<_, i64>(36)?,
                    "siteCode": row.get::<_, String>(37)?,
                    "dirOperatorSuffix": row.get::<_, String>(38)?
                }))
            },
        ).optional()?;
        let Some(ref mut value) = detail else { return Ok(None); };

        // The Go detail endpoint exposes the QC snapshot as flat fields. Keep
        // the Rust metadata JSON for forward compatibility, while also
        // promoting all parsed QC/meta/upload fields to the same top-level
        // response contract.
        let qc_metadata = value.get("metadata").cloned().unwrap_or(serde_json::Value::Null);
        if let (Some(target), Some(source)) = (value.as_object_mut(), qc_metadata.as_object()) {
            for (key, field) in source {
                target.entry(key.clone()).or_insert_with(|| field.clone());
            }
            if let Some(task_dir) = source.get("taskDir").and_then(serde_json::Value::as_object) {
                if let Some(site_code) = task_dir.get("siteCode") {
                    target.entry("siteCode").or_insert_with(|| site_code.clone());
                }
                if let Some(operator_suffix) = task_dir.get("operatorSuffix") {
                    target.entry("dirOperatorSuffix").or_insert_with(|| operator_suffix.clone());
                }
            }
        }
        value["qcMetadata"] = qc_metadata;

        let mut statement = connection.prepare(
            "SELECT topic,channel_id,schema_name,first_frame_ns,end_frame_ns,duration_ns,frame_count,is_primary
             FROM episode_video_topics WHERE episode_id=?1
             ORDER BY is_primary DESC, topic ASC"
        )?;
        let topics = statement.query_map([episode_id], |row| {
            Ok(serde_json::json!({
                "topic": row.get::<_, String>(0)?,
                "channelId": row.get::<_, i64>(1)?,
                "schemaName": row.get::<_, String>(2)?,
                "firstFrameNs": row.get::<_, i64>(3)?,
                "endFrameNs": row.get::<_, i64>(4)?,
                "durationNs": row.get::<_, i64>(5)?,
                "frameCount": row.get::<_, i64>(6)?,
                "isPrimary": row.get::<_, i64>(7)? == 1
            }))
        })?;
        let video_topics = topics.collect::<std::result::Result<Vec<_>, _>>()?;
        value["videoTopics"] = serde_json::Value::Array(video_topics);
        Ok(detail)
    }

    pub fn query_stats_episodes(&self, filter: &StatsFilter) -> Result<StatsEpisodeResponse> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let (where_sql, args) = build_stats_where(filter);
        let total: i64 = connection.query_row(
            &format!("SELECT COUNT(*) FROM episodes {where_sql}"),
            params_from_iter(args.iter()),
            |row| row.get(0),
        )?;
        let page = filter.page.max(1);
        let page_size = if filter.page_size == 0 { 50 } else { filter.page_size.clamp(1, 500) };
        let offset = (page.saturating_sub(1)).saturating_mul(page_size);
        let order = resolve_stats_episode_order(&filter.sort_by, &filter.sort_order);

        let mut query_args = args.clone();
        query_args.push(SqlValue::Integer(page_size as i64));
        query_args.push(SqlValue::Integer(offset.min(i64::MAX as usize) as i64));
        let sql = format!(
            "SELECT episode_id,path,task_dir,task_code,task_name,operate_time,operate_date,
                    operator_code,operator_source,scan_status,qc_status,uploaded,primary_topic,
                    primary_duration_ns,primary_frame_count,file_size,inspector_username,
                    schedule_warning,last_seen_at,source_bucket,metadata_json
             FROM episodes {where_sql}
             ORDER BY {order}
             LIMIT ? OFFSET ?"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(query_args.iter()), |row| {
            let timestamp: i64 = row.get(18)?;
            let metadata_raw: String = row.get(20)?;
            let metadata = serde_json::from_str::<serde_json::Value>(&metadata_raw)
                .unwrap_or(serde_json::Value::Null);
            let upload_completed_at = metadata.get("uploadCompletedAt")
                .and_then(serde_json::Value::as_str).unwrap_or("").to_string();
            Ok(StatsEpisodeItem {
                episode_id: row.get(0)?,
                relative_path: row.get(1)?,
                source_bucket: row.get(19)?,
                task_dir: row.get(2)?,
                task_code: row.get(3)?,
                task_name: row.get(4)?,
                operate_time: row.get(5)?,
                operate_date: row.get(6)?,
                operator_code: row.get(7)?,
                operator_source: row.get(8)?,
                scan_status: row.get(9)?,
                qc_status: row.get(10)?,
                uploaded: row.get::<_, i64>(11)? == 1,
                upload_completed_at,
                primary_topic: row.get(12)?,
                primary_duration_ns: row.get(13)?,
                primary_frame_count: row.get(14)?,
                fin_file_size: row.get(15)?,
                inspector_username: row.get(16)?,
                schedule_warning: row.get(17)?,
                last_seen_at: timestamp_to_local_rfc3339(timestamp),
            })
        })?;
        let items = rows.collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(StatsEpisodeResponse { total, page, page_size, items })
    }

    /// Return every filtered episode with the same metadata fields as the Go Excel report.
    pub fn query_export_episodes(&self, filter: &StatsFilter) -> Result<Vec<StatsExportRow>> {
        let connection = self.connection.lock().map_err(|_| anyhow::anyhow!("SQLite 数据库锁异常"))?;
        let (where_sql, args) = build_stats_where(filter);
        let sql = format!(
            "SELECT episode_id,task_dir,task_code,task_name,site_code,operate_time,operate_date,
                    operator_code,matched_schedule_rule,schedule_warning,dir_operator_suffix,qc_status,
                    uploaded,primary_topic,primary_duration_ns,primary_frame_count,global_duration_ns,
                    scan_status,scan_error,fin_file,file_size,inspector_username,first_seen_at,last_seen_at,
                    metadata_json,device_sn
             FROM episodes {where_sql}
             ORDER BY operate_unix_ns DESC,episode_id DESC"
        );
        let mut statement = connection.prepare(&sql)?;
        let rows = statement.query_map(params_from_iter(args.iter()), |row| {
            let metadata_raw: String = row.get(24)?;
            let metadata = serde_json::from_str::<serde_json::Value>(&metadata_raw)
                .unwrap_or(serde_json::Value::Null);
            let first_seen: i64 = row.get(22)?;
            let last_seen: i64 = row.get(23)?;
            let timestamp = timestamp_to_local_rfc3339;
            let text = |key: &str| {
                metadata.get(key).and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .to_string()
            };
            let qc_duration_seconds = metadata.get("qcDurationSeconds")
                .and_then(serde_json::Value::as_f64)
                .unwrap_or(0.0);
            Ok(StatsExportRow {
                episode_id: row.get(0)?,
                task_dir: row.get(1)?,
                task_code: row.get(2)?,
                task_name: row.get(3)?,
                site_code: row.get(4)?,
                operate_time: row.get(5)?,
                operate_date: row.get(6)?,
                operator_code: row.get(7)?,
                matched_schedule_rule: row.get(8)?,
                schedule_warning: row.get(9)?,
                dir_operator_suffix: row.get(10)?,
                qc_status: row.get(11)?,
                qc_status_source: text("qcStatusSource"),
                uploaded: row.get::<_, i64>(12)? == 1,
                primary_topic: row.get(13)?,
                primary_duration_ns: row.get(14)?,
                primary_frame_count: row.get(15)?,
                global_duration_ns: row.get(16)?,
                qc_duration_seconds,
                scan_status: row.get(17)?,
                scan_error: row.get(18)?,
                primary_fin_file: row.get(19)?,
                fin_file_size: row.get(20)?,
                inspector_username: row.get(21)?,
                inspector_supplier: text("inspectorSupplier"),
                inspection_started_at: text("inspectionStartedAt"),
                inspection_ended_at: text("inspectionEndedAt"),
                upload_id: text("uploadId"),
                upload_prefix: text("uploadPrefix"),
                upload_completed_at: text("uploadCompletedAt"),
                device_sn: row.get(25)?,
                robot_id: text("robotId"),
                scene_name: text("sceneName"),
                first_seen_at: timestamp(first_seen),
                last_seen_at: timestamp(last_seen),
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>().map_err(Into::into)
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

fn percentage(numerator: i64, denominator: i64) -> f64 {
    if denominator <= 0 { 0.0 } else { numerator as f64 * 100.0 / denominator as f64 }
}

fn push_text_filter(conditions: &mut Vec<String>, args: &mut Vec<SqlValue>, condition: &str, value: &str) {
    conditions.push(condition.to_string());
    args.push(SqlValue::Text(value.to_string()));
}

fn resolve_stats_episode_order(sort_by: &str, sort_order: &str) -> String {
    let direction = if sort_order.trim().eq_ignore_ascii_case("asc") {
        "ASC"
    } else {
        "DESC"
    };
    match sort_by.trim() {
        "primary_duration_ns" => format!("primary_duration_ns {direction}, operate_unix_ns DESC"),
        "operator_code" => format!("operator_code {direction}, operate_unix_ns DESC"),
        "qc_status" => format!("qc_status {direction}, operate_unix_ns DESC"),
        "task_dir" => format!("task_dir {direction}, operate_unix_ns DESC"),
        "operate_time" => format!("operate_unix_ns {direction}, episode_id {direction}"),
        _ => "operate_unix_ns DESC, episode_id DESC".to_string(),
    }
}

fn build_stats_where(filter: &StatsFilter) -> (String, Vec<SqlValue>) {
    let mut conditions = Vec::new();
    let mut args = Vec::new();

    if !filter.date_from.trim().is_empty() {
        push_text_filter(&mut conditions, &mut args, "operate_date >= ?", filter.date_from.trim());
    }
    if !filter.date_to.trim().is_empty() {
        push_text_filter(&mut conditions, &mut args, "operate_date <= ?", filter.date_to.trim());
    }
    if !filter.operator_code.trim().is_empty() {
        push_text_filter(&mut conditions, &mut args, "operator_code = ?", filter.operator_code.trim());
    }
    if !filter.task_code.trim().is_empty() {
        conditions.push("(task_code = ? OR task_dir = ?)".into());
        args.push(SqlValue::Text(filter.task_code.trim().to_string()));
        args.push(SqlValue::Text(filter.task_code.trim().to_string()));
    }
    if !filter.qc_status.trim().is_empty() && filter.qc_status.trim() != "all" {
        push_text_filter(&mut conditions, &mut args, "qc_status = ?", filter.qc_status.trim());
    }
    match filter.scan_status.trim() {
        "ok" => conditions.push("scan_status = 'ok'".into()),
        "error" => conditions.push("scan_status <> 'ok'".into()),
        _ => {}
    }
    match filter.uploaded.trim() {
        "yes" => conditions.push("uploaded = 1".into()),
        "no" => conditions.push("uploaded = 0".into()),
        _ => {}
    }
    if filter.only_uncovered {
        conditions.push("schedule_warning <> ''".into());
    }
    if !filter.keyword.trim().is_empty() {
        let like = format!("%{}%", filter.keyword.trim());
        conditions.push("(episode_id LIKE ? OR task_dir LIKE ? OR task_name LIKE ? OR inspector_username LIKE ? OR device_sn LIKE ?)".into());
        for _ in 0..5 {
            args.push(SqlValue::Text(like.clone()));
        }
    }
    if conditions.is_empty() {
        (String::new(), args)
    } else {
        (format!("WHERE {}", conditions.join(" AND ")), args)
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    #[test]
    fn episode_sorting_matches_go_supported_fields_and_whitespace() {
        assert_eq!(
            super::resolve_stats_episode_order(" primary_duration_ns ", " asc "),
            "primary_duration_ns ASC, operate_unix_ns DESC"
        );
        assert_eq!(
            super::resolve_stats_episode_order("operate_time", "ASC"),
            "operate_unix_ns ASC, episode_id ASC"
        );
        assert_eq!(
            super::resolve_stats_episode_order("operate_date", "asc"),
            "operate_unix_ns DESC, episode_id DESC"
        );
        assert_eq!(
            super::resolve_stats_episode_order("primaryDurationNs", "asc"),
            "operate_unix_ns DESC, episode_id DESC"
        );
        assert_eq!(
            super::resolve_stats_episode_order("operator_code", " asc "),
            "operator_code ASC, operate_unix_ns DESC"
        );
    }

    #[test]
    fn timestamp_format_preserves_epoch_and_uses_local_offset() {
        let timestamp = 1_765_000_000_i64;
        let formatted = super::timestamp_to_local_rfc3339(timestamp);
        let parsed = chrono::DateTime::parse_from_rfc3339(&formatted).unwrap();
        let expected_offset = chrono::Local.timestamp_opt(timestamp, 0).single().unwrap()
            .offset().local_minus_utc();
        assert_eq!(parsed.timestamp(), timestamp);
        assert_eq!(parsed.offset().local_minus_utc(), expected_offset);
    }

    use super::*;

    #[test]
    fn upload_history_upsert_is_idempotent_and_preserves_frozen_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        let mut record = UploadRecord {
            source_id: "task/episode".into(),
            episode_id: "episode".into(),
            task_dir: "task".into(),
            owner_id: "user-1".into(),
            upload_id: "upload-1".into(),
            review_id: "review-1".into(),
            bucket: "bucket".into(),
            region: "region".into(),
            endpoint: "endpoint".into(),
            prefix: "prefix".into(),
            status: "uploading".into(),
            resumed: true,
            file_count: 2,
            total_bytes: 4096,
            duration_seconds: 12.5,
            elapsed_ms: 0,
            meta_json: "{\"device\":\"robot\"}".into(),
            qc_record_json: "{\"status\":\"pass\"}".into(),
            manifest_json: "[{\"path\":\"record.FIN.mcap\"}]".into(),
            receipt_json: String::new(),
            error_message: String::new(),
            started_at: "2026-12-23T08:00:00Z".into(),
            completed_at: String::new(),
        };
        store.upsert_upload_record(&record).unwrap();
        record.status = "completed".into();
        record.receipt_json = "{\"status\":\"complete\"}".into();
        record.completed_at = "2026-12-23T08:01:00Z".into();
        store.upsert_upload_record(&record).unwrap();

        let connection = store.connection.lock().unwrap();
        let (count, status, meta, manifest, receipt): (i64,String,String,String,String) =
            connection.query_row(
                "SELECT COUNT(*),MAX(status),MAX(meta_json),MAX(manifest_json),MAX(receipt_json)
                 FROM upload_records WHERE source_id='task/episode' AND upload_id='upload-1'",
                [],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
            ).unwrap();
        assert_eq!(count, 1);
        assert_eq!(status, "completed");
        assert_eq!(meta, "{\"device\":\"robot\"}");
        assert_eq!(manifest, "[{\"path\":\"record.FIN.mcap\"}]");
        assert_eq!(receipt, "{\"status\":\"complete\"}");

        let mut next_session = record.clone();
        next_session.upload_id = "upload-2".into();
        next_session.status = "uploading".into();
        next_session.receipt_json.clear();
        next_session.completed_at.clear();
        store.upsert_upload_record(&next_session).unwrap();
        assert!(store.update_upload_record_status(
            "user-1", "task/episode", "upload-1", "error", "old session failed", "",
        ).unwrap());
        let connection = store.connection.lock().unwrap();
        let mut statement = connection.prepare(
            "SELECT upload_id,status FROM upload_records ORDER BY upload_id",
        ).unwrap();
        let rows = statement.query_map([], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)))
            .unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
        assert_eq!(rows, vec![
            ("upload-1".to_owned(), "error".to_owned()),
            ("upload-2".to_owned(), "uploading".to_owned()),
        ]);
    }

    #[test]
    fn qc_status_all_filter_trims_whitespace_like_go() {
        let filter = StatsFilter {
            qc_status: " all ".into(),
            ..StatsFilter::default()
        };
        let (where_sql, args) = build_stats_where(&filter);
        assert!(where_sql.is_empty());
        assert!(args.is_empty());

        let filter = StatsFilter {
            qc_status: " pass ".into(),
            ..StatsFilter::default()
        };
        let (where_sql, args) = build_stats_where(&filter);
        assert!(where_sql.contains("qc_status = ?"));
        assert_eq!(args, vec![SqlValue::Text("pass".into())]);
    }

    #[test]
    fn initializes_scan_audit_schema_and_migrates_scan_counters() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        let connection = store.connection.lock().unwrap();
        for column in ["schedule_source","inserted_count","updated_count","cache_hit_count","error_count"] {
            let exists: i64 = connection.query_row(
                "SELECT COUNT(*) FROM pragma_table_info('scan_runs') WHERE name=?1",
                [column],
                |row| row.get(0),
            ).unwrap();
            assert_eq!(exists,1,"missing scan_runs.{column}");
        }
        let table_exists: i64 = connection.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='episode_status_logs'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(table_exists,1);
    }

    #[test]
    fn upload_task_rows_persist_and_are_scoped_by_owner() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("upload-tasks.sqlite");
        let store = Store::open(&db_path).unwrap();
        let task = UploadTaskRecord {
            owner_id: "account-a".into(),
            source_id: "task/episode-1".into(),
            episode_id: "episode-1".into(),
            status: "uploading".into(),
            upload_id: "upload-1".into(),
            prefix: "supplier/task/episode-1/".into(),
            progress: 0.375,
            transferred_bytes: 384,
            total_bytes: 1024,
            speed_bytes_per_sec: 128.0,
            current_file: "record.FIN.mcap".into(),
            part_size: 4 * 1024 * 1024,
            part_count: 8,
            part_parallel: 4,
            error_message: String::new(),
            recovery_note: String::new(),
            retry_at_unix_ms: 0,
            retry_count: 1,
            manual_retry_only: false,
            completed_at: String::new(),
            updated_at: "2026-12-21T10:00:00Z".into(),
        };
        store.upsert_upload_task(&task).unwrap();
        assert_eq!(store.load_upload_tasks("account-a").unwrap(), vec![task.clone()]);
        assert!(store.has_upload_task_for_source("task/episode-1").unwrap());
        assert!(!store.has_upload_task_for_source("missing").unwrap());
        assert!(store.load_upload_tasks("account-b").unwrap().is_empty());
        assert_eq!(
            store.load_upload_tasks_by_ids(
                "account-a",
                &["task/episode-1".to_owned(), "missing".to_owned()],
            ).unwrap(),
            vec![task.clone()],
        );
        assert!(store.load_upload_tasks_by_ids(
            "account-b",
            &["task/episode-1".to_owned()],
        ).unwrap().is_empty());
        assert!(store.load_upload_tasks_by_ids("account-a", &[]).unwrap().is_empty());
        drop(store);

        let reopened = Store::open(&db_path).unwrap();
        assert_eq!(reopened.load_upload_tasks("account-a").unwrap(), vec![task.clone()]);
        assert!(reopened.delete_upload_task("account-a", "task/episode-1").unwrap());
        assert!(reopened.load_upload_tasks("account-a").unwrap().is_empty());
    }

    #[test]
    fn enqueue_upload_task_never_overwrites_active_or_completed_states() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(temp.path().join("upload-enqueue-guard.sqlite")).unwrap();
        let mut task = UploadTaskRecord {
            owner_id: "account-a".into(),
            source_id: "task/episode-guard".into(),
            episode_id: "episode-guard".into(),
            status: "queued".into(),
            progress: 0.25,
            transferred_bytes: 25,
            total_bytes: 100,
            updated_at: "first".into(),
            ..UploadTaskRecord::default()
        };
        assert!(store.enqueue_upload_task(&task).unwrap());

        for status in [
            "queued", "preparing", "authorizing", "uploading",
            "verifying", "completing", "paused", "completed",
        ] {
            task.status = status.to_owned();
            task.progress = 0.75;
            task.transferred_bytes = 75;
            task.updated_at = format!("preserve-{status}");
            store.upsert_upload_task(&task).unwrap();

            let mut replacement = task.clone();
            replacement.status = "queued".into();
            replacement.progress = 0.0;
            replacement.transferred_bytes = 0;
            replacement.updated_at = "replacement".into();
            assert!(!store.enqueue_upload_task(&replacement).unwrap(), "{status}");

            let saved = store.load_upload_tasks("account-a").unwrap().remove(0);
            assert_eq!(saved.status, status);
            assert_eq!(saved.progress, 0.75);
            assert_eq!(saved.transferred_bytes, 75);
            assert_eq!(saved.updated_at, format!("preserve-{status}"));
        }

        for status in ["error", "cancelled"] {
            task.status = status.to_owned();
            store.upsert_upload_task(&task).unwrap();
            let mut retry = task.clone();
            retry.status = "queued".into();
            retry.progress = 0.0;
            retry.transferred_bytes = 0;
            retry.updated_at = format!("retry-{status}");
            assert!(store.enqueue_upload_task(&retry).unwrap(), "{status}");
            let saved = store.load_upload_tasks("account-a").unwrap().remove(0);
            assert_eq!(saved.status, "queued");
            assert_eq!(saved.progress, 0.0);
            assert_eq!(saved.updated_at, format!("retry-{status}"));
        }
    }

    #[test]
    fn upload_task_control_status_preserves_transfer_counters() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(temp.path().join("upload-task-status.sqlite")).unwrap();
        let task = UploadTaskRecord {
            owner_id: "account-a".into(),
            source_id: "task/episode-2".into(),
            status: "uploading".into(),
            progress: 0.4,
            transferred_bytes: 40,
            total_bytes: 100,
            current_file: "record.FIN.mcap".into(),
            ..UploadTaskRecord::default()
        };
        store.upsert_upload_task(&task).unwrap();

        assert_eq!(
            store.control_upload_task_status("account-a", "task/episode-2", "pause", "now").unwrap(),
            Some("paused".into())
        );
        let paused = store.load_upload_tasks("account-a").unwrap().remove(0);
        assert_eq!(paused.status, "paused");
        assert_eq!(paused.progress, 0.4);
        assert_eq!(paused.transferred_bytes, 40);
        assert_eq!(paused.current_file, "record.FIN.mcap");

        assert_eq!(
            store.control_upload_task_status("account-a", "task/episode-2", "resume", "later").unwrap(),
            Some("queued".into())
        );
        assert_eq!(
            store.control_upload_task_status("account-a", "task/episode-2", "cancel", "later").unwrap(),
            Some("cancelled".into())
        );
        assert_eq!(
            store.control_upload_task_status("account-a", "task/episode-2", "resume", "later").unwrap(),
            None
        );
    }

    #[test]
    fn upload_task_control_transitions_do_not_overwrite_pause() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(temp.path().join("upload-controls.sqlite")).unwrap();
        let mut task = UploadTaskRecord {
            owner_id: "account-a".into(),
            source_id: "task/episode-1".into(),
            status: "queued".into(),
            upload_id: "upload-session".into(),
            total_bytes: 100,
            ..UploadTaskRecord::default()
        };
        store.upsert_upload_task(&task).unwrap();

        task.status = "preparing".into();
        assert!(store.update_upload_task_if_status(&task, "queued").unwrap());

        task.status = "paused".into();
        store.upsert_upload_task(&task).unwrap();

        task.status = "authorizing".into();
        assert!(!store.update_upload_task_if_status(&task, "preparing").unwrap());
        task.status = "uploading".into();
        task.transferred_bytes = 50;
        task.progress = 0.5;
        assert!(!store.update_upload_task_progress(&task).unwrap());

        let stored = store.load_upload_tasks("account-a").unwrap().remove(0);
        assert_eq!(stored.status, "paused");
        assert_eq!(stored.transferred_bytes, 0);
    }

    #[test]
    fn upload_task_upsert_rejects_missing_owner_or_source() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(temp.path().join("upload-tasks.sqlite")).unwrap();
        let mut task = UploadTaskRecord::default();
        task.source_id = "task/episode-1".into();
        assert!(store.upsert_upload_task(&task).is_err());
        task.owner_id = "account-a".into();
        task.source_id.clear();
        assert!(store.upsert_upload_task(&task).is_err());
    }

    #[test]
    fn persists_upload_receipt_metadata_without_creating_missing_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        let receipt = crate::uploader::UploadReceipt {
            status: "complete".into(),
            upload_id: "upload-123".into(),
            prefix: "supplier/task/episode".into(),
            completed_at: "2026-12-23T10:00:00Z".into(),
            identity: crate::uploader::RecordingIdentity {
                final_file: "record.FIN.mcap".into(),
                size: 4096,
                mtime_ms: 1234.5,
                record_sha256: Some("sha256-value".into()),
            },
        };
        assert!(!store.save_upload_receipt("missing-episode", &receipt).unwrap());
        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "INSERT INTO episodes(
                    episode_id,path,scan_status,first_seen_at,last_seen_at
                 ) VALUES('episode-receipt','/data/episode','ok',1,1)",
                [],
            ).unwrap();
        }
        assert!(store.save_upload_receipt("episode-receipt", &receipt).unwrap());
        let connection = store.connection.lock().unwrap();
        let values: (i64,i64,String,String,String,String,i64,String,String) = connection.query_row(
            "SELECT uploaded,has_upload_receipt,upload_status,upload_id,upload_prefix,
                    upload_completed_at,upload_final_size,upload_final_file,upload_record_sha256
             FROM episodes WHERE episode_id='episode-receipt'",
            [],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,
                     row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?)),
        ).unwrap();
        assert_eq!(values, (
            1,1,"complete".into(),"upload-123".into(),"supplier/task/episode".into(),
            "2026-12-23T10:00:00Z".into(),4096,"record.FIN.mcap".into(),"sha256-value".into()
        ));
    }

    #[test]
    fn marks_existing_episode_uploaded_without_creating_missing_rows() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        assert!(!store.mark_episode_uploaded("missing-episode").unwrap());
        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "INSERT INTO episodes(
                    episode_id,path,scan_status,first_seen_at,last_seen_at
                 ) VALUES('episode-uploaded','/data/episode','ok',1,1)",
                [],
            ).unwrap();
        }
        assert!(store.mark_episode_uploaded("episode-uploaded").unwrap());
        let connection = store.connection.lock().unwrap();
        let uploaded: i64 = connection.query_row(
            "SELECT uploaded FROM episodes WHERE episode_id='episode-uploaded'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(uploaded, 1);
    }

    #[test]
    fn opens_database_and_initializes_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stats.sqlite");
        let store = Store::open(&path).unwrap();
        assert_eq!(store.count_episodes().unwrap(), 0);
        assert_eq!(store.overview().unwrap(), Overview::default());
        assert!(path.exists());
    }

    #[test]
    fn export_query_returns_go_report_metadata_fields() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("export-query.sqlite")).unwrap();
        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "INSERT INTO episodes(
                    episode_id,path,scan_status,fin_file,file_size,global_duration_ns,
                    primary_topic,primary_duration_ns,primary_frame_count,metadata_json,
                    task_dir,task_code,site_code,dir_operator_suffix,task_name,
                    qc_status,uploaded,inspector_username,device_sn,operate_time,
                    operate_unix_ns,operate_date,operate_time_source,operator_code,
                    operator_source,matched_schedule_rule,schedule_uncovered,schedule_warning,
                    first_seen_at,last_seen_at
                 ) VALUES(
                    'export-episode','data/export-episode','ok','main.FIN.mcap',1234,9000000000,
                    '/cam_head_f/video',8000000000,80,
                    ?1,'PRT-544_site_001_op02','PRT-544','site_001','op02','整理任务',
                    'pass',1,'inspector-a','SN-001','2026-12-01 08:00:00.000',
                    1796112000000000000,'2026-12-01','folder_name','op02','dir_suffix',
                    'disk schedule','0','',1760000000,1760000100
                 )",
                [r#"{
                    "qcStatusSource":".qc_pass",
                    "qcDurationSeconds":58.25,
                    "inspectorSupplier":"qc-supplier",
                    "inspectionStartedAt":"2026-12-01T08:10:00Z",
                    "inspectionEndedAt":"2026-12-01T08:11:00Z",
                    "uploadId":"upload-123",
                    "uploadPrefix":"oss/galbot/task",
                    "uploadCompletedAt":"2026-12-01T08:12:00Z",
                    "robotId":"robot-01",
                    "sceneName":"living-room"
                }"#],
            ).unwrap();
        }

        let rows = store.query_export_episodes(&StatsFilter::default()).unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.episode_id, "export-episode");
        assert_eq!(row.task_code, "PRT-544");
        assert_eq!(row.site_code, "site_001");
        assert_eq!(row.qc_status_source, ".qc_pass");
        assert_eq!(row.qc_duration_seconds, 58.25);
        assert_eq!(row.inspector_supplier, "qc-supplier");
        assert_eq!(row.inspection_started_at, "2026-12-01T08:10:00Z");
        assert_eq!(row.upload_id, "upload-123");
        assert_eq!(row.upload_prefix, "oss/galbot/task");
        assert_eq!(row.robot_id, "robot-01");
        assert_eq!(row.scene_name, "living-room");
        assert!(row.first_seen_at.starts_with("2025-10-09"));
        assert!(row.last_seen_at.starts_with("2025-10-09"));
    }

    #[test]
    fn episode_video_topics_schema_persists_primary_flag() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("primary-topic.sqlite")).unwrap();
        let connection = store.connection.lock().unwrap();
        let exists: i64 = connection.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('episode_video_topics') WHERE name='is_primary'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(exists, 1);
    }

    #[test]
    fn episode_detail_promotes_structured_qc_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("detail.sqlite")).unwrap();
        let connection = store.connection.lock().unwrap();
        connection.execute(
            r#"INSERT INTO episodes(
                episode_id,path,scan_status,fin_file,file_size,global_duration_ns,
                primary_topic,primary_duration_ns,metadata_json,task_dir,task_code,
                task_name,qc_status,uploaded,inspector_username,device_sn,
                operate_time,operate_unix_ns,operate_date,operate_time_source,
                operator_code,operator_source,matched_schedule_rule,schedule_uncovered,
                schedule_warning,primary_frame_count,first_seen_at,last_seen_at
             ) VALUES(
                'episode-qc-detail','data/episode-qc-detail','ok','episode.FIN.mcap',10,100,
                '/cam_head_f/video',100,'{
                  "qcStatus":"pass","qcStatusSource":".qc_pass",
                  "inspectorId":"ins-01","inspectorUsername":"inspector-a",
                  "inspectorSupplier":"supplier-qc","collectorId":"col-01",
                  "collectorUsername":"collector-a","collectorSupplier":"supplier-col",
                  "qcStartTimeUnix":"1760000000","qcEndTimeUnix":"1760000060",
                  "qcStartTimeNs":"1760000000000000000","qcEndTimeNs":"1760000060000000000",
                  "qcDurationSeconds":60.0,"qcTimingSource":"statistics",
                  "qcRecordRaw":"{ \"status\": \"pass\" }",
                  "metaTaskId":"PRT-001","taskInstruction":"move object",
                  "environmentId":"env-1","deviceSn":"SN-01",
                  "uploadStatus":"complete","uploadId":"upload-1",
                  "uploadPrefix":"oss/prefix","uploadFinalFile":"episode.FIN.mcap",
                  "uploadFinalSize":10,"uploadRecordSha256":"sha256-value",
                  "uploaded":true
                }',
                'PRT-001_op01','PRT-001','task-a','pass',1,'inspector-a','SN-01',
                '2026-12-15 09:00:00.000',1760000000000000000,'2026-12-15',
                'folder_name','op01','dir_suffix','','0','',90,1760000000,1760000001
             )"#,
            [],
        ).unwrap();
        drop(connection);

        let detail = store.query_episode_detail("episode-qc-detail").unwrap().unwrap();
        assert_eq!(detail["qcStatus"], "pass");
        assert_eq!(detail["inspectorId"], "ins-01");
        assert_eq!(detail["collectorUsername"], "collector-a");
        assert_eq!(detail["qcStartTimeUnix"], "1760000000");
        assert_eq!(detail["qcEndTimeNs"], "1760000060000000000");
        assert_eq!(detail["taskInstruction"], "move object");
        assert_eq!(detail["environmentId"], "env-1");
        assert_eq!(detail["uploadId"], "upload-1");
        assert_eq!(detail["uploadFinalSize"], 10);
        assert_eq!(detail["qcMetadata"]["qcRecordRaw"], r#"{ "status": "pass" }"#);
    }

    #[test]
    fn status_log_records_qc_operator_or_relative_path_changes_only() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("audit.sqlite")).unwrap();
        let mut connection = store.connection.lock().unwrap();
        let tx = connection.transaction().unwrap();
        log_episode_status_change(
            &tx,"episode-1","pass","pass","op01","op01","data/episode-1","data/episode-1",100
        ).unwrap();
        log_episode_status_change(
            &tx,"episode-1","pass","fail","op01","op01","data/episode-1","data/episode-1",101
        ).unwrap();
        log_episode_status_change(
            &tx,"episode-1","fail","fail","op01","op02","data/episode-1","data/episode-1",102
        ).unwrap();
        log_episode_status_change(
            &tx,"episode-1","fail","fail","op02","op02","data/episode-1","data2/episode-1",103
        ).unwrap();
        tx.commit().unwrap();
        let count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM episode_status_logs WHERE episode_id='episode-1'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(count,3);
        let latest: (String,String,i64) = connection.query_row(
            "SELECT old_relative_path,new_relative_path,changed_at
             FROM episode_status_logs ORDER BY id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?)),
        ).unwrap();
        assert_eq!(latest.0,"data/episode-1");
        assert_eq!(latest.1,"data2/episode-1");
        assert_eq!(latest.2,103);
    }

    #[test]
    fn replaces_and_lists_schedule_rules_transactionally() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        let (rules, warnings) = schedule::parse_text(
            "op01 08:00-12:00\n2026-12-15 op02 13:00-18:00\n",
            "import_text",
        ).unwrap();
        assert!(warnings.is_empty());
        store.replace_schedules(&rules).unwrap();
        let saved = store.list_schedules().unwrap();
        assert_eq!(saved.len(), 2);
        assert_eq!(saved[0].operator_code, "op02");
        assert!(saved.iter().all(|rule| rule.id > 0 && !rule.updated_at.is_empty()));
        store.replace_schedules(&[]).unwrap();
        assert!(store.list_schedules().unwrap().is_empty());
    }

    #[test]
    fn backfills_legacy_metadata_into_statistics_columns() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "INSERT INTO episodes(
                    episode_id,path,group_name,scan_status,primary_topic,metadata_json,
                    first_seen_at,last_seen_at
                ) VALUES(?1,?2,'group','ok','/cam/video',?3,1,1)",
                params![
                    "episode-legacy",
                    "/data/data_original/PRT-544_site_001_op02/episode-legacy",
                    serde_json::json!({
                        "qcStatus": "pass",
                        "uploaded": true,
                        "taskName": "整理任务",
                        "taskDir": {"taskCode":"PRT-544"},
                        "inspector": {"username":"qc-user"},
                        "meta": {"device_sn":"SN-01"},
                        "operateTime": {
                            "operateTime":"2026-12-01 08:00:00.000",
                            "operateUnixNs": 1_700_000_000_i64,
                            "operateDate":"2026-12-01",
                            "timeSource":"folder_name"
                        },
                        "operatorCode":"op02",
                        "operatorSource":"disk_schedule",
                        "matchedScheduleRule":"op02 08:00-12:00",
                        "scheduleUncovered":false,
                        "scheduleWarning":""
                    }).to_string()
                ],
            ).unwrap();
            connection.execute(
                "INSERT INTO episode_video_topics(
                    episode_id,topic,channel_id,frame_count
                ) VALUES('episode-legacy','/cam/video',1,99)",
                [],
            ).unwrap();
            backfill_stats_columns(&connection).unwrap();
            let values: (String,String,String,i64,i64,String,String,String,i64) = connection.query_row(
                "SELECT task_dir,task_code,task_name,uploaded,primary_frame_count,
                        inspector_username,device_sn,operator_code,operate_unix_ns
                 FROM episodes WHERE episode_id='episode-legacy'",
                [],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,
                          row.get(5)?,row.get(6)?,row.get(7)?,row.get(8)?))
            ).unwrap();
            assert_eq!(values.0, "PRT-544_site_001_op02");
            assert_eq!(values.1, "PRT-544");
            assert_eq!(values.2, "整理任务");
            assert_eq!(values.3, 1);
            assert_eq!(values.4, 99);
            assert_eq!(values.5, "qc-user");
            assert_eq!(values.6, "SN-01");
            assert_eq!(values.7, "op02");
            assert_eq!(values.8, 1_700_000_000);
        }
    }

    #[test]
    fn returns_episode_detail_with_metadata_and_video_topics() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("detail.sqlite")).unwrap();
        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "INSERT INTO episodes(
                    episode_id,path,group_name,scan_status,fin_file,file_size,
                    global_duration_ns,primary_topic,primary_duration_ns,metadata_json,
                    first_seen_at,last_seen_at
                 ) VALUES('episode-detail','/data/task/episode-detail','task','ok','FIN.mcap',
                          4096,5_000_000_000,'/cam_arm_l/color/video',5_000_000_000,
                          '{\"qcStatus\":\"pass\",\"collector\":{\"username\":\"operator-a\"}}',100,200)",
                [],
            ).unwrap();
            connection.execute(
                "INSERT INTO episode_video_topics(
                    episode_id,topic,channel_id,schema_name,first_frame_ns,end_frame_ns,duration_ns,frame_count,is_primary
                 ) VALUES('episode-detail','/cam_arm_l/color/video',1,'schema',1000,5000001000,5000000000,12,0)",
                [],
            ).unwrap();
            connection.execute(
                "INSERT INTO episode_video_topics(
                    episode_id,topic,channel_id,schema_name,first_frame_ns,end_frame_ns,duration_ns,frame_count,is_primary
                 ) VALUES('episode-detail','/aaa/secondary',2,'schema',1000,3000001000,3000000000,8,1)",
                [],
            ).unwrap();
        }
        let detail = store.query_episode_detail("episode-detail").unwrap().unwrap();
        assert_eq!(detail["episodeId"], "episode-detail");
        assert_eq!(detail["metadata"]["qcStatus"], "pass");
        // Go orders the topic list by the persisted is_primary flag,
        // independently of the episode's primary_topic string.
        assert_eq!(detail["videoTopics"][0]["topic"], "/aaa/secondary");
        assert_eq!(detail["videoTopics"][0]["frameCount"], 8);
        assert_eq!(detail["videoTopics"][0]["isPrimary"], true);
        assert_eq!(detail["videoTopics"][1]["topic"], "/cam_arm_l/color/video");
        assert_eq!(detail["videoTopics"][1]["isPrimary"], false);
        assert!(store.query_episode_detail("missing").unwrap().is_none());
    }


    #[test]
    fn daily_operator_summary_orders_by_display_date_like_go() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("daily-order.sqlite")).unwrap();
        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "INSERT INTO episodes(episode_id,path,scan_status,first_seen_at,last_seen_at,operate_date,operator_code,qc_status,primary_duration_ns)
                 VALUES('ep-unknown','data/ep-unknown','ok',0,0,'','op01','pass',10)",
                [],
            ).unwrap();
            connection.execute(
                "INSERT INTO episodes(episode_id,path,scan_status,first_seen_at,last_seen_at,operate_date,operator_code,qc_status,primary_duration_ns)
                 VALUES('ep-dated','data/ep-dated','ok',0,0,'2026-12-01','op01','pass',20)",
                [],
            ).unwrap();
        }

        let summary = store.query_daily_operator_summary(&StatsFilter::default()).unwrap();
        assert_eq!(summary.rows.len(), 2);
        assert_eq!(summary.rows[0].operate_date, "2026-12-01");
        assert_eq!(summary.rows[1].operate_date, "未知日期");
    }

    #[test]
    fn aggregates_personnel_duration_and_filters_episode_details() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("stats.sqlite")).unwrap();
        {
            let connection = store.connection.lock().unwrap();
            let insert = "INSERT INTO episodes(
                episode_id,path,scan_status,task_dir,task_code,task_name,qc_status,uploaded,
                inspector_username,operate_time,operate_unix_ns,operate_date,operator_code,
                operator_source,schedule_warning,primary_topic,primary_duration_ns,
                primary_frame_count,file_size,first_seen_at,last_seen_at
            ) VALUES(
                ?1,?2,'ok',?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'disk_schedule',
                ?13,'/video',?14,?15,?16,100,200
            )";
            for episode in [
                ("ep-pass-10", "PRT-001_op01", "PRT-001", "搬运任务", "pass", 1, "inspector-a", "2026-12-01 08:00:00", 10, "2026-12-01", "op01", "", 10_000_000_000_i64, 100_i64, 1024_i64),
                ("ep-pass-30", "PRT-001_op01", "PRT-001", "搬运任务", "pass", 0, "inspector-a", "2026-12-01 09:00:00", 20, "2026-12-01", "op01", "", 30_000_000_000_i64, 300_i64, 2048_i64),
                ("ep-fail-20", "PRT-002_op02", "PRT-002", "整理任务", "fail", 1, "inspector-b", "2026-12-02 10:00:00", 30, "2026-12-02", "op02", "超出排班时间", 20_000_000_000_i64, 200_i64, 4096_i64),
                ("ep-pending-40", "misc", "", "", "pending", 0, "", "", 0, "", "未分配", "", 40_000_000_000_i64, 400_i64, 8192_i64),
            ] {
                connection.execute(
                    insert,
                    params![
                        episode.0, episode.0, episode.1, episode.2, episode.3, episode.4,
                        episode.5, episode.6, episode.7, episode.8, episode.9, episode.10,
                        episode.11, episode.12, episode.13, episode.14
                    ],
                ).unwrap();
            }
        }

        let summary = store.query_stats_summary(&StatsFilter::default()).unwrap();
        assert_eq!(summary.kpi.total_count, 4);
        assert_eq!(summary.kpi.total_duration_ns, 100_000_000_000);
        assert_eq!(summary.kpi.pass_count, 2);
        assert_eq!(summary.kpi.pass_duration_ns, 40_000_000_000);
        assert_eq!(summary.kpi.fail_count, 1);
        assert_eq!(summary.kpi.pending_count, 1);
        assert_eq!(summary.kpi.uploaded_count, 2);
        assert_eq!(summary.kpi.uploaded_duration_ns, 30_000_000_000);
        assert_eq!(summary.kpi.operator_count, 3);
        assert_eq!(summary.kpi.task_count, 3);
        assert_eq!(summary.kpi.schedule_uncovered_count, 1);
        assert!((summary.kpi.inspected_pass_rate - 66.6667).abs() < 0.01);

        let op01 = summary.operators.iter().find(|row| row.operator_code == "op01").unwrap();
        assert_eq!(op01.total_count, 2);
        assert_eq!(op01.total_duration_ns, 40_000_000_000);
        assert_eq!(op01.work_days, 1);
        assert_eq!(op01.task_count, 1);

        let daily = store.query_daily_operator_summary(&StatsFilter::default()).unwrap();
        assert_eq!(daily.rows.len(), 3);
        let op01_day = daily.rows.iter()
            .find(|row| row.operator_code == "op01" && row.operate_date == "2026-12-01")
            .unwrap();
        assert_eq!(op01_day.total_count, 2);
        assert_eq!(op01_day.pass_duration_ns, 40_000_000_000);
        assert_eq!(op01_day.total_duration_ns, op01.total_duration_ns);

        let mut uncovered = StatsFilter::default();
        uncovered.only_uncovered = true;
        assert_eq!(store.query_stats_summary(&uncovered).unwrap().kpi.total_count, 1);

        let mut task_filter = StatsFilter::default();
        task_filter.task_code = "PRT-001".into();
        assert_eq!(store.query_stats_episodes(&task_filter).unwrap().total, 2);

        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "UPDATE episodes SET source_bucket='data_original' WHERE episode_id='ep-pass-30'",
                [],
            ).unwrap();
        }

        {
            let connection = store.connection.lock().unwrap();
            connection.execute(
                "UPDATE episodes SET metadata_json=?1 WHERE episode_id='ep-pass-30'",
                [r#"{"uploadCompletedAt":"2026-12-19T08:09:10Z"}"#],
            ).unwrap();
        }

        let mut detail_filter = StatsFilter::default();
        detail_filter.operator_code = "op01".into();
        detail_filter.page = 1;
        detail_filter.page_size = 1;
        detail_filter.sort_by = "primaryDurationNs".into();
        detail_filter.sort_order = "desc".into();
        let page = store.query_stats_episodes(&detail_filter).unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].episode_id, "ep-pass-30");
        assert_eq!(page.items[0].source_bucket, "data_original");
        assert_eq!(page.items[0].primary_duration_ns, 30_000_000_000);
        assert_eq!(page.items[0].upload_completed_at, "2026-12-19T08:09:10Z");

        let workbook = crate::export::generate(&store, &StatsFilter::default()).unwrap();
        assert!(workbook.len() > 1_000);
        assert_eq!(&workbook[..2], b"PK");
    }
}


#[cfg(test)]
mod metadata_backup_tests {
    use super::*;
    #[test]
    fn metadata_backup_journal_survives_reopen_and_status_transition() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.sqlite");
        let store = Store::open(&path).unwrap();
        let id = store.save_metadata_backup(
            "episode-1","directory-hash",Some("{\"old\":true}"),None,
            "{\"new\":true}","{\"status\":\"pass\"}",
        ).unwrap();
        let pending = store.pending_metadata_backup("directory-hash").unwrap().unwrap();
        assert_eq!(pending.0,id);
        assert_eq!(pending.3,"{\"old\":true}");
        assert_eq!(pending.4,"");
        drop(store);
        let reopened = Store::open(&path).unwrap();
        assert_eq!(reopened.pending_metadata_backup("directory-hash").unwrap().unwrap().0,id);
        reopened.update_metadata_backup_status(id,"committed").unwrap();
        assert!(reopened.pending_metadata_backup("directory-hash").unwrap().is_none());
    }


}

#[cfg(test)]
mod upload_review_sync_tests {
    use super::*;

    #[test]
    fn review_sync_status_is_scoped_to_episode() {
        let temp = tempfile::tempdir().unwrap();
        let store = Store::open(temp.path().join("state.db")).unwrap();
        store.enqueue_review_sync("user-a", "episode-a", r#"{"status":"pass"}"#).unwrap();
        store.enqueue_review_sync("user-a", "episode-b", r#"{"status":"pass"}"#).unwrap();
        assert_eq!(
            store.review_sync_status("user-a", "episode-a").unwrap(),
            Some(("pending".to_owned(), String::new()))
        );
        assert_eq!(store.review_sync_status("user-a", "episode-c").unwrap(), None);
        store.reject_review_sync("user-a", "episode-a", "rejected").unwrap();
        assert_eq!(
            store.review_sync_status("user-a", "episode-a").unwrap(),
            Some(("failed".to_owned(), "rejected".to_owned()))
        );
        assert_eq!(store.review_sync_status("user-b", "episode-a").unwrap(), None);
    }

    #[test]
    fn review_sync_queue_is_persistent_and_scoped_to_cloud_user() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("review-queue.sqlite")).unwrap();
        store.enqueue_review_sync("", "task/offline", r#"{"status":"pending"}"#).unwrap();
        assert_eq!(store.claim_unowned_review_sync("user-a").unwrap(), 1);
        assert_eq!(store.pending_review_sync("user-a").unwrap().len(), 1);
        assert_eq!(store.review_sync_counts("user-a").unwrap(), (1, 0));
        assert_eq!(store.review_sync_counts("user-b").unwrap(), (0, 0));
        assert!(store.pending_review_sync("user-b").unwrap().is_empty());
        store.finish_review_sync("user-a", "task/offline").unwrap();

        store.enqueue_review_sync("user-a", "task/episode-1", r#"{"status":"pass"}"#).unwrap();
        store.enqueue_review_sync("user-b", "task/episode-1", r#"{"status":"fail"}"#).unwrap();
        store.enqueue_review_sync("", "task/episode-1", r#"{"status":"pending"}"#).unwrap();
        assert_eq!(store.claim_unowned_review_sync("user-a").unwrap(), 1);
        assert!(store.pending_review_sync("").unwrap().is_empty());
        assert_eq!(store.pending_review_sync("user-a").unwrap()[0].1, r#"{"status":"pending"}"#);

        let user_a = store.pending_review_sync("user-a").unwrap();
        assert_eq!(user_a, vec![("task/episode-1".to_owned(), r#"{"status":"pending"}"#.to_owned())]);

        store.fail_review_sync("user-a", "task/episode-1", "offline").unwrap();
        assert_eq!(store.pending_review_sync("user-a").unwrap().len(), 1);
        drop(store);

        let reopened = Store::open(dir.path().join("review-queue.sqlite")).unwrap();
        assert_eq!(reopened.pending_review_sync("user-a").unwrap().len(), 1);
        reopened.reject_review_sync("user-a", "task/episode-1", "HTTP 422 [INVALID_META]").unwrap();
        assert_eq!(reopened.failed_review_sync("user-a").unwrap()[0].1, "HTTP 422 [INVALID_META]");
        assert!(reopened.retry_review_sync("user-a", "task/episode-1").unwrap());
        assert_eq!(reopened.review_sync_counts("user-a").unwrap(), (1, 0));
        assert!(reopened.pending_review_sync("user-a").unwrap().iter().any(|row| row.0 == "task/episode-1"));
        assert_eq!(reopened.pending_review_sync("user-b").unwrap().len(), 1);
        reopened.finish_review_sync("user-b", "task/episode-1").unwrap();
    }
}


#[cfg(test)]
mod upload_record_reconcile_tests {
    use super::*;

    #[test]
    fn reconciliation_updates_only_the_exact_account_and_upload_session() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("upload-history.sqlite")).unwrap();
        store.upsert_upload_record(&UploadRecord {
            source_id: "task/episode".to_owned(),
            episode_id: "episode-uuid".to_owned(),
            owner_id: "user-a".to_owned(),
            upload_id: "upload-session-1".to_owned(),
            prefix: "old/prefix/".to_owned(),
            status: "error".to_owned(),
            error_message: "interrupted".to_owned(),
            started_at: "2026-12-24T09:00:00Z".to_owned(),
            ..Default::default()
        }).unwrap();
        // The same source/session key may exist independently under another
        // cloud account and must not steal or overwrite the first account's row.
        store.upsert_upload_record(&UploadRecord {
            source_id: "task/episode".to_owned(),
            episode_id: "episode-uuid".to_owned(),
            owner_id: "user-b".to_owned(),
            upload_id: "upload-session-1".to_owned(),
            prefix: "other-account/prefix/".to_owned(),
            status: "uploading".to_owned(),
            ..Default::default()
        }).unwrap();

        // A retry within the same OSS session starts a new measured attempt.
        // Keep the history start timestamp aligned with elapsed_ms for that attempt.
        store.upsert_upload_record(&UploadRecord {
            source_id: "task/episode".to_owned(),
            episode_id: "episode-uuid".to_owned(),
            owner_id: "user-a".to_owned(),
            upload_id: "upload-session-1".to_owned(),
            status: "uploading".to_owned(),
            started_at: "2026-12-24T09:30:00Z".to_owned(),
            ..Default::default()
        }).unwrap();

        let receipt = crate::uploader::UploadReceipt {
            status: "complete".to_owned(),
            upload_id: "upload-session-1".to_owned(),
            prefix: "new/prefix/".to_owned(),
            completed_at: "2026-12-24T10:00:00Z".to_owned(),
            identity: crate::uploader::RecordingIdentity {
                final_file: "capture.FIN.mcap".to_owned(),
                size: 1024,
                mtime_ms: 1_700_000_000_000.0,
                record_sha256: Some("a".repeat(64)),
            },
        };

        assert!(!store.reconcile_upload_record(
            "user-b", "task/episode", "upload-session-1", &receipt,
        ).unwrap());
        assert!(!store.reconcile_upload_record(
            "user-a", "task/episode", "different-session", &receipt,
        ).unwrap());
        assert!(store.reconcile_upload_record(
            "user-a", "task/episode", "upload-session-1", &receipt,
        ).unwrap());

        let connection = store.connection.lock().unwrap();
        let row: (String, String, String, String, String, i64, String) = connection.query_row(
            "SELECT status,prefix,completed_at,error_message,receipt_json,elapsed_ms,started_at
             FROM upload_records WHERE user_id='user-a' AND source_id='task/episode'
               AND upload_id='upload-session-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)),
        ).unwrap();
        assert_eq!(row.0, "completed");
        assert_eq!(row.1, "new/prefix/");
        assert_eq!(row.2, "2026-12-24T10:00:00Z");
        assert!(row.3.is_empty());
        assert_eq!(row.5, 1_800_000);
        assert_eq!(row.6, "2026-12-24T09:30:00Z");
        let saved_receipt: crate::uploader::UploadReceipt = serde_json::from_str(&row.4).unwrap();
        assert_eq!(saved_receipt.upload_id, "upload-session-1");
        assert_eq!(saved_receipt.prefix, "new/prefix/");
        drop(connection);

        let connection = store.connection.lock().unwrap();
        let other_account: (String, String) = connection.query_row(
            "SELECT status,prefix FROM upload_records
             WHERE user_id='user-b' AND source_id='task/episode'
               AND upload_id='upload-session-1'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(other_account.0, "uploading");
        assert_eq!(other_account.1, "other-account/prefix/");
    }
}


#[cfg(test)]
mod upload_history_index_migration_tests {
    use super::*;

    #[test]
    fn migrates_legacy_global_upload_history_index_to_account_scope() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy-upload-history.sqlite");
        {
            let connection = Connection::open(&path).unwrap();
            connection.execute_batch(
                "CREATE TABLE upload_records (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_id TEXT NOT NULL DEFAULT '',
                    episode_id TEXT NOT NULL,
                    user_id TEXT NOT NULL DEFAULT '',
                    upload_id TEXT NOT NULL DEFAULT '',
                    started_at TEXT NOT NULL DEFAULT ''
                 );
                 CREATE UNIQUE INDEX idx_upload_records_source_upload
                   ON upload_records(source_id, upload_id);"
            ).unwrap();
        }

        let store = Store::open(&path).unwrap();
        let connection = store.connection.lock().unwrap();
        let legacy_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type='index' AND name='idx_upload_records_source_upload'",
            [],
            |row| row.get(0),
        ).unwrap();
        let scoped_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type='index' AND name='idx_upload_records_owner_source_upload'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(legacy_count, 0);
        assert_eq!(scoped_count, 1);
    }
}


#[cfg(test)]
mod upload_task_reconcile_tests {
    use super::*;

    #[test]
    fn reconciliation_completes_only_matching_non_active_upload_tasks() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("upload-tasks.sqlite")).unwrap();
        let base = UploadTaskRecord {
            owner_id: "user-a".to_owned(),
            source_id: "task/episode".to_owned(),
            episode_id: "episode-uuid".to_owned(),
            status: "error".to_owned(),
            upload_id: "session-a".to_owned(),
            prefix: "stale/prefix/".to_owned(),
            total_bytes: 4096,
            transferred_bytes: 1024,
            retry_count: 3,
            retry_at_unix_ms: 1234,
            error_message: "interrupted".to_owned(),
            ..Default::default()
        };
        store.upsert_upload_task(&base).unwrap();
        store.upsert_upload_task(&UploadTaskRecord {
            owner_id: "user-b".to_owned(),
            status: "paused".to_owned(),
            ..base.clone()
        }).unwrap();
        store.upsert_upload_task(&UploadTaskRecord {
            owner_id: "user-a".to_owned(),
            source_id: "task/active".to_owned(),
            status: "uploading".to_owned(),
            ..base.clone()
        }).unwrap();

        assert!(!store.reconcile_upload_task(
            "user-a", "task/episode", "different-session", "", "2026-12-24T10:00:00Z",
        ).unwrap());
        assert!(!store.reconcile_upload_task(
            "user-b", "task/episode", "session-a", "", "2026-12-24T10:00:00Z",
        ).unwrap());
        assert!(!store.reconcile_upload_task(
            "user-a", "task/active", "session-a", "", "2026-12-24T10:00:00Z",
        ).unwrap());
        assert!(store.reconcile_upload_task(
            "user-a", "task/episode", "session-a", "fresh/prefix/", "2026-12-24T10:00:00Z",
        ).unwrap());

        let tasks = store.load_upload_tasks("user-a").unwrap();
        let completed = tasks.iter().find(|task| task.source_id == "task/episode").unwrap();
        assert_eq!(completed.status, "completed");
        assert_eq!(completed.prefix, "fresh/prefix/");
        assert_eq!(completed.progress, 1.0);
        assert_eq!(completed.transferred_bytes, 4096);
        assert_eq!(completed.retry_count, 0);
        assert_eq!(completed.retry_at_unix_ms, 0);
        assert!(completed.error_message.is_empty());
        assert_eq!(completed.completed_at, "2026-12-24T10:00:00Z");
        let active = tasks.iter().find(|task| task.source_id == "task/active").unwrap();
        assert_eq!(active.status, "uploading");
        let other_account = store.load_upload_tasks("user-b").unwrap();
        assert_eq!(other_account[0].status, "paused");
    }
}


#[cfg(test)]
mod upload_task_progress_session_tests {
    use super::*;

    #[test]
    fn stale_worker_progress_cannot_overwrite_a_new_upload_session() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("upload-progress.sqlite")).unwrap();
        let current = UploadTaskRecord {
            owner_id: "user-a".to_owned(),
            source_id: "task/episode".to_owned(),
            episode_id: "episode-uuid".to_owned(),
            status: "uploading".to_owned(),
            upload_id: "session-new".to_owned(),
            prefix: "new/prefix/".to_owned(),
            total_bytes: 1000,
            transferred_bytes: 100,
            progress: 0.1,
            ..Default::default()
        };
        store.upsert_upload_task(&current).unwrap();

        let mut stale = current.clone();
        stale.upload_id = "session-old".to_owned();
        stale.transferred_bytes = 900;
        stale.progress = 0.9;
        stale.current_file = "old-file.bin".to_owned();
        assert!(!store.update_upload_task_progress(&stale).unwrap());

        let mut fresh = current.clone();
        fresh.transferred_bytes = 400;
        fresh.progress = 0.4;
        fresh.current_file = "new-file.bin".to_owned();
        assert!(store.update_upload_task_progress(&fresh).unwrap());

        let stored = store.load_upload_tasks("user-a").unwrap().remove(0);
        assert_eq!(stored.upload_id, "session-new");
        assert_eq!(stored.transferred_bytes, 400);
        assert_eq!(stored.progress, 0.4);
        assert_eq!(stored.current_file, "new-file.bin");
    }
}
