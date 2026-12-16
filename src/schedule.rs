use serde::Serialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
};

pub const SCHEDULE_FILE_NAME: &str = "人员.txt";
pub const UNASSIGNED_OPERATOR: &str = "未分配";

pub fn strip_drive_to_relative_path(raw_path: &str) -> String {
    let normalized = raw_path.trim().replace('\\', "/");
    let without_drive = if normalized.as_bytes().get(1) == Some(&b':') { &normalized[2..] } else { normalized.as_str() };
    let relative = without_drive.trim_start_matches('/');
    if relative.is_empty() { ".".into() } else { relative.to_string() }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rule {
    #[serde(default)]
    pub id: i64,
    pub work_date: String,
    pub operator_code: String,
    pub start_minute: u16,
    pub end_minute: u16,
    pub start_text: String,
    pub end_text: String,
    pub source: String,
    pub note: String,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Clone, Debug, Default)]
struct LoadedSchedule {
    rules: Vec<Rule>,
    path: String,
    found: bool,
    error: String,
}

#[derive(Clone, Debug, Default)]
struct MatchResult {
    operator_code: String,
    source: String,
    matched_rule: String,
    uncovered: bool,
    warning: String,
}

pub fn parse_text(content: &str, source: &str) -> Result<(Vec<Rule>, Vec<String>), String> {
    let cleaned = content.strip_prefix('\u{feff}').unwrap_or(content);
    let mut rules = Vec::new();
    let mut warnings = Vec::new();

    for (index, raw_line) in cleaned.lines().enumerate() {
        let line_number = index + 1;
        let mut line = raw_line.trim().to_string();
        if line.is_empty() || line.starts_with('#') || line.starts_with("//") {
            continue;
        }
        if let Some(hash_index) = line.find('#').filter(|index| *index > 0) {
            line = line[..hash_index].trim().to_string();
        }
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 2 {
            warnings.push(format!("第 {line_number} 行格式无法识别，已跳过: {raw_line}"));
            continue;
        }

        let mut work_date = String::new();
        let mut operator_index = 0usize;
        if let Some(date) = normalize_date_token(fields[0]) {
            if fields.len() < 3 {
                warnings.push(format!("第 {line_number} 行缺少时间段，已跳过: {raw_line}"));
                continue;
            }
            work_date = date;
            operator_index = 1;
        }

        let operator_code = fields[operator_index].trim();
        let range_expr = fields[operator_index + 1..].join("");
        if operator_code.is_empty() || range_expr.is_empty() {
            warnings.push(format!("第 {line_number} 行人员编号或时间段为空，已跳过"));
            continue;
        }

        for range in split_range_list(&range_expr) {
            match parse_time_range(&range) {
                Ok((start_minute, end_minute, start_text, end_text)) => rules.push(Rule {
                    id: 0,
                    work_date: work_date.clone(),
                    operator_code: operator_code.to_string(),
                    start_minute,
                    end_minute,
                    start_text,
                    end_text,
                    source: source.to_string(),
                    note: String::new(),
                    updated_at: String::new(),
                }),
                Err(error) => warnings.push(format!(
                    "第 {line_number} 行时段 \"{range}\" 无效（{error}），已跳过"
                )),
            }
        }
    }

    if rules.is_empty() && !warnings.is_empty() {
        return Err(format!(
            "未解析出任何有效排班规则（{}）",
            warnings.join("; ")
        ));
    }
    Ok((rules, warnings))
}

fn normalize_date_token(token: &str) -> Option<String> {
    let bytes = token.as_bytes();
    let mut pos = 0usize;
    let year = parse_digits(bytes, &mut pos, 4)?;
    if pos < bytes.len() && matches!(bytes[pos], b'-' | b'/' | b'.') {
        pos += 1;
    }
    let month = parse_digits(bytes, &mut pos, 2)?;
    if pos < bytes.len() && matches!(bytes[pos], b'-' | b'/' | b'.') {
        pos += 1;
    }
    let day = parse_digits(bytes, &mut pos, 2)?;
    if pos != bytes.len() || year < 2000 || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    Some(format!("{year:04}-{month:02}-{day:02}"))
}

fn parse_digits(bytes: &[u8], pos: &mut usize, count: usize) -> Option<u32> {
    let end = (*pos).checked_add(count)?;
    let part = bytes.get(*pos..end)?;
    if !part.iter().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    *pos = end;
    std::str::from_utf8(part).ok()?.parse().ok()
}

fn split_range_list(expression: &str) -> Vec<String> {
    expression
        .replace('，', ",")
        .replace('；', ",")
        .replace(';', ",")
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect()
}

fn parse_time_range(expression: &str) -> Result<(u16, u16, String, String), String> {
    let normalized = expression
        .trim()
        .replace('：', ":")
        .replace('至', "-")
        .replace('~', "-")
        .replace('～', "-")
        .replace('—', "-");
    let parts: Vec<&str> = normalized.split('-').collect();
    if parts.len() != 2 {
        return Err("缺少起止分隔符".into());
    }
    let (start, start_text) = parse_clock_minute(parts[0], false)?;
    let (end, end_text) = parse_clock_minute(parts[1], true)?;
    if start == end {
        return Err("开始与结束时间不能相同".into());
    }
    Ok((start, end, start_text, end_text))
}

fn parse_clock_minute(raw: &str, allow_24: bool) -> Result<(u16, String), String> {
    let parts: Vec<&str> = raw.trim().split(':').collect();
    if parts.len() != 2 {
        return Err("时间格式应为 HH:MM".into());
    }
    let hour: u16 = parts[0].parse().map_err(|_| "小时无效")?;
    let minute: u16 = parts[1].parse().map_err(|_| "分钟无效")?;
    if allow_24 && hour == 24 && minute == 0 {
        return Ok((1440, "24:00".into()));
    }
    if hour > 23 || minute > 59 {
        return Err("时间超出范围".into());
    }
    Ok((hour * 60 + minute, format!("{hour:02}:{minute:02}")))
}

fn load_disk_schedule(scan_path: &Path) -> LoadedSchedule {
    let clean_scan = crate::discover::absolute_clean(scan_path)
        .unwrap_or_else(|_| scan_path.to_path_buf());
    let ancestors: Vec<PathBuf> = clean_scan.ancestors().map(Path::to_path_buf).collect();
    let mut candidates = Vec::new();

    // On Windows, the volume-root schedule takes precedence over every nested file.
    #[cfg(windows)]
    if let Some(root) = ancestors.last() {
        candidates.push(root.join(SCHEDULE_FILE_NAME));
    }
    for ancestor in ancestors {
        let candidate = ancestor.join(SCHEDULE_FILE_NAME);
        if !candidates.iter().any(|existing: &PathBuf| {
            existing.to_string_lossy().eq_ignore_ascii_case(&candidate.to_string_lossy())
        }) {
            candidates.push(candidate);
        }
    }

    for candidate in candidates {
        if !candidate.is_file() {
            continue;
        }
        let content = match fs::read_to_string(&candidate) {
            Ok(content) => content,
            Err(error) => return LoadedSchedule {
                path: candidate.to_string_lossy().into_owned(),
                found: true,
                error: format!("读取排班文件 {} 失败: {error}", candidate.display()),
                ..Default::default()
            },
        };
        return match parse_text(&content, "disk_txt") {
            Ok((rules, _warnings)) => LoadedSchedule {
                rules,
                path: candidate.to_string_lossy().into_owned(),
                found: true,
                error: String::new(),
            },
            Err(error) => LoadedSchedule {
                path: candidate.to_string_lossy().into_owned(),
                found: true,
                error,
                ..Default::default()
            },
        };
    }
    LoadedSchedule::default()
}

fn assign_operator(
    operate_date: &str,
    second_of_day: u32,
    has_operate_time: bool,
    dir_suffix: &str,
    rules: &[Rule],
) -> MatchResult {
    assign_operator_with_source(operate_date, second_of_day, has_operate_time, dir_suffix, rules, "disk_schedule")
}

fn assign_operator_with_source(
    operate_date: &str,
    second_of_day: u32,
    has_operate_time: bool,
    dir_suffix: &str,
    rules: &[Rule],
    source: &str,
) -> MatchResult {
    if has_operate_time && !rules.is_empty() {
        if let Some(rule) = match_rule_set(rules, operate_date, second_of_day) {
            return MatchResult {
                operator_code: rule.operator_code.clone(),
                source: source.into(),
                matched_rule: format_matched_rule(rule),
                ..Default::default()
            };
        }
    }

    let suffix = dir_suffix.trim();
    let mut result = if !suffix.is_empty() {
        MatchResult {
            operator_code: suffix.to_string(),
            source: "dir_suffix".into(),
            ..Default::default()
        }
    } else {
        MatchResult {
            operator_code: UNASSIGNED_OPERATOR.into(),
            source: "unassigned".into(),
            ..Default::default()
        }
    };

    if !rules.is_empty() {
        result.uncovered = true;
        result.warning = build_uncovered_warning(
            operate_date,
            second_of_day,
            has_operate_time,
            rules,
            &result,
        );
    }
    result
}

fn match_rule_set<'a>(rules: &'a [Rule], operate_date: &str, second_of_day: u32) -> Option<&'a Rule> {
    let date_rules: Vec<&Rule> = rules
        .iter()
        .filter(|rule| !rule.work_date.is_empty() && rule.work_date == operate_date)
        .collect();
    let default_rules: Vec<&Rule> = rules.iter().filter(|rule| rule.work_date.is_empty()).collect();

    if let Some(rule) = match_by_second(&date_rules, second_of_day) {
        return Some(rule);
    }
    match_by_second(&default_rules, second_of_day)
}

fn match_by_second<'a>(rules: &[&'a Rule], second_of_day: u32) -> Option<&'a Rule> {
    rules
        .iter()
        .find(|rule| in_time_interval(second_of_day, rule.start_minute as u32 * 60, rule.end_minute as u32 * 60, false))
        .copied()
        .or_else(|| {
            rules
                .iter()
                .find(|rule| in_time_interval(second_of_day, rule.start_minute as u32 * 60, rule.end_minute as u32 * 60, true))
                .copied()
        })
}

fn in_time_interval(second: u32, start: u32, end: u32, include_end: bool) -> bool {
    if start == end {
        return false;
    }
    if start < end {
        if include_end { second >= start && second <= end } else { second >= start && second < end }
    } else if include_end {
        second >= start || second <= end
    } else {
        second >= start || second < end
    }
}

fn format_matched_rule(rule: &Rule) -> String {
    if rule.work_date.is_empty() {
        format!("{} {}-{}", rule.operator_code, rule.start_text, rule.end_text)
    } else {
        format!("{} {} {}-{}", rule.work_date, rule.operator_code, rule.start_text, rule.end_text)
    }
}

fn build_uncovered_warning(
    operate_date: &str,
    second_of_day: u32,
    has_operate_time: bool,
    rules: &[Rule],
    fallback: &MatchResult,
) -> String {
    let fallback_text = if fallback.source == "dir_suffix" {
        format!("已回退目录后缀「{}」", fallback.operator_code)
    } else {
        "已归属「未分配」".into()
    };
    if !has_operate_time {
        return format!("无法解析文件夹操作时间，未能匹配排班时段；{fallback_text}");
    }
    let clock = format!(
        "{:02}:{:02}:{:02}",
        second_of_day / 3600,
        (second_of_day % 3600) / 60,
        second_of_day % 60
    );
    let date = if operate_date.is_empty() { "未知日期" } else { operate_date };
    format!(
        "操作时间 {date} {clock} 未落入排班范围（{}）；{fallback_text}",
        summarize_effective_rules(rules, operate_date)
    )
}

fn summarize_effective_rules(rules: &[Rule], operate_date: &str) -> String {
    let mut date_rules = Vec::new();
    let mut default_rules = Vec::new();
    for rule in rules {
        let item = format!("{} {}-{}", rule.operator_code, rule.start_text, rule.end_text);
        if !rule.work_date.is_empty() {
            if rule.work_date == operate_date {
                date_rules.push(item);
            }
        } else {
            default_rules.push(item);
        }
    }
    date_rules.extend(default_rules);
    if date_rules.len() > 6 {
        return format!("{} 等共 {} 条", date_rules[..6].join("、"), date_rules.len());
    }
    if date_rules.is_empty() {
        "当日无适用时段".into()
    } else {
        date_rules.join("、")
    }
}

fn schedule_label(loaded: &LoadedSchedule, db_rules: &[Rule]) -> String {
    if !loaded.rules.is_empty() {
        format!("磁盘排班: {}", loaded.path)
    } else if loaded.found && loaded.error.is_empty() {
        // An existing but empty/comment-only file is valid. Go reports the
        // disk file as the source even though assignment falls back to DB rules.
        format!("磁盘排班: {}", loaded.path)
    } else if loaded.found {
        // Go keeps the disk parse/read error in scan audit even when DB rules
        // are used as the assignment fallback.
        format!("磁盘排班解析异常({}): {}", loaded.path, loaded.error)
    } else if !db_rules.is_empty() {
        format!("库内排班({}条)", db_rules.len())
    } else {
        "目录后缀/未分配".into()
    }
}

pub fn apply_to_result(result: &mut crate::scanner::ResultData) {
    apply_to_result_with_db(result, &[]);
}

pub fn apply_to_result_with_db(result: &mut crate::scanner::ResultData, db_rules: &[Rule]) {
    let mut schedules: HashMap<String, LoadedSchedule> = HashMap::new();
    let mut labels = Vec::new();
    let mut seen_labels = HashSet::new();
    let mut uncovered_count = 0usize;
    let mut warnings = Vec::new();

    for group in &mut result.groups {
        let loaded = schedules
            .entry(group.root_path.clone())
            .or_insert_with(|| load_disk_schedule(Path::new(&group.root_path)))
            .clone();
        let active_rules = if !loaded.rules.is_empty() { loaded.rules.as_slice() } else { db_rules };
        let label = schedule_label(&loaded, db_rules);
        if seen_labels.insert(label.clone()) {
            labels.push(label);
        }

        for item in &mut group.items {
            let operate = item.qc_metadata.get("operateTime").cloned().unwrap_or(Value::Null);
            let operate_date = operate.get("operateDate").and_then(Value::as_str).unwrap_or("");
            let second_of_day = operate.get("secondOfDay").and_then(Value::as_u64).unwrap_or(0) as u32;
            let has_operate_time = operate.get("valid").and_then(Value::as_bool).unwrap_or(false);
            let suffix = item.qc_metadata
                .get("taskDir")
                .and_then(|value| value.get("operatorSuffix"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let active_source = if !loaded.rules.is_empty() { "disk_schedule" } else { "db_schedule" };
            let matched = assign_operator_with_source(
                operate_date,
                second_of_day,
                has_operate_time,
                suffix,
                active_rules,
                active_source,
            );

            if !item.qc_metadata.is_object() {
                item.qc_metadata = json!({});
            }
            item.qc_metadata["operatorCode"] = json!(matched.operator_code);
            item.qc_metadata["operatorSource"] = json!(matched.source);
            item.qc_metadata["matchedScheduleRule"] = json!(matched.matched_rule);
            item.qc_metadata["scheduleUncovered"] = json!(matched.uncovered);
            item.qc_metadata["scheduleWarning"] = json!(matched.warning);
            item.operator_code = matched.operator_code.clone();
            item.operator_source = matched.source.clone();
            item.matched_schedule_rule = matched.matched_rule.clone();
            item.schedule_uncovered = matched.uncovered;
            item.schedule_warning = matched.warning.clone();

            if matched.uncovered {
                uncovered_count += 1;
                if warnings.len() < 50 {
                    let operate_time = operate.get("operateTime").and_then(Value::as_str).unwrap_or("");
                    warnings.push(json!({
                        "episodeId": item.name,
                        "operateTime": operate_time,
                        "operatorCode": matched.operator_code,
                        "warning": matched.warning
                    }));
                }
            }
        }
    }

    result.schedule_info = labels.join("；");
    result.schedule_uncovered_count = uncovered_count;
    result.schedule_warnings = warnings;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_drive_and_normalizes_path_separators() {
        assert_eq!(strip_drive_to_relative_path(r"E:\rosbagdata\data_original\task"), "rosbagdata/data_original/task");
        assert_eq!(strip_drive_to_relative_path("/mnt/data/task"), "mnt/data/task");
    }

    #[test]
    fn parses_default_and_date_specific_rules_with_multiple_ranges() {
        let content = "\u{feff}# 排班表\r\nop01 8:00-12:00\r\nop02 13:00-18:00\r\n2026-12-10 op03 09:00-11:30,14:00-16:00 # note\r\n";
        let (rules, warnings) = parse_text(content, "disk_txt").unwrap();
        assert_eq!(rules.len(), 4);
        assert!(warnings.is_empty());
        assert_eq!(rules[0].start_text, "08:00");
        assert_eq!(rules[3].operator_code, "op03");
        assert_eq!(rules[3].work_date, "2026-12-10");
    }

    #[test]
    fn date_specific_rules_take_priority_then_default_rules_apply() {
        let (rules, _) = parse_text(
            "op01 8:00-12:00\n2026-12-10 op03 09:00-11:30\n",
            "disk_txt",
        ).unwrap();
        let match_date = assign_operator("2026-12-10", 10 * 3600, true, "op02", &rules);
        assert_eq!(match_date.operator_code, "op03");
        assert_eq!(match_date.source, "disk_schedule");

        let fallback = assign_operator("2026-12-11", 10 * 3600, true, "op02", &rules);
        assert_eq!(fallback.operator_code, "op01");
        assert_eq!(fallback.source, "disk_schedule");
    }

    #[test]
    fn database_schedule_is_used_after_disk_schedule_and_before_directory_suffix() {
        let (rules, _) = parse_text("op03 08:00-12:00\n", "manual").unwrap();
        let result = assign_operator_with_source("2026-12-15", 9 * 3600, true, "op02", &rules, "db_schedule");
        assert_eq!(result.operator_code, "op03");
        assert_eq!(result.source, "db_schedule");
    }

    #[test]
    fn falls_back_to_directory_suffix_and_reports_uncovered_time() {
        let (rules, _) = parse_text("op01 8:00-12:00\n", "disk_txt").unwrap();
        let result = assign_operator("2026-12-09", 12 * 3600 + 30 * 60, true, "op02", &rules);
        assert_eq!(result.operator_code, "op02");
        assert_eq!(result.source, "dir_suffix");
        assert!(result.uncovered);
        assert!(result.warning.contains("12:30:00"));
    }

    #[test]
    fn supports_cross_midnight_and_24_hour_end() {
        let (overnight, _) = parse_text("op01 22:00-02:00\n", "disk_txt").unwrap();
        assert_eq!(
            assign_operator("", 1 * 3600, true, "", &overnight).operator_code,
            "op01"
        );
        assert_eq!(
            assign_operator("", 23 * 3600, true, "", &overnight).operator_code,
            "op01"
        );

        let (end_at_midnight, _) = parse_text("op02 20:00-24:00\n", "disk_txt").unwrap();
        assert_eq!(
            assign_operator("", 23 * 3600, true, "", &end_at_midnight).operator_code,
            "op02"
        );
    }

    #[test]
    fn loads_parent_schedule_file() {
        let temp = tempfile::tempdir().unwrap();
        let scan = temp.path().join("rosbagdata").join("data_original");
        fs::create_dir_all(&scan).unwrap();
        fs::write(temp.path().join(SCHEDULE_FILE_NAME), "op01 08:00-12:00\n").unwrap();
        let schedule = load_disk_schedule(&scan);
        assert!(schedule.found);
        assert_eq!(schedule.rules.len(), 1);
        assert_eq!(Path::new(&schedule.path).parent(), Some(temp.path()));
    }

    #[test]
    fn schedule_audit_label_matches_go_when_disk_file_is_invalid_or_empty() {
        let db_rules = vec![Rule {
            operator_code: "op01".into(),
            start_minute: 8 * 60,
            end_minute: 12 * 60,
            start_text: "08:00".into(),
            end_text: "12:00".into(),
            source: "manual".into(),
            ..Default::default()
        }];

        let invalid_disk = LoadedSchedule {
            path: "/data/人员.txt".into(),
            found: true,
            error: "未解析出任何有效排班规则".into(),
            ..Default::default()
        };
        assert_eq!(
            schedule_label(&invalid_disk, &db_rules),
            "磁盘排班解析异常(/data/人员.txt): 未解析出任何有效排班规则"
        );

        let empty_disk = LoadedSchedule {
            path: "/data/人员.txt".into(),
            found: true,
            ..Default::default()
        };
        assert_eq!(
            schedule_label(&empty_disk, &db_rules),
            "磁盘排班: /data/人员.txt"
        );

        let no_disk = LoadedSchedule::default();
        assert_eq!(schedule_label(&no_disk, &db_rules), "库内排班(1条)");
        assert_eq!(schedule_label(&no_disk, &[]), "目录后缀/未分配");
    }

    #[cfg(unix)]
    #[test]
    fn schedule_lookup_keeps_symlink_ancestors_like_go() {
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real-store");
        let real_schedule = real.join(SCHEDULE_FILE_NAME);
        let real_data = real.join("data_original");
        let alias_data = root.path().join("data_original");
        fs::create_dir_all(&real_data).unwrap();
        symlink(&real_data, &alias_data).unwrap();

        fs::write(root.path().join(SCHEDULE_FILE_NAME), "op-parent 08:00-12:00\n").unwrap();
        fs::write(&real_schedule, "op-real 08:00-12:00\n").unwrap();

        let schedule = load_disk_schedule(&alias_data);
        assert!(schedule.found);
        assert_eq!(schedule.rules[0].operator_code, "op-parent");
        assert_eq!(Path::new(&schedule.path), root.path().join(SCHEDULE_FILE_NAME));
    }

    #[test]
    fn invalid_schedule_returns_error_but_does_not_panic() {
        let result = parse_text("bad line\n", "disk_txt");
        assert!(result.is_err());
    }
}