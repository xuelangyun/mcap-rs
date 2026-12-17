use anyhow::Result;
use chrono::DateTime;
use rust_xlsxwriter::{Chart, ChartDataLabel, ChartLegendPosition, ChartSolidFill, ChartType, Color, ExcelDateTime, Format, FormatAlign, FormatBorder, Workbook, Worksheet};

use crate::store::{DailyOperatorRow, OperatorSummaryRow, StatsExportRow, StatsFilter, Store};

const NS_PER_DAY: f64 = 86_400_000_000_000.0;
const NS_PER_HOUR: f64 = 3_600_000_000_000.0;

const OPERATOR_HEADERS: [&str; 19] = [
    "采集人员", "总条数", "总时长", "总时长(秒)",
    "合格条数", "合格时长", "合格时长(秒)",
    "不合格条数", "不合格时长", "不合格时长(秒)",
    "待质检条数", "待质检时长", "待质检时长(秒)",
    "已质检合格率", "全部条目合格占比",
    "已上传条数", "已上传时长", "工作天数", "参与任务数",
];
const DAILY_HEADERS: [&str; 14] = [
    "采集人员", "操作日期", "人员-日期",
    "合格时长", "不合格时长", "待质检时长", "总时长",
    "合格时长(小时)", "不合格时长(小时)",
    "合格条数", "不合格条数", "待质检条数", "总条数", "已质检合格率",
];
const EPISODE_HEADERS: [&str; 36] = [
    "数据唯一ID", "任务目录", "标准任务号", "任务名称", "站点号",
    "操作时间", "操作日期",
    "采集人员", "命中排班规则", "排班提醒", "目录后缀人员",
    "质检状态", "质检状态来源", "是否已上传",
    "主视频Topic", "主视频时长", "主视频时长(秒)", "主视频帧数",
    "MCAP全局时长(秒)", "qc_record采集时长(秒)",
    "扫描状态", "扫描异常", "主FIN文件", "FIN大小(字节)",
    "质检员", "质检供应商",
    "质检开始时间", "质检结束时间",
    "UploadID", "OSS前缀", "上传完成时间",
    "设备SN", "机器人ID", "场景名称",
    "首次入库时间", "最近更新时间",
];

#[derive(Clone, Debug)]
struct OperatorChartSpan { operator: String, start_row: u32, end_row: u32 }

pub fn generate(store: &Store, filter: &StatsFilter) -> Result<Vec<u8>> {
    let summary = store.query_stats_summary(filter)?;
    let daily = store.query_daily_operator_summary(filter)?.rows;
    let episodes = store.query_export_episodes(filter)?;
    let mut workbook = Workbook::new();
    let header = Format::new()
        .set_bold()
        .set_font_color(Color::RGB(0x151B26))
        .set_font_size(11)
        .set_background_color(Color::RGB(0xEAF1FF))
        .set_align(FormatAlign::Center)
        .set_align(FormatAlign::VerticalCenter)
        .set_border_bottom(FormatBorder::Thin)
        .set_border_bottom_color(Color::RGB(0xB8C7E0));
    let text = Format::new().set_align(FormatAlign::VerticalCenter);
    let integer = Format::new()
        .set_num_format("#,##0")
        .set_align(FormatAlign::Right)
        .set_align(FormatAlign::VerticalCenter);
    let duration = Format::new()
        .set_num_format("[h]:mm:ss")
        .set_align(FormatAlign::Right)
        .set_align(FormatAlign::VerticalCenter);
    let seconds = Format::new()
        .set_num_format("0.000")
        .set_align(FormatAlign::Right)
        .set_align(FormatAlign::VerticalCenter);
    let hours = Format::new()
        .set_num_format("0.0")
        .set_align(FormatAlign::Right)
        .set_align(FormatAlign::VerticalCenter);
    let percent = Format::new()
        .set_num_format("0.00%")
        .set_align(FormatAlign::Right)
        .set_align(FormatAlign::VerticalCenter);
    let datetime = Format::new()
        .set_num_format("yyyy-mm-dd hh:mm:ss")
        .set_align(FormatAlign::Center)
        .set_align(FormatAlign::VerticalCenter);
    let date = Format::new()
        .set_num_format("yyyy-mm-dd")
        .set_align(FormatAlign::Center)
        .set_align(FormatAlign::VerticalCenter);
    let warning = Format::new()
        .set_font_color(Color::RGB(0x995400))
        .set_background_color(Color::RGB(0xFFF4E5))
        .set_align(FormatAlign::VerticalCenter);

    write_operator_sheet(&mut workbook, &header, &text, &integer, &duration, &seconds, &percent, &summary.operators)?;
    let spans = write_daily_sheet(&mut workbook, &header, &text, &integer, &duration, &hours, &percent, &date, &daily)?;
    write_chart_sheet(&mut workbook, &daily, &spans)?;
    write_episodes_sheet(&mut workbook, &header, &text, &integer, &warning, &duration, &seconds, &datetime, &date, &episodes)?;
    workbook.save_to_buffer().map_err(Into::into)
}

fn header_row(ws: &mut Worksheet, headers: &[&str], format: &Format) -> Result<()> {
    for (col, title) in headers.iter().enumerate() {
        ws.write_with_format(0, col as u16, *title, format)?;
    }
    ws.set_row_height(0, 24)?;
    ws.set_freeze_panes(1, 0)?;
    Ok(())
}

fn write_operator_sheet(
    workbook: &mut Workbook,
    header: &Format,
    text: &Format,
    integer: &Format,
    duration: &Format,
    seconds: &Format,
    percent: &Format,
    rows: &[OperatorSummaryRow],
) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("人员汇总")?;
    header_row(ws, &OPERATOR_HEADERS, header)?;
    for (idx, row) in rows.iter().enumerate() {
        let r = idx as u32 + 1;
        ws.write_string_with_format(r, 0, &row.operator_code, text)?;
        ws.write_number_with_format(r, 1, row.total_count as f64, integer)?;
        ws.write_number_with_format(r, 2, row.total_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 3, row.total_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 4, row.pass_count as f64, integer)?;
        ws.write_number_with_format(r, 5, row.pass_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 6, row.pass_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 7, row.fail_count as f64, integer)?;
        ws.write_number_with_format(r, 8, row.fail_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 9, row.fail_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 10, row.pending_count as f64, integer)?;
        ws.write_number_with_format(r, 11, row.pending_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 12, row.pending_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 13, row.inspected_pass_rate / 100.0, percent)?;
        ws.write_number_with_format(r, 14, row.total_pass_ratio / 100.0, percent)?;
        ws.write_number_with_format(r, 15, row.uploaded_count as f64, integer)?;
        ws.write_number_with_format(r, 16, row.uploaded_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 17, row.work_days as f64, integer)?;
        ws.write_number_with_format(r, 18, row.task_count as f64, integer)?;
    }
    let widths = [16.0,10.0,14.0,14.0,10.0,14.0,14.0,12.0,14.0,14.0,12.0,14.0,14.0,14.0,18.0,12.0,14.0,10.0,12.0];
    for (col, width) in widths.iter().enumerate() { ws.set_column_width(col as u16, *width)?; }
    Ok(())
}

fn write_daily_sheet(
    workbook: &mut Workbook,
    header: &Format,
    text: &Format,
    integer: &Format,
    duration: &Format,
    hours: &Format,
    percent: &Format,
    date: &Format,
    rows: &[DailyOperatorRow],
) -> Result<Vec<OperatorChartSpan>> {
    let ws = workbook.add_worksheet();
    ws.set_name("每日人员统计")?;
    header_row(ws, &DAILY_HEADERS, header)?;
    let mut spans: Vec<OperatorChartSpan> = Vec::new();
    for (idx, row) in rows.iter().enumerate() {
        let r = idx as u32 + 1;
        if spans.last().is_none_or(|span| span.operator != row.operator_code) {
            spans.push(OperatorChartSpan { operator: row.operator_code.clone(), start_row: r, end_row: r });
        } else if let Some(span) = spans.last_mut() {
            span.end_row = r;
        }
        ws.write_string_with_format(r, 0, &row.operator_code, text)?;
        write_datetime_or_text(ws, r, 1, &row.operate_date, date, text)?;
        ws.write_string_with_format(r, 2, format!("{} | {}", row.operator_code, row.operate_date), text)?;
        ws.write_number_with_format(r, 3, row.pass_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 4, row.fail_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 5, row.pending_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 6, row.total_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 7, row.pass_duration_ns as f64 / NS_PER_HOUR, hours)?;
        ws.write_number_with_format(r, 8, row.fail_duration_ns as f64 / NS_PER_HOUR, hours)?;
        ws.write_number_with_format(r, 9, row.pass_count as f64, integer)?;
        ws.write_number_with_format(r, 10, row.fail_count as f64, integer)?;
        ws.write_number_with_format(r, 11, row.pending_count as f64, integer)?;
        ws.write_number_with_format(r, 12, row.total_count as f64, integer)?;
        ws.write_number_with_format(r, 13, row.inspected_pass_rate / 100.0, percent)?;
    }
    let widths = [14.0,14.0,22.0,14.0,14.0,14.0,14.0,16.0,18.0,10.0,12.0,12.0,10.0,14.0];
    for (col, width) in widths.iter().enumerate() { ws.set_column_width(col as u16, *width)?; }
    Ok(spans)
}

fn write_chart_sheet(workbook: &mut Workbook, rows: &[DailyOperatorRow], spans: &[OperatorChartSpan]) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("每日时长柱状图")?;
    if rows.is_empty() {
        ws.write_string(0, 0, "当前筛选条件下暂无每日采集数据，无法生成柱状图。")?;
        return Ok(());
    }

    ws.write_string(0, 0, "按人员和日期拆分的合格 / 不合格时长（小时，堆积）")?;
    let last_row = rows.len() as u32;
    let mut overall = Chart::new(ChartType::ColumnStacked);
    overall.title().set_name("各采集人员每日合格 / 不合格时长（小时，堆积）");
    overall.y_axis().set_name("时长（小时）");
    overall.legend().set_position(ChartLegendPosition::Top);
    overall.y_axis().set_num_format("0.0");
    overall.add_series().set_name("合格时长")
        .set_categories(("每日人员统计", 1, 2, last_row, 2))
        .set_values(("每日人员统计", 1, 7, last_row, 7))
        .set_format(ChartSolidFill::new().set_color("#2E7D32"))
        .set_data_label(ChartDataLabel::new().show_value().set_num_format("0.0"));
    overall.add_series().set_name("不合格时长")
        .set_categories(("每日人员统计", 1, 2, last_row, 2))
        .set_values(("每日人员统计", 1, 8, last_row, 8))
        .set_format(ChartSolidFill::new().set_color("#C62828"))
        .set_data_label(ChartDataLabel::new().show_value().set_num_format("0.0"));
    overall.set_width(960);
    overall.set_height(380);
    ws.insert_chart(1, 1, &overall)?;

    let mut anchor = 22u32;
    for span in spans {
        let mut chart = Chart::new(ChartType::ColumnStacked);
        let title = format!("{} 每日合格 / 不合格时长（小时，堆积）", span.operator);
        chart.title().set_name(&title);
        chart.x_axis().set_name("操作日期").set_date_axis(true).set_num_format("yyyy-mm-dd");
        chart.y_axis().set_name("时长（小时）").set_num_format("0.0");
        chart.legend().set_position(ChartLegendPosition::Top);
        chart.add_series().set_name("合格时长")
            .set_categories(("每日人员统计", span.start_row, 1, span.end_row, 1))
            .set_values(("每日人员统计", span.start_row, 7, span.end_row, 7))
            .set_format(ChartSolidFill::new().set_color("#2E7D32"))
            .set_data_label(ChartDataLabel::new().show_value().set_num_format("0.0"));
        chart.add_series().set_name("不合格时长")
            .set_categories(("每日人员统计", span.start_row, 1, span.end_row, 1))
            .set_values(("每日人员统计", span.start_row, 8, span.end_row, 8))
            .set_format(ChartSolidFill::new().set_color("#C62828"))
            .set_data_label(ChartDataLabel::new().show_value().set_num_format("0.0"));
        chart.set_width(860);
        chart.set_height(320);
        ws.insert_chart(anchor, 1, &chart)?;
        anchor = anchor.saturating_add(18);
    }
    Ok(())
}

fn write_episodes_sheet(
    workbook: &mut Workbook,
    header: &Format,
    text: &Format,
    integer: &Format,
    warning: &Format,
    duration: &Format,
    seconds: &Format,
    datetime: &Format,
    date: &Format,
    rows: &[StatsExportRow],
) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("数据明细")?;
    header_row(ws, &EPISODE_HEADERS, header)?;
    for (idx, row) in rows.iter().enumerate() {
        let r = idx as u32 + 1;
        ws.write_string(r, 0, &row.episode_id)?;
        ws.write_string(r, 1, &row.task_dir)?;
        ws.write_string(r, 2, &row.task_code)?;
        ws.write_string(r, 3, &row.task_name)?;
        ws.write_string(r, 4, &row.site_code)?;
        write_datetime_or_text(ws, r, 5, &row.operate_time, datetime, text)?;
        write_datetime_or_text(ws, r, 6, &row.operate_date, date, text)?;
        ws.write_string(r, 7, &row.operator_code)?;
        ws.write_string(r, 8, &row.matched_schedule_rule)?;
        if row.schedule_warning.is_empty() {
            ws.write_string(r, 9, &row.schedule_warning)?;
        } else {
            ws.write_string_with_format(r, 9, &row.schedule_warning, warning)?;
        }
        ws.write_string(r, 10, &row.dir_operator_suffix)?;
        ws.write_string(r, 11, &row.qc_status)?;
        ws.write_string(r, 12, &row.qc_status_source)?;
        ws.write_string(r, 13, if row.uploaded { "已上传" } else { "未上传" })?;
        ws.write_string(r, 14, &row.primary_topic)?;
        ws.write_number_with_format(r, 15, row.primary_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 16, row.primary_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 17, row.primary_frame_count as f64, integer)?;
        ws.write_number_with_format(r, 18, row.global_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 19, row.qc_duration_seconds, seconds)?;
        ws.write_string(r, 20, &row.scan_status)?;
        ws.write_string(r, 21, &row.scan_error)?;
        ws.write_string(r, 22, &row.primary_fin_file)?;
        ws.write_number_with_format(r, 23, row.fin_file_size as f64, integer)?;
        ws.write_string(r, 24, &row.inspector_username)?;
        ws.write_string(r, 25, &row.inspector_supplier)?;
        write_datetime_or_text(ws, r, 26, &row.inspection_started_at, datetime, text)?;
        write_datetime_or_text(ws, r, 27, &row.inspection_ended_at, datetime, text)?;
        ws.write_string(r, 28, &row.upload_id)?;
        ws.write_string(r, 29, &row.upload_prefix)?;
        write_datetime_or_text(ws, r, 30, &row.upload_completed_at, datetime, text)?;
        ws.write_string(r, 31, &row.device_sn)?;
        ws.write_string(r, 32, &row.robot_id)?;
        ws.write_string(r, 33, &row.scene_name)?;
        write_datetime_or_text(ws, r, 34, &row.first_seen_at, datetime, text)?;
        write_datetime_or_text(ws, r, 35, &row.last_seen_at, datetime, text)?;
    }
    let widths = [
        36.0,22.0,12.0,18.0,10.0,20.0,13.0,12.0,22.0,32.0,12.0,10.0,
        16.0,10.0,30.0,14.0,14.0,12.0,16.0,18.0,12.0,20.0,28.0,14.0,
        12.0,14.0,20.0,20.0,24.0,28.0,20.0,18.0,14.0,16.0,20.0,20.0,
    ];
    for (col, width) in widths.iter().enumerate() { ws.set_column_width(col as u16, *width)?; }
    Ok(())
}

fn normalize_datetime_for_excel(value: &str) -> Option<String> {
    if let Ok(datetime) = DateTime::parse_from_rfc3339(value) {
        return Some(
            datetime
                .with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
        );
    }
    let has_go_fraction = value
        .split_once('.')
        .is_some_and(|(_, fraction)| fraction.len() == 3 && fraction.bytes().all(|byte| byte.is_ascii_digit()));
    if (!value.contains('.') || has_go_fraction)
        && let Ok(datetime) = chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
    {
        return Some(datetime.format("%Y-%m-%d %H:%M:%S").to_string());
    }
    if chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d").is_ok() {
        return Some(value.to_string());
    }
    None
}

fn write_datetime_or_text(ws: &mut Worksheet, row: u32, col: u16, raw: &str, format: &Format, text: &Format) -> Result<()> {
    let value = raw.trim();
    if value.is_empty() {
        return Ok(());
    }
    match normalize_datetime_for_excel(value)
        .as_deref()
        .and_then(|value| ExcelDateTime::parse_from_str(value).ok())
    {
        Some(datetime) => { ws.write_datetime_with_format(row, col, &datetime, format)?; }
        None => { ws.write_string_with_format(row, col, value, text)?; }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chart_configuration_matches_go_value_and_date_labels() {
        let source = include_str!("export.rs");
        assert!(source.contains("ChartDataLabel::new().show_value().set_num_format(\"0.0\")"));
        let chart_start = source.find("fn write_chart_sheet").unwrap();
        let chart_end = source[chart_start..].find("fn write_episodes_sheet").unwrap() + chart_start;
        let chart_source = &source[chart_start..chart_end];
        assert!(chart_source.contains(".set_num_format(\"yyyy-mm-dd\")"));
        assert!(!chart_source.contains(".set_date_axis(true)"));
        assert!(!chart_source.contains(".set_style(12)"));
        assert!(source.contains("overall.y_axis().set_num_format(\"0.0\")"));
    }

    #[test]
    fn export_columns_match_go_contract() {
        assert_eq!(OPERATOR_HEADERS.len(), 19);
        assert_eq!(DAILY_HEADERS.len(), 14);
        assert_eq!(EPISODE_HEADERS.len(), 36);
        assert_eq!(DAILY_HEADERS[8], "不合格时长(小时)");
        assert_eq!(EPISODE_HEADERS[35], "最近更新时间");
    }

    #[test]
    fn export_datetime_parser_handles_excel_dates_and_rfc3339() {
        let parsed = ExcelDateTime::parse_from_str("2026-12-01 08:00:00.123").unwrap();
        assert!(parsed.to_excel() > 0.0);
        let value = DateTime::parse_from_rfc3339("2026-12-01T08:00:00Z").unwrap();
        let normalized = value.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M:%S").to_string();
        assert!(ExcelDateTime::parse_from_str(&normalized).is_ok());
        assert_eq!(
            value.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M:%S").to_string().len(),
            19
        );
        assert_eq!(
            normalize_datetime_for_excel("2026-12-01").as_deref(),
            Some("2026-12-01")
        );
        assert_eq!(
            normalize_datetime_for_excel("2026-12-01 08:00:00.123").as_deref(),
            Some("2026-12-01 08:00:00")
        );
        assert!(normalize_datetime_for_excel("2026-12-01T08:00:00").is_none());
        assert!(normalize_datetime_for_excel("2026-12-01 08:00:00.1").is_none());
        assert!(normalize_datetime_for_excel("2026-12-01 08:00:00.1234").is_none());
        assert!(ExcelDateTime::parse_from_str("2026-12-01").is_ok());
        assert!(chrono::NaiveDateTime::parse_from_str(
            "2026-12-01 08:00:00.942",
            "%Y-%m-%d %H:%M:%S%.f"
        ).is_ok());
    }

    #[test]
    fn exports_a_valid_empty_four_sheet_workbook() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("export.sqlite")).unwrap();
        let bytes = generate(&store, &StatsFilter::default()).unwrap();
        assert!(bytes.len() > 1_000);
        assert_eq!(&bytes[..2], b"PK");
    }
}
