use anyhow::Result;
use rust_xlsxwriter::{Chart, ChartType, Format, Workbook};

use crate::store::{DailyOperatorRow, StatsEpisodeItem, StatsFilter, Store};

const NS_PER_DAY: f64 = 86_400_000_000_000.0;
const NS_PER_HOUR: f64 = 3_600_000_000_000.0;

pub fn generate(store: &Store, filter: &StatsFilter) -> Result<Vec<u8>> {
    let summary = store.query_stats_summary(filter)?;
    let daily = store.query_daily_operator_summary(filter)?.rows;
    let episodes = query_all_episodes(store, filter)?;

    let mut workbook = Workbook::new();
    let header_format = Format::new().set_bold();
    let duration_format = Format::new().set_num_format("[h]:mm:ss");
    let seconds_format = Format::new().set_num_format("0.000");
    let hours_format = Format::new().set_num_format("0.0");
    let percent_format = Format::new().set_num_format("0.00%");

    write_operator_sheet(&mut workbook, &header_format, &duration_format, &seconds_format, &percent_format, &summary.operators)?;
    write_daily_sheet(&mut workbook, &header_format, &duration_format, &hours_format, &percent_format, &daily)?;
    write_chart_sheet(&mut workbook, &daily)?;
    write_episodes_sheet(&mut workbook, &header_format, &duration_format, &seconds_format, &episodes)?;

    workbook.save_to_buffer().map_err(Into::into)
}

fn query_all_episodes(store: &Store, filter: &StatsFilter) -> Result<Vec<StatsEpisodeItem>> {
    let mut all = Vec::new();
    let mut page = 1usize;
    loop {
        let mut paged = filter.clone();
        paged.page = page;
        paged.page_size = 500;
        let response = store.query_stats_episodes(&paged)?;
        if response.items.is_empty() {
            break;
        }
        let received = response.items.len();
        all.extend(response.items);
        if all.len() >= response.total as usize || received < 500 {
            break;
        }
        page += 1;
    }
    Ok(all)
}

fn header_row(
    worksheet: &mut rust_xlsxwriter::Worksheet,
    headers: &[&str],
    format: &Format,
) -> Result<()> {
    for (col, title) in headers.iter().enumerate() {
        worksheet.write_with_format(0, col as u16, *title, format)?;
    }
    Ok(())
}

fn write_operator_sheet(
    workbook: &mut Workbook,
    header: &Format,
    duration: &Format,
    seconds: &Format,
    percent: &Format,
    rows: &[crate::store::OperatorSummaryRow],
) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("人员汇总")?;
    header_row(ws, &[
        "采集人员", "总条数", "总时长", "总时长(秒)",
        "合格条数", "合格时长", "合格时长(秒)",
        "不合格条数", "不合格时长", "不合格时长(秒)",
        "待质检条数", "待质检时长", "待质检时长(秒)",
        "已质检合格率", "全部条目合格占比",
        "已上传条数", "已上传时长", "工作天数", "参与任务数",
    ], header)?;

    for (idx, row) in rows.iter().enumerate() {
        let r = (idx + 1) as u32;
        ws.write_string(r, 0, &row.operator_code)?;
        ws.write_number(r, 1, row.total_count as f64)?;
        ws.write_number_with_format(r, 2, row.total_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 3, row.total_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number(r, 4, row.pass_count as f64)?;
        ws.write_number_with_format(r, 5, row.pass_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 6, row.pass_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number(r, 7, row.fail_count as f64)?;
        ws.write_number_with_format(r, 8, row.fail_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 9, row.fail_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number(r, 10, row.pending_count as f64)?;
        ws.write_number_with_format(r, 11, row.pending_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 12, row.pending_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number_with_format(r, 13, row.inspected_pass_rate / 100.0, percent)?;
        ws.write_number_with_format(r, 14, row.total_pass_ratio / 100.0, percent)?;
        ws.write_number(r, 15, row.uploaded_count as f64)?;
        ws.write_number_with_format(r, 16, row.uploaded_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number(r, 17, row.work_days as f64)?;
        ws.write_number(r, 18, row.task_count as f64)?;
    }
    let widths = [16.0, 10.0, 14.0, 14.0, 10.0, 14.0, 14.0, 12.0, 14.0, 14.0, 12.0, 14.0, 14.0, 14.0, 18.0, 12.0, 14.0, 10.0, 12.0];
    for (col, width) in widths.iter().enumerate() {
        ws.set_column_width(col as u16, *width)?;
    }
    Ok(())
}

fn write_daily_sheet(
    workbook: &mut Workbook,
    header: &Format,
    duration: &Format,
    hours: &Format,
    percent: &Format,
    rows: &[DailyOperatorRow],
) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("每日人员统计")?;
    header_row(ws, &[
        "采集人员", "操作日期", "人员-日期",
        "合格时长", "不合格时长", "待质检时长", "总时长",
        "合格时长(小时)", "不合格时长(小时)", "待质检时长(小时)",
        "合格条数", "不合格条数", "待质检条数", "总条数", "已质检合格率",
    ], header)?;

    for (idx, row) in rows.iter().enumerate() {
        let r = (idx + 1) as u32;
        ws.write_string(r, 0, &row.operator_code)?;
        ws.write_string(r, 1, &row.operate_date)?;
        ws.write_string(r, 2, format!("{} | {}", row.operator_code, row.operate_date))?;
        ws.write_number_with_format(r, 3, row.pass_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 4, row.fail_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 5, row.pending_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 6, row.total_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 7, row.pass_duration_ns as f64 / NS_PER_HOUR, hours)?;
        ws.write_number_with_format(r, 8, row.fail_duration_ns as f64 / NS_PER_HOUR, hours)?;
        ws.write_number_with_format(r, 9, row.pending_duration_ns as f64 / NS_PER_HOUR, hours)?;
        ws.write_number(r, 10, row.pass_count as f64)?;
        ws.write_number(r, 11, row.fail_count as f64)?;
        ws.write_number(r, 12, row.pending_count as f64)?;
        ws.write_number(r, 13, row.total_count as f64)?;
        ws.write_number_with_format(r, 14, row.inspected_pass_rate / 100.0, percent)?;
    }
    let widths = [14.0, 14.0, 24.0, 14.0, 14.0, 14.0, 14.0, 16.0, 18.0, 18.0, 10.0, 12.0, 12.0, 10.0, 14.0];
    for (col, width) in widths.iter().enumerate() {
        ws.set_column_width(col as u16, *width)?;
    }
    Ok(())
}

fn write_chart_sheet(workbook: &mut Workbook, rows: &[DailyOperatorRow]) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("每日时长柱状图")?;
    ws.write_string(0, 0, "按人员和日期拆分的合格 / 不合格 / 待质检时长（小时）")?;
    if rows.is_empty() {
        ws.write_string(2, 0, "当前筛选条件下暂无每日采集数据。")?;
        return Ok(());
    }

    let last_row = rows.len() as u32 + 1;
    let mut chart = Chart::new(ChartType::Column);
    chart.title().set_name("每日人员时长（小时）");
    chart.x_axis().set_name("人员 | 日期");
    chart.y_axis().set_name("时长（小时）");
    chart
        .add_series()
        .set_name("合格时长")
        .set_categories(("每日人员统计", 1, 2, last_row, 2))
        .set_values(("每日人员统计", 1, 7, last_row, 7));
    chart
        .add_series()
        .set_name("不合格时长")
        .set_categories(("每日人员统计", 1, 2, last_row, 2))
        .set_values(("每日人员统计", 1, 8, last_row, 8));
    chart
        .add_series()
        .set_name("待质检时长")
        .set_categories(("每日人员统计", 1, 2, last_row, 2))
        .set_values(("每日人员统计", 1, 9, last_row, 9));
    chart.set_width(1050);
    chart.set_height(560);
    ws.insert_chart(2, 0, &chart)?;
    Ok(())
}

fn write_episodes_sheet(
    workbook: &mut Workbook,
    header: &Format,
    duration: &Format,
    seconds: &Format,
    rows: &[StatsEpisodeItem],
) -> Result<()> {
    let ws = workbook.add_worksheet();
    ws.set_name("数据明细")?;
    header_row(ws, &[
        "数据唯一ID", "数据相对路径", "任务目录", "标准任务号", "任务名称",
        "操作时间", "操作日期", "采集人员", "人员归属来源",
        "命中排班规则", "排班提醒", "质检状态", "是否已上传",
        "主视频Topic", "主视频时长", "主视频时长(秒)", "主视频帧数",
        "扫描状态", "FIN大小(字节)", "质检员",
    ], header)?;

    for (idx, row) in rows.iter().enumerate() {
        let r = (idx + 1) as u32;
        ws.write_string(r, 0, &row.episode_id)?;
        ws.write_string(r, 1, &row.relative_path)?;
        ws.write_string(r, 2, &row.task_dir)?;
        ws.write_string(r, 3, &row.task_code)?;
        ws.write_string(r, 4, &row.task_name)?;
        ws.write_string(r, 5, &row.operate_time)?;
        ws.write_string(r, 6, &row.operate_date)?;
        ws.write_string(r, 7, &row.operator_code)?;
        ws.write_string(r, 8, &row.operator_source)?;
        ws.write_string(r, 9, &row.matched_schedule_rule)?;
        ws.write_string(r, 10, &row.schedule_warning)?;
        ws.write_string(r, 11, &row.qc_status)?;
        ws.write_string(r, 12, if row.uploaded { "已上传" } else { "未上传" })?;
        ws.write_string(r, 13, &row.primary_topic)?;
        ws.write_number_with_format(r, 14, row.primary_duration_ns as f64 / NS_PER_DAY, duration)?;
        ws.write_number_with_format(r, 15, row.primary_duration_ns as f64 / 1e9, seconds)?;
        ws.write_number(r, 16, row.primary_frame_count as f64)?;
        ws.write_string(r, 17, &row.scan_status)?;
        ws.write_number(r, 18, row.fin_file_size as f64)?;
        ws.write_string(r, 19, &row.inspector_username)?;
    }
    let widths = [36.0, 44.0, 26.0, 14.0, 20.0, 22.0, 14.0, 14.0, 18.0, 28.0, 36.0, 12.0, 12.0, 32.0, 16.0, 16.0, 14.0, 14.0, 16.0, 16.0];
    for (col, width) in widths.iter().enumerate() {
        ws.set_column_width(col as u16, *width)?;
    }
    Ok(())
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exports_a_valid_empty_four_sheet_workbook() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("export.sqlite")).unwrap();
        let bytes = generate(&store, &StatsFilter::default()).unwrap();
        assert!(bytes.len() > 1_000);
        assert_eq!(&bytes[..2], b"PK");
    }
}
