# MCAP Time Rust

Go 版 [mcap-time](https://github.com/xuelangyun/mcap-time) 的 Rust 跨平台实现。

## 已实现

- Linux / Windows x86_64 构建与本地 Web 服务；Linux 图形桌面双击启动时自动尝试打开独立终端，终端内启动不会重复拉起终端。
- 自动识别 root / batch / item 目录层级，支持多个扫描根目录；扫描 storage 根目录或 `data_original` 子树时可自动联动同级 `fail_data`，并可关闭联动，扫描结果保留来源桶标记。
- 每个任务目录只识别一个 `*.FIN.mcap`，规划阶段记录文件路径，扫描阶段不再重复遍历目录。
- 单文件直接解析并生成统计结果；不执行多 FIN 聚合和重复 Topic 合并。
- 读取 MCAP Header / Footer / Summary，筛选视频 Channel。
- 根据 ChunkIndex 定位候选 MessageIndex，按偏移顺序合并近邻索引区间。
- 统计 Topic 首尾时间戳、时长、帧数及全局消息时长。
- 默认单 worker 顺序扫描；启用多 worker 时使用统一线程池处理所有分组，并按原始目录顺序还原结果。
- MCAP 文件大小随解析结果返回，避免扫描结束后再次查询文件元数据。
- 扫描页面：多路径标签、目录浏览、分组汇总、自动选择默认主视频 Topic、具体状态/时长过滤、排序及结果操作；不提供手动 Topic 切换。
- 目录浏览、打开目录、安全删除及安全退出 API；删除操作校验扫描根路径、层级和符号链接。支持 Ctrl+C、SIGTERM 及 Linux SIGHUP 优雅关闭。
- 图像 Topic 播放：识别 JPEG / PNG / WebP、Protobuf、ROS1/ROS2 压缩图像及 ROS 原始 RGB/BGR/RGBA/BGRA/Mono 图像，并输出 MJPEG multipart 流。
- H.264/H.265 视频 Topic：解析 Annex-B / 4 字节长度前缀 NALU，提取 SPS/PPS/VPS 与分辨率；两遍扫描 MCAP，第一遍仅保留编码参数和有界帧间隔样本，第二遍逐帧写入纯 Rust `muxide` 流式 MP4，不缓存完整视频样本；采用 `mdat` 在前、`moov` 在尾的布局，由 HTTP Range 支持浏览器读取索引和视频数据。
- MP4 支持 HTTP Range（206 / Content-Range）；临时文件 LRU 最多缓存 4 项、单项不超过 256 MiB、总计 512 MiB；相同视频请求共享一次构建，不同视频可并行封装，避免浏览器分段请求重复解析 MCAP 和封装。
- H.265 可按浏览器请求使用 FFmpeg 转码为 H.264；未安装 FFmpeg 时仍可播放浏览器原生支持的 H.265 MP4。

## MCAP 读取说明

Rust 版本当前使用 Foxglove `mcap` crate 读取 Summary，并使用 mmap 访问选中的 MessageIndex 区间。文件头、Footer、Summary 范围和索引边界按 Go 版的主要限制校验。

这与 Go 版的 `ReadAt + readBuf/msgIdxBuf` 复用缓冲区实现不同：Rust 版本依赖操作系统 mmap / page cache 管理文件页和预读。是否在特定 SSD、文件规模和访问模式下更快，需要用同一批真实 MCAP 文件实测，不能仅凭实现方式推断。

## 尚未完成的 Go 版功能

当前 Rust 版主要覆盖 MCAP 扫描、索引读取、目录操作与视频播放，尚未移植 Go 版新增的人员统计与持续入库链路：

- SQLite 持久化：扫描批次、单条数据全局去重、跨磁盘持续累计、MCAP 解析缓存及状态变更记录。
- 质检元数据：忽略无关目录，以及 `.qc_pass`、`.qc_fail`、`qc_record.json`、`meta.json`、`.qc_upload.json` 解析；`data_original` / `fail_data` 目录自动联动已移植到扫描入口。
- 人员工时：`人员.txt` 与数据库排班规则导入/维护、操作时间匹配、目录人员后缀回退及排班未覆盖提醒。
- 人员时长统计页：KPI、按人员汇总、按日期统计、人员下钻、日期/任务/质检状态/MCAP 状态/上传状态/关键字筛选、单条记录完整详情。
- Excel 多 Sheet 报表导出，包括人员汇总、每日统计、每日时长图表和数据明细。
- 扫描分组按「分组名称 + 采集员」跨路径合并，以及合格/不合格时长和大小拆分统计。
- 完整 B 帧 PTS/DTS 对齐（当前以 MCAP LogTime 构造单调时间轴，异常/重复时间戳按中位帧间隔修正）。
- 音频轨道封装、音视频同步及多音轨支持。

本次同步先对齐扫描页的近期交互变化，不代表上述功能已经完成。Rust 版仍不能视为 Go 版的完整替代品。

## 运行

```bash
cargo run --release -- -root /data/mcap -workers 1
```

默认单 worker 顺序扫描。增加 `-workers N` 可启用并行扫描。


## Release 包运行

Release 提供两个简化命名的压缩包：`mcap-time-linux-x64.tar.gz` 和 `mcap-time-windows-x64.zip`。压缩包包含可执行文件、`web/` 静态页面、README 和启动脚本。解压后从包目录运行，启动脚本会自动切换到自身目录，确保 Web 页面资源能被正确加载。

Linux：

```bash
./run.sh -root /data/mcap -workers 1
```

Windows：

```bat
run.bat -root "D:\\data\\mcap" -workers 1
```
