# MCAP Time Rust

Go 版 [mcap-time](https://github.com/xuelangyun/mcap-time) 的 Rust 跨平台实现。

## 已实现

- Linux / Windows x86_64 构建与本地 Web 服务；Linux 图形桌面双击启动时自动尝试打开独立终端，终端内启动不会重复拉起终端。
- 自动识别 root / batch / item 目录层级，支持多个扫描根目录；选择采集根目录、data_original、任务目录或单条数据目录时自动联动同级 fail_data（可关闭），忽略 yujian 等无关目录。
- 每个任务目录只识别一个 `*.FIN.mcap`，规划阶段记录文件路径，扫描阶段不再重复遍历目录。
- 单文件直接解析并生成统计结果；不执行多 FIN 聚合和重复 Topic 合并。
- 读取 MCAP Header / Footer / Summary，筛选视频 Channel。
- 根据 ChunkIndex 定位候选 MessageIndex，按偏移顺序合并近邻索引区间。
- 统计 Topic 首尾时间戳、时长、帧数及全局消息时长。
- 默认单 worker 顺序扫描；启用多 worker 时使用统一线程池处理所有分组，并按原始目录顺序还原结果。
- MCAP 文件大小随解析结果返回，避免扫描结束后再次查询文件元数据。
- 与 Go 版对齐的 Web 页面布局：多路径标签、目录浏览、分组汇总、按单条数据自动选择主视频 Topic、状态/时长过滤、排序及结果操作。
- 目录浏览、打开目录、安全删除及安全退出 API；删除操作校验扫描根路径、层级和符号链接。支持 Ctrl+C、SIGTERM 及 Linux SIGHUP 优雅关闭。
- 图像 Topic 播放：识别 JPEG / PNG / WebP、Protobuf、ROS1/ROS2 压缩图像及 ROS 原始 RGB/BGR/RGBA/BGRA/Mono 图像，并输出 MJPEG multipart 流。
- H.264/H.265 视频 Topic：解析 Annex-B / 4 字节长度前缀 NALU，提取 SPS/PPS/VPS 与分辨率；两遍扫描 MCAP，第一遍仅保留编码参数和有界帧间隔样本，第二遍逐帧写入纯 Rust `muxide` 流式 MP4，不缓存完整视频样本；采用 `mdat` 在前、`moov` 在尾的布局，由 HTTP Range 支持浏览器读取索引和视频数据。
- MP4 支持 HTTP Range（206 / Content-Range）；临时文件 LRU 最多缓存 4 项、单项不超过 256 MiB、总计 512 MiB；相同视频请求共享一次构建，不同视频可并行封装，避免浏览器分段请求重复解析 MCAP 和封装。
- H.265 可按浏览器请求使用 FFmpeg 转码为 H.264；未安装 FFmpeg 时仍可播放浏览器原生支持的 H.265 MP4。

## MCAP 读取说明

Rust 版本当前使用 Foxglove `mcap` crate 读取 Summary，并使用 mmap 访问选中的 MessageIndex 区间。文件头、Footer、Summary 范围和索引边界按 Go 版的主要限制校验。

这与 Go 版的 `ReadAt + readBuf/msgIdxBuf` 复用缓冲区实现不同：Rust 版本依赖操作系统 mmap / page cache 管理文件页和预读。是否在特定 SSD、文件规模和访问模式下更快，需要用同一批真实 MCAP 文件实测，不能仅凭实现方式推断。

## SQLite 持久化与人员归属（第二阶段）

- 默认在当前工作目录创建 `mcap-time.sqlite`，可通过 `-db PATH` 指定数据库文件。
- 扫描完成后在单个事务中保存扫描批次、单条数据摘要及全部视频 Topic 明细；按数据文件夹名 `episode_id` 增量 Upsert。
- `GET /api/stats/overview` 提供数据库条数、正常/异常条数、主视频 Topic 累计时长和扫描批次数。
- SQLite 使用 WAL、外键约束及 5 秒 busy timeout；扫描结果只有在数据库事务提交成功后才返回成功。
- 操作时间按目录名时间戳、MCAP 首帧时间、质检记录时间的优先级解析；MCAP 首帧时间在 MCAP 读取完成后补入。
- 自动从磁盘根目录、扫描目录及其父目录查找 `人员.txt`；支持默认排班、指定日期排班、多个时间段、中文分隔符及跨午夜时段。
- 数据库排班规则通过 `GET/PUT /api/stats/schedules` 维护，`POST /api/stats/schedules/import` 导入文本；扫描时仅在磁盘没有有效规则时作为兜底。
- 人员归属优先匹配排班时段；未命中时回退任务目录末尾的 `opXX` / `operatorXX` / `collectorXX` 后缀，否则标记为「未分配」。存在排班但时间未覆盖时保留告警。
- 操作时间、人员归属、命中规则及未覆盖告警同时保存在扫描响应和 SQLite 独立字段中；扫描明细显示操作时间与归属人员。
- 旧版 SQLite 首次升级时，会从已保存的 `metadata_json` 回填任务、质检、上传、人员和操作时间统计字段；只在检测到统计字段缺失时执行，不会每次启动都扫描全部历史记录。
- `GET /api/stats/summary` 提供 KPI、按人员统计、筛选选项；`GET /api/stats/daily` 提供人员 × 操作日期的二维时长汇总；`GET /api/stats/episodes` 提供筛选、排序和分页明细。
- `GET /api/stats/episodes/{episode_id}` 提供单条数据详情，包括 SQLite 已保存的扫描/文件/任务/人员/质检/上传字段、完整元数据 JSON，以及全部视频 Topic 的 Channel、Schema、首末帧时间、时长和帧数；不存在的记录返回 404。
- 新增「人员时长统计」页，支持日期、人员、任务、质检状态、扫描状态、上传状态、关键词及排班未覆盖筛选；人员汇总行可直接筛选明细。
- 每日趋势图按日期合计合格、不合格时长；待质检时长与条数仍保留在每日人员表。
- `GET /api/stats/export/report.xlsx` 按当前统计筛选条件导出四个工作表：人员汇总、每日人员统计、每日时长柱状图、数据明细。当前导出字段以 Rust SQLite 已持久化的数据为准。

## 视频播放实现边界（Go / Rust 共有）

Go 与 Rust 当前的视频播放实现都面向图像帧及 H.264/H.265 视频 Topic，并按 MCAP 消息时间戳构造 MP4 视频时间轴。两版目前共有以下边界：

- 尚未解析 H.264/H.265 图像顺序信息并生成 MP4 `ctts` 组合时间偏移，因此不能保证带 B 帧码流的显示顺序与原始解码时间完全一致。
- MP4 播放路径目前不封装音频轨道，也不提供音视频同步或多音轨播放。

这些属于 Go 与 Rust 当前共有的限制，不是 Rust 相对 Go 缺失的功能。需要完整 B 帧重排或音视频封装时，应使用保留原始时间信息的媒体处理流程。

## 运行

```bash
cargo run --release -- -root /data/mcap -workers 1
```

默认单 worker 顺序扫描。增加 `-workers N` 可启用并行扫描。


## Release 下载与运行

GitHub Release 提供独立可执行文件，无需安装 Rust、无需单独下载 `web/` 目录：

- Linux x86_64：`mcap-time`
- Windows x86_64：`mcap-time.exe`
- `SHA256SUMS`：两个可执行文件的 SHA256 校验值

网页资源（HTML、JavaScript、CSS 和图标）已嵌入可执行文件。下载对应平台的文件后直接运行：

Linux：

```bash
chmod +x ./mcap-time
./mcap-time -root /data/mcap -workers 1
```

Windows PowerShell：

```powershell
.\mcap-time.exe -root "D:\data\mcap" -workers 1
```

下载 `SHA256SUMS` 后，可在 Linux 使用 `sha256sum -c SHA256SUMS` 校验；Windows 可用 `Get-FileHash` 对照文件中的 SHA256 值。
