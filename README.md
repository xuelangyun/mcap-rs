# MCAP Time Rust

Go 版 [mcap-time](https://github.com/xuelangyun/mcap-time) 的 Rust 跨平台实现。

## 已实现

- Linux / Windows x86_64 构建与本地 Web 服务。
- 自动识别 root / batch / item 目录层级，支持多个扫描根目录。
- 每个任务目录只识别一个 `*.FIN.mcap`，规划阶段记录文件路径，扫描阶段不再重复遍历目录。
- 单文件直接解析并生成统计结果；不执行多 FIN 聚合和重复 Topic 合并。
- 读取 MCAP Header / Footer / Summary，筛选视频 Channel。
- 根据 ChunkIndex 定位候选 MessageIndex，按偏移顺序合并近邻索引区间。
- 统计 Topic 首尾时间戳、时长、帧数及全局消息时长。
- 默认单 worker 顺序扫描；启用多 worker 时使用统一线程池处理所有分组，并按原始目录顺序还原结果。
- MCAP 文件大小随解析结果返回，避免扫描结束后再次查询文件元数据。
- 与 Go 版对齐的 Web 页面布局：多路径标签、目录浏览、分组汇总、Topic 选择、状态/时长过滤、排序及结果操作。
- 目录浏览、打开目录、安全删除及安全退出 API；删除操作校验扫描根路径、层级和符号链接。
- 图像 Topic 播放：识别 JPEG / PNG / WebP、Protobuf、ROS1/ROS2 压缩图像及 ROS 原始 RGB/BGR/RGBA/BGRA/Mono 图像，并输出 MJPEG multipart 流。

## MCAP 读取说明

Rust 版本当前使用 Foxglove `mcap` crate 读取 Summary，并使用 mmap 访问选中的 MessageIndex 区间。文件头、Footer、Summary 范围和索引边界按 Go 版的主要限制校验。

这与 Go 版的 `ReadAt + readBuf/msgIdxBuf` 复用缓冲区实现不同：Rust 版本依赖操作系统 mmap / page cache 管理文件页和预读。是否在特定 SSD、文件规模和访问模式下更快，需要用同一批真实 MCAP 文件实测，不能仅凭实现方式推断。

## 尚未完成的 Go 版功能

- H.264/H.265 视频播放：MP4 封装、HTTP Range、可选 H.265→H.264 转码及视频缓存。当前已识别编码格式，但这些播放功能仍待实现。
- MP4 LRU 缓存和转码任务去重。
- Linux 独立终端启动与关闭行为的完整对齐。

当前版本不应视为 Go 版全部功能的完整替代品。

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
