# MCAP Time Rust

Go 版 mcap-time 的 Rust 跨平台实现。

当前基线包含 Linux / Windows Web 服务、目录层级识别、多目录合并、FIN.mcap 扫描、视频 Topic 消息时间统计、状态汇总和本机安全退出。使用 Foxglove 官方 mcap crate 流式读取 MCAP。

运行：

    cargo run --release -- -root /data/mcap -workers 1

默认顺序扫描。该首版尚未完成 Go 版 Summary / MessageIndex 定向读取、视频转码与 Range 播放、播放器切换、文件夹浏览和删除确认等功能；在逐项移植并通过相同样本验证前，不视为完全等价。
