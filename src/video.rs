use axum::{
    body::Body,
    extract::Query,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use futures_util::stream;
use image::ImageEncoder;
use memmap2::MmapOptions;
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{Read, SeekFrom, Write},
    process::Stdio,
    path::Path,
    process::Command,
    collections::{HashSet, VecDeque},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Condvar, Mutex, OnceLock,
    },
    time::{Duration, UNIX_EPOCH},
};
use muxide::api::{MuxerBuilder, VideoCodec};

const MAX_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_PROTO_DEPTH: usize = 4;
const DEFAULT_VIDEO_CACHE_BYTES: u64 = 384 * 1024 * 1024;
const MAX_AUTO_VIDEO_CACHE_BYTES: u64 = 1536 * 1024 * 1024;
const MIN_MANUAL_VIDEO_CACHE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_MANUAL_VIDEO_CACHE_BYTES: u64 = 4 * 1024 * 1024 * 1024;
const MAX_VIDEO_CACHE_ENTRIES: usize = 16;
static PREFETCH_GENERATION: AtomicU64 = AtomicU64::new(0);
static PREFETCH_FOREGROUND: AtomicUsize = AtomicUsize::new(0);

#[derive(Deserialize)]
pub struct VideoQuery {
    file: String,
    topic: String,
    transcode: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ProbeResponse {
    mode: String,
    schema: String,
    encoding: String,
    codec: String,
    ffmpeg_available: bool,
}

#[derive(Serialize)]
struct ApiError {
    error: String,
}

struct Frame {
    timestamp: u64,
    mime: &'static str,
    codec: &'static str,
    data: Vec<u8>,
}

enum Media {
    Image(Frame),
    Video { codec: &'static str, data: Vec<u8> },
}

fn open_messages(path: &str) -> anyhow::Result<(File, memmap2::Mmap)> {
    let p = Path::new(path);
    if !p.extension().is_some_and(|ext| ext.eq_ignore_ascii_case("mcap")) {
        anyhow::bail!("仅支持播放 .mcap 文件");
    }
    let file = File::open(p).map_err(|error| anyhow::anyhow!("打开 MCAP 文件失败: {error}"))?;
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "MCAP 文件不存在或不可访问",
        ).into());
    }
    // The mapping is read-only; MessageStream validates and decompresses MCAP chunks.
    let mmap = unsafe { MmapOptions::new().map(&file) }
        .map_err(|error| anyhow::anyhow!("读取 MCAP 失败: {error}"))?;
    Ok((file, mmap))
}


fn video_error_status(error: &anyhow::Error) -> StatusCode {
    if error.chain().any(|cause| {
        cause.downcast_ref::<std::io::Error>()
            .is_some_and(|io_error| io_error.kind() == std::io::ErrorKind::NotFound)
    }) {
        StatusCode::NOT_FOUND
    } else if error.to_string().starts_with("仅支持播放 .mcap 文件")
        || error.to_string().starts_with("缺少 MCAP 文件或视频 Topic")
        || error.to_string().starts_with("打开 MCAP 文件失败:")
        || error.to_string().starts_with("读取 MCAP 失败:")
    {
        StatusCode::BAD_REQUEST
    } else {
        StatusCode::UNPROCESSABLE_ENTITY
    }
}

fn detect_ffmpeg() -> bool {
    Command::new("ffmpeg")
        .arg("-version")
        .output()
        .is_ok_and(|output| output.status.success())
}

fn probe_file(path: &str, topic: &str) -> anyhow::Result<ProbeResponse> {
    if path.trim().is_empty() || topic.trim().is_empty() {
        anyhow::bail!("缺少 MCAP 文件或视频 Topic");
    }
    let (_file, mmap) = open_messages(path)?;
    let messages = mcap::MessageStream::new(&mmap[..])
        .map_err(|error| anyhow::anyhow!("读取 MCAP 失败: {error}"))?;
    let mut matched = 0usize;
    let mut last_schema = String::new();
    let mut last_encoding = String::new();
    let mut last_error = None;
    for item in messages {
        let message = item?;
        if message.channel.topic != topic {
            continue;
        }
        matched += 1;
        last_schema = message.channel.schema.as_ref().map(|s| s.name.clone()).unwrap_or_default();
        last_encoding = message.channel.message_encoding.clone();
        match decode_media(&message.data, &last_schema, &last_encoding) {
            Ok(Some(media)) => {
                let (mode, codec) = match media {
                    Media::Image(frame) => ("mjpeg", frame.codec),
                    Media::Video { codec, .. } => ("mp4", codec),
                };
                return Ok(ProbeResponse {
                    mode: mode.into(),
                    schema: last_schema.clone(),
                    encoding: last_encoding.clone(),
                    codec: codec.into(),
                    ffmpeg_available: detect_ffmpeg(),
                });
            }
            Ok(None) => {}
            Err(error) => last_error = Some(error),
        }
    }
    if matched == 0 {
        anyhow::bail!("Topic {topic} 中未找到任何视频消息");
    }
    let reason = last_error.map(|error| error.to_string())
        .unwrap_or_else(|| "未识别到可播放的图像或视频帧".into());
    anyhow::bail!("无法解析 Topic {topic}（schema: {last_schema}, encoding: {last_encoding}）: {reason}")
}

pub async fn probe(Query(query): Query<VideoQuery>) -> Response {
    let result = tokio::task::spawn_blocking(move || probe_file(&query.file, &query.topic)).await;
    match result {
        Ok(Ok(value)) => Json(value).into_response(),
        Ok(Err(error)) => (
            video_error_status(&error),
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiError { error: error.to_string() }),
        ).into_response(),
    }
}

#[derive(Deserialize)]
pub struct PrefetchRequest {
    files: Vec<String>,
    transcode: Option<String>,
}

pub async fn prefetch(Json(request): Json<PrefetchRequest>) -> Response {
    let mut files = request.files.into_iter()
        .map(|path| path.trim().to_owned())
        .filter(|path| !path.is_empty())
        .take(4)
        .collect::<Vec<_>>();
    files.dedup();
    if files.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(ApiError { error: "缺少预加载文件".into() })).into_response();
    }
    let accepted = files.len();
    let requested_transcode = request.transcode.unwrap_or_default();
    let transcode = if requested_transcode.eq_ignore_ascii_case("h264") && !detect_ffmpeg() {
        String::new()
    } else {
        requested_transcode
    };
    let generation = PREFETCH_GENERATION.fetch_add(1, Ordering::AcqRel).wrapping_add(1);
    let _worker = tokio::task::spawn_blocking(move || {
        let queue = Arc::new(Mutex::new(VecDeque::from(files)));
        std::thread::scope(|scope| {
            for _ in 0..2 {
                let queue = Arc::clone(&queue);
                let transcode = transcode.clone();
                scope.spawn(move || loop {
                    if PREFETCH_GENERATION.load(Ordering::Acquire) != generation {
                        break;
                    }
                    if PREFETCH_FOREGROUND.load(Ordering::Acquire) > 0 {
                        std::thread::sleep(Duration::from_millis(50));
                        continue;
                    }
                    let next = queue.lock().ok().and_then(|mut items| items.pop_front());
                    let Some(path) = next else { break; };
                    let _ = get_cached_video_mp4_prefetch(&path, "/cam_arm_l/color/video", &transcode, generation);
                });
            }
        });
    });
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "accepted": accepted })),
    ).into_response()
}

pub async fn cancel_prefetch() -> Response {
    PREFETCH_GENERATION.fetch_add(1, Ordering::AcqRel);
    Json(serde_json::json!({ "cancelled": true })).into_response()
}

pub async fn play(Query(query): Query<VideoQuery>, headers: HeaderMap) -> Response {
    let file_path = query.file.clone();
    let topic = query.topic.clone();
    let probe = match tokio::task::spawn_blocking(move || probe_file(&file_path, &topic)).await {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => return (video_error_status(&error), Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };

    if probe.mode == "mjpeg" {
        let (sender, mut receiver) = tokio::sync::mpsc::channel(2);
        let file_path = query.file;
        let topic = query.topic;
        tokio::task::spawn_blocking(move || {
            if let Err(error) = stream_mjpeg_frames(&file_path, &topic, &sender) {
                let _ = sender.blocking_send(Err(error.to_string()));
            }
        });
        let first_frame = match receiver.recv().await {
            Some(Ok(frame)) => frame,
            Some(Err(error)) => {
                return (StatusCode::UNPROCESSABLE_ENTITY, Json(ApiError { error })).into_response();
            }
            None => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(ApiError { error: "未找到可播放的图像帧".into() }),
                ).into_response();
            }
        };
        return serve_mjpeg_receiver(receiver, first_frame);
    }

    let transcode = query.transcode.unwrap_or_default();
    let range = headers.get(header::RANGE).and_then(|value| value.to_str().ok()).map(str::to_owned);
    let result = tokio::task::spawn_blocking(move || {
        let _foreground = ForegroundVideoGuard::new();
        get_cached_video_mp4(&query.file, &query.topic, &transcode)
    }).await;
    match result {
        Ok(Ok(temp)) => serve_mp4_range(temp, range).await,
        Ok(Err(error)) => (StatusCode::UNPROCESSABLE_ENTITY, Json(ApiError { error: error.to_string() })).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    }
}

fn stream_mjpeg_frames(
    path: &str,
    topic: &str,
    sender: &tokio::sync::mpsc::Sender<Result<Frame, String>>,
) -> anyhow::Result<()> {
    let (_file, mmap) = open_messages(path)?;
    let mut matched = 0usize;
    let mut frames_sent = 0usize;
    let mut last_encoding = String::new();
    let mut last_error = None;
    for item in mcap::MessageStream::new(&mmap[..])? {
        if sender.is_closed() { return Ok(()); }
        let message = item?;
        if message.channel.topic != topic {
            continue;
        }
        let schema = message.channel.schema.as_ref().map(|s| s.name.as_str()).unwrap_or("");
        matched += 1;
        last_encoding = message.channel.message_encoding.clone();
        match decode_media(&message.data, schema, &last_encoding) {
            Ok(Some(Media::Image(mut frame))) => {
                frame.timestamp = message.log_time;
                if sender.blocking_send(Ok(frame)).is_err() {
                    return Ok(());
                }
                frames_sent += 1;
            }
            Ok(Some(Media::Video { codec, .. })) => {
                last_error = Some(anyhow::anyhow!("{codec} 视频帧不能作为 MJPEG 图像帧播放"));
            },
            Ok(None) => {}
            Err(error) => last_error = Some(error),
        }
    }
    if frames_sent > 0 {
        return Ok(());
    }
    if matched == 0 {
        anyhow::bail!("Topic {topic} 中未找到任何视频消息");
    }
    let reason = last_error.map(|error| error.to_string())
        .unwrap_or_else(|| "未识别到可播放的图像帧".into());
    anyhow::bail!("无法解码 Topic {topic}（编码: {last_encoding}）的图像帧: {reason}")
}

fn serve_mjpeg_receiver(
    receiver: tokio::sync::mpsc::Receiver<Result<Frame, String>>,
    first_frame: Frame,
) -> Response {
    let parts = stream::unfold((receiver, Some(first_frame), None::<u64>), |(mut receiver, first, previous)| async move {
        let next = match first {
            Some(frame) => Some(Ok(frame)),
            None => receiver.recv().await,
        };
        match next {
            Some(Ok(frame)) => {
                if let Some(last) = previous {
                    if frame.timestamp > last {
                        let delay = (frame.timestamp - last).min(2_000_000_000);
                        tokio::time::sleep(Duration::from_nanos(delay)).await;
                    }
                }
                let header = format!(
                    "--mcapframe\r\nContent-Type: {}\r\nContent-Length: {}\r\n\r\n",
                    frame.mime,
                    frame.data.len()
                );
                let mut bytes = Vec::with_capacity(header.len() + frame.data.len() + 2);
                bytes.extend_from_slice(header.as_bytes());
                bytes.extend_from_slice(&frame.data);
                bytes.extend_from_slice(b"\r\n");
                Some((Ok::<_, std::io::Error>(bytes), (receiver, None, Some(frame.timestamp))))
            }
            Some(Err(error)) => Some((
                Err(std::io::Error::new(std::io::ErrorKind::InvalidData, error)),
                (receiver, None, previous),
            )),
            None => None,
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "multipart/x-mixed-replace; boundary=mcapframe")
        .header(header::CACHE_CONTROL, "no-store, no-cache, must-revalidate")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(parts))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn serve_mp4_range(temp: Arc<tempfile::NamedTempFile>, range: Option<String>) -> Response {
    let mut file = match temp.reopen() {
        Ok(file) => tokio::fs::File::from_std(file),
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };
    let len = match file.metadata().await {
        Ok(metadata) => metadata.len(),
        Err(error) => return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response(),
    };
    if len == 0 {
        return (StatusCode::UNPROCESSABLE_ENTITY, Json(ApiError { error: "生成的 MP4 文件为空".into() })).into_response();
    }
    let (start, end, partial) = match parse_byte_range(range.as_deref(), len) {
        Ok(value) => value,
        Err(()) => {
            return Response::builder()
                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                .header(header::CONTENT_RANGE, format!("bytes */{len}"))
                .body(Body::empty())
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
        }
    };
    use tokio::io::{AsyncReadExt, AsyncSeekExt};
    if let Err(error) = file.seek(SeekFrom::Start(start)).await {
        return (StatusCode::INTERNAL_SERVER_ERROR, Json(ApiError { error: error.to_string() })).into_response();
    }
    let remaining = end - start + 1;
    let body_stream = stream::try_unfold((temp, file, remaining), |(temp, mut file, remaining)| async move {
        if remaining == 0 {
            return Ok::<_, std::io::Error>(None);
        }
        let chunk_size = remaining.min(64 * 1024) as usize;
        let mut buffer = vec![0; chunk_size];
        let read = file.read(&mut buffer).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.truncate(read);
        Ok(Some((buffer, (temp, file, remaining - read as u64))))
    });
    let status = if partial { StatusCode::PARTIAL_CONTENT } else { StatusCode::OK };
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "video/mp4")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::CONTENT_LENGTH, remaining.to_string())
        .header(header::CACHE_CONTROL, "no-store");
    if partial {
        builder = builder.header(header::CONTENT_RANGE, format!("bytes {start}-{end}/{len}"));
    }
    builder.body(Body::from_stream(body_stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

fn parse_byte_range(range: Option<&str>, len: u64) -> Result<(u64, u64, bool), ()> {
    let Some(range) = range else { return Ok((0, len - 1, false)); };
    let value = range.strip_prefix("bytes=").ok_or(())?;
    if value.contains(',') { return Err(()); }
    let (start, end) = value.split_once('-').ok_or(())?;
    if start.is_empty() {
        let suffix: u64 = end.parse().map_err(|_| ())?;
        if suffix == 0 { return Err(()); }
        let count = suffix.min(len);
        return Ok((len - count, len - 1, true));
    }
    let start: u64 = start.parse().map_err(|_| ())?;
    let end = if end.is_empty() { len - 1 } else { end.parse::<u64>().map_err(|_| ())?.min(len - 1) };
    if start >= len || end < start { return Err(()); }
    Ok((start, end, true))
}

fn decode_media(data: &[u8], schema: &str, encoding: &str) -> anyhow::Result<Option<Media>> {
    if data.is_empty() {
        return Ok(None);
    }
    if let Some(frame) = image_frame(data) {
        return Ok(Some(Media::Image(frame)));
    }
    let enc = encoding.trim().to_ascii_lowercase();
    let schema = schema.trim().to_ascii_lowercase();
    let decoded = if enc == "protobuf" {
        Some(decode_protobuf(data, &schema, 0))
    } else if enc == "cdr" || enc == "ros1msg" {
        if is_raw_image_schema(&schema) {
            Some(decode_ros_raw_image(data, enc == "cdr").map(|frame| frame.map(Media::Image)))
        } else {
            Some(decode_ros_compressed(data, enc == "cdr", &schema))
        }
    } else {
        None
    };
    let primary_error = match decoded {
        Some(Ok(Some(media))) => return Ok(Some(media)),
        Some(Ok(None)) | None => None,
        Some(Err(error)) => Some(error),
    };
    if let Some(frame) = embedded_image_frame(data) {
        return Ok(Some(Media::Image(frame)));
    }
    if has_annex_b(data) {
        if let Some(codec) = infer_h26x(data) {
            return Ok(Some(Media::Video { codec, data: data.to_vec() }));
        }
    }
    if let Some(error) = primary_error {
        return Err(error);
    }
    Ok(None)
}

fn embedded_image_frame(data: &[u8]) -> Option<Frame> {
    let jpeg = data.windows(3).position(|w| w == [0xff, 0xd8, 0xff]);
    let png = data.windows(8).position(|w| w == b"\x89PNG\r\n\x1a\n");
    let start = match (jpeg, png) {
        (Some(a), Some(b)) => a.min(b),
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => return None,
    };
    image_frame(&data[start..])
}

fn image_frame(data: &[u8]) -> Option<Frame> {
    if data.len() > MAX_FRAME_BYTES {
        return None;
    }
    let (mime, codec) = if data.starts_with(&[0xff, 0xd8, 0xff]) {
        ("image/jpeg", "jpeg")
    } else if data.starts_with(b"\x89PNG\r\n\x1a\n") {
        ("image/png", "png")
    } else if data.len() >= 12 && &data[..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        ("image/webp", "webp")
    } else {
        return None;
    };
    Some(Frame { timestamp: 0, mime, codec, data: data.to_vec() })
}

fn decode_protobuf(data: &[u8], schema: &str, depth: usize) -> anyhow::Result<Option<Media>> {
    if depth > MAX_PROTO_DEPTH {
        anyhow::bail!("Protobuf 嵌套层级过深");
    }
    let mut pos = 0usize;
    let mut payloads: Vec<&[u8]> = Vec::new();
    let mut format_hint = String::new();
    while pos < data.len() {
        let (tag, used) = read_varint(data, pos)?;
        pos += used;
        if tag == 0 {
            anyhow::bail!("Protobuf tag 非法");
        }
        match tag & 7 {
            0 => {
                let (_, n) = read_varint(data, pos)?;
                pos += n;
            }
            1 => pos = pos.checked_add(8).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("Protobuf 64-bit 字段截断"))?,
            2 => {
                let (len, n) = read_varint(data, pos)?;
                pos += n;
                let len = usize::try_from(len)?;
                let end = pos.checked_add(len).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("Protobuf length 字段越界"))?;
                let payload = &data[pos..end];
                pos = end;
                if let Some(frame) = image_frame(payload) {
                    return Ok(Some(Media::Image(frame)));
                }
                if payload.len() <= 64 {
                    if let Ok(value) = std::str::from_utf8(payload) {
                        if parse_codec_hint(value).is_some() {
                            format_hint = value.to_string();
                        }
                    }
                }
                if let Some(codec) = classify_video_payload(payload, &format_hint, schema) {
                    return Ok(Some(Media::Video { codec, data: payload.to_vec() }));
                }
                payloads.push(payload);
            }
            5 => pos = pos.checked_add(4).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("Protobuf 32-bit 字段截断"))?,
            other => anyhow::bail!("不支持的 Protobuf wire type: {other}"),
        }
    }
    for payload in &payloads {
        if let Ok(Some(media)) = decode_protobuf(payload, schema, depth + 1) {
            return Ok(Some(media));
        }
    }
    Ok(None)
}

fn read_varint(data: &[u8], offset: usize) -> anyhow::Result<(u64, usize)> {
    let mut value = 0u64;
    for i in 0..10 {
        let byte = *data.get(offset + i).ok_or_else(|| anyhow::anyhow!("Protobuf varint 截断"))?;
        if i == 9 && byte > 1 {
            anyhow::bail!("Protobuf varint 溢出");
        }
        value |= u64::from(byte & 0x7f) << (i * 7);
        if byte & 0x80 == 0 {
            return Ok((value, i + 1));
        }
    }
    anyhow::bail!("Protobuf varint 非法")
}

fn decode_ros_compressed(data: &[u8], cdr: bool, schema: &str) -> anyhow::Result<Option<Media>> {
    if data.len() < 16 {
        return Ok(None);
    }
    let mut pos = 4usize; // CDR encapsulation or ROS1 Header.seq
    pos = pos.checked_add(8).ok_or_else(|| anyhow::anyhow!("消息偏移溢出"))?;
    let (_, next) = read_ros_string(data, pos, cdr)?;
    pos = next;
    let compressed_video = schema.contains("compressedvideo");
    let first = if compressed_video {
        read_ros_bytes(data, pos, cdr).and_then(|(bytes, next)| {
            let format = read_ros_string(data, next, cdr).map(|(s, _)| s).unwrap_or_default();
            Ok((format, bytes))
        })
    } else {
        read_ros_string(data, pos, cdr).and_then(|(format, next)| {
            read_ros_bytes(data, next, cdr).map(|(bytes, _)| (format, bytes))
        })
    };
    let (format, payload) = match first {
        Ok(value) => value,
        Err(_) => {
            if compressed_video {
                let (format, next) = read_ros_string(data, pos, cdr)?;
                let (bytes, _) = read_ros_bytes(data, next, cdr)?;
                (format, bytes)
            } else {
                let (bytes, next) = read_ros_bytes(data, pos, cdr)?;
                let (format, _) = read_ros_string(data, next, cdr)?;
                (format, bytes)
            }
        }
    };
    if let Some(frame) = image_frame(&payload) {
        return Ok(Some(Media::Image(frame)));
    }
    if let Some(codec) = classify_video_payload(&payload, &format, schema) {
        return Ok(Some(Media::Video { codec, data: payload.to_vec() }));
    }
    Ok(None)
}

fn is_raw_image_schema(schema: &str) -> bool {
    !schema.contains("compressed")
        && !schema.contains("video")
        && (schema.ends_with("/image") || schema.ends_with(".image") || schema.contains("msg/image"))
}

fn decode_ros_raw_image(data: &[u8], cdr: bool) -> anyhow::Result<Option<Frame>> {
    if data.len() < 24 {
        return Ok(None);
    }
    let mut pos = 4usize;
    pos += 8; // Header timestamp
    let (_, next) = read_ros_string(data, pos, cdr)?;
    pos = next;
    let height = read_u32(data, pos)? as usize;
    let width = read_u32(data, pos + 4)? as usize;
    pos += 8;
    let (encoding, next) = read_ros_string(data, pos, cdr)?;
    pos = next;
    pos = pos.checked_add(1).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("Image is_bigendian 字段缺失"))?;
    if cdr { pos = (pos + 3) & !3; }
    let step = read_u32(data, pos)? as usize;
    let data_len = read_u32(data, pos + 4)? as usize;
    pos += 8;
    if width == 0 || height == 0 || width > 8192 || height > 8192 || width.saturating_mul(height) > 64 * 1024 * 1024 {
        anyhow::bail!("Image 宽高非法");
    }
    let end = pos.checked_add(data_len).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("Image 像素数据越界"))?;
    let pixels = &data[pos..end];
    let encoding = encoding.to_ascii_lowercase();
    let channels = match encoding.as_str() {
        "rgb8" | "bgr8" => 3,
        "rgba8" | "bgra8" => 4,
        "mono8" | "8uc1" => 1,
        _ => anyhow::bail!("暂不支持原始图像像素格式: {encoding}"),
    };
    let min_step = width.checked_mul(channels).ok_or_else(|| anyhow::anyhow!("Image 行宽溢出"))?;
    if step < min_step || pixels.len() < step.saturating_mul(height) {
        anyhow::bail!("Image 像素缓冲区长度不足");
    }
    let mut rgb = Vec::with_capacity(width * height * 3);
    for y in 0..height {
        let row = &pixels[y * step..];
        for x in 0..width {
            let p = &row[x * channels..x * channels + channels];
            let (r, g, b) = match encoding.as_str() {
                "rgb8" => (p[0], p[1], p[2]),
                "bgr8" => (p[2], p[1], p[0]),
                "rgba8" => (p[0], p[1], p[2]),
                "bgra8" => (p[2], p[1], p[0]),
                "mono8" | "8uc1" => (p[0], p[0], p[0]),
                _ => unreachable!(),
            };
            rgb.extend_from_slice(&[r, g, b]);
        }
    }
    let mut jpeg = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 85)
        .write_image(&rgb, width as u32, height as u32, image::ExtendedColorType::Rgb8)?;
    Ok(Some(Frame { timestamp: 0, mime: "image/jpeg", codec: "jpeg", data: jpeg }))
}

fn parse_codec_hint(raw: &str) -> Option<&'static str> {
    let value = raw.to_ascii_lowercase();
    if value.contains("h265") || value.contains("h.265") || value.contains("hevc") {
        Some("h265")
    } else if value.contains("h264") || value.contains("h.264") || value.contains("avc") {
        Some("h264")
    } else {
        None
    }
}

fn classify_video_payload(payload: &[u8], format: &str, schema: &str) -> Option<&'static str> {
    if payload.len() < 4 || payload.len() > MAX_FRAME_BYTES {
        return None;
    }
    let nalus = if has_annex_b(payload) {
        split_annex_b(payload)
    } else if parse_length_prefixed_nalus(payload) {
        split_length_prefixed_nalus(payload)
    } else {
        Vec::new()
    };
    if nalus.is_empty() {
        return None;
    }
    parse_codec_hint(format)
        .or_else(|| parse_codec_hint(schema))
        .or_else(|| infer_h26x_nalus(&nalus))
}

fn parse_length_prefixed_nalus(payload: &[u8]) -> bool {
    !split_length_prefixed_nalus(payload).is_empty()
}

fn split_length_prefixed_nalus(payload: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset + 4 <= payload.len() {
        let len = u32::from_be_bytes(payload[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        if len == 0 || len > payload.len().saturating_sub(offset) {
            return Vec::new();
        }
        out.push(&payload[offset..offset + len]);
        offset += len;
    }
    if offset == payload.len() { out } else { Vec::new() }
}

fn infer_h26x_nalus(nalus: &[&[u8]]) -> Option<&'static str> {
    let mut h264 = 0;
    let mut h265 = 0;
    for nal in nalus {
        if nal.is_empty() { continue; }
        let ty = nal[0] & 0x1f;
        if ty == 7 || ty == 8 || ty == 5 { h264 += 3; }
        else if ty == 1 || ty == 6 || ty == 9 { h264 += 1; }
        if nal.len() >= 2 && nal[0] & 0x80 == 0 {
            let ty = (nal[0] >> 1) & 0x3f;
            if ty == 32 || ty == 33 || ty == 34 || (16..=21).contains(&ty) { h265 += 4; }
            else if ty <= 9 || ty == 35 || ty == 39 { h265 += 1; }
        }
    }
    if h265 > h264 { Some("h265") } else if h264 > 0 { Some("h264") } else { None }
}

fn read_ros_string(data: &[u8], mut pos: usize, cdr: bool) -> anyhow::Result<(String, usize)> {
    let len = read_u32(data, pos)? as usize;
    pos += 4;
    let end = pos.checked_add(len).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("ROS 字符串越界"))?;
    let value = String::from_utf8_lossy(&data[pos..end]).trim_end_matches('\0').to_string();
    pos = end;
    if cdr { pos = (pos + 3) & !3; }
    Ok((value, pos))
}

fn read_ros_bytes(data: &[u8], mut pos: usize, cdr: bool) -> anyhow::Result<(Vec<u8>, usize)> {
    let len = read_u32(data, pos)? as usize;
    pos += 4;
    if len == 0 || len > MAX_FRAME_BYTES {
        anyhow::bail!("ROS 图像负载长度非法");
    }
    let end = pos.checked_add(len).filter(|v| *v <= data.len()).ok_or_else(|| anyhow::anyhow!("ROS 图像负载越界"))?;
    let bytes = data[pos..end].to_vec();
    pos = end;
    if cdr { pos = (pos + 3) & !3; }
    Ok((bytes, pos))
}

fn read_u32(data: &[u8], pos: usize) -> anyhow::Result<u32> {
    let bytes: [u8; 4] = data.get(pos..pos + 4).ok_or_else(|| anyhow::anyhow!("ROS 长度字段截断"))?.try_into()?;
    Ok(u32::from_le_bytes(bytes))
}

fn has_annex_b(data: &[u8]) -> bool {
    data.windows(3).any(|w| w == [0, 0, 1]) || data.windows(4).any(|w| w == [0, 0, 0, 1])
}

fn infer_h26x(data: &[u8]) -> Option<&'static str> {
    let mut h264 = 0;
    let mut h265 = 0;
    for nal in split_annex_b(data) {
        if nal.is_empty() { continue; }
        let ty = nal[0] & 0x1f;
        if ty == 7 || ty == 8 || ty == 5 { h264 += 3; }
        else if ty == 1 || ty == 6 || ty == 9 { h264 += 1; }
        if nal.len() >= 2 && nal[0] & 0x80 == 0 {
            let ty = (nal[0] >> 1) & 0x3f;
            if ty == 32 || ty == 33 || ty == 34 || (16..=21).contains(&ty) { h265 += 4; }
            else if ty <= 9 || ty == 35 || ty == 39 { h265 += 1; }
        }
    }
    if h265 > h264 { Some("h265") } else if h264 > 0 { Some("h264") } else { None }
}

fn split_annex_b(data: &[u8]) -> Vec<&[u8]> {
    let mut nalus = Vec::new();
    let mut i = 0usize;
    let mut start = None;
    while i + 3 <= data.len() {
        let len = if data[i..].starts_with(&[0, 0, 0, 1]) { 4 }
            else if data[i..].starts_with(&[0, 0, 1]) { 3 }
            else { i += 1; continue };
        if let Some(prev) = start {
            if i > prev { nalus.push(&data[prev..i]); }
        }
        i += len;
        start = Some(i);
    }
    if let Some(prev) = start {
        if prev < data.len() { nalus.push(&data[prev..]); }
    }
    nalus
}


const MAX_VIDEO_OUTPUT_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const FRAME_DELTA_SAMPLE_LIMIT: usize = 4096;

struct VideoCacheItem {
    key: String,
    file: Arc<tempfile::NamedTempFile>,
    size: u64,
}

#[derive(Default)]
struct VideoCacheState {
    entries: VecDeque<VideoCacheItem>,
    building: HashSet<String>,
    total_bytes: u64,
}

struct VideoCacheBudget {
    max_bytes: u64,
    max_entries: usize,
}

static VIDEO_CACHE: OnceLock<(Mutex<VideoCacheState>, Condvar)> = OnceLock::new();
static VIDEO_CACHE_BUDGET: OnceLock<VideoCacheBudget> = OnceLock::new();
static PREFETCH_PROMOTED_KEYS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

struct PrefetchControl { generation: u64, key: String }

struct ForegroundVideoGuard;

impl ForegroundVideoGuard {
    fn new() -> Self {
        PREFETCH_FOREGROUND.fetch_add(1, Ordering::AcqRel);
        Self
    }
}

impl Drop for ForegroundVideoGuard {
    fn drop(&mut self) {
        PREFETCH_FOREGROUND.fetch_sub(1, Ordering::AcqRel);
    }
}

fn compute_video_cache_budget(total_memory: u64, manual_mib: Option<u64>) -> VideoCacheBudget {
    let mut max_bytes = if total_memory == 0 {
        DEFAULT_VIDEO_CACHE_BYTES
    } else {
        (total_memory / 16)
            .clamp(DEFAULT_VIDEO_CACHE_BYTES, MAX_AUTO_VIDEO_CACHE_BYTES)
    };
    if let Some(mib) = manual_mib.filter(|value| *value > 0) {
        max_bytes = mib.saturating_mul(1024 * 1024)
            .clamp(MIN_MANUAL_VIDEO_CACHE_BYTES, MAX_MANUAL_VIDEO_CACHE_BYTES);
    }
    max_bytes = (max_bytes / (1024 * 1024)) * (1024 * 1024);
    VideoCacheBudget { max_bytes, max_entries: MAX_VIDEO_CACHE_ENTRIES }
}

fn video_cache_budget() -> &'static VideoCacheBudget {
    VIDEO_CACHE_BUDGET.get_or_init(|| {
        let manual_mib = std::env::var("MCAP_QC_CACHE_MB")
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok());
        compute_video_cache_budget(detect_system_memory_bytes(), manual_mib)
    })
}

fn detect_system_memory_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") {
            if let Some(value) = meminfo.lines().find_map(|line| {
                let mut fields = line.split_whitespace();
                (fields.next()? == "MemTotal:").then(|| fields.next()?.parse::<u64>().ok()).flatten()
            }) {
                return value.saturating_mul(1024);
            }
        }
    }
    #[cfg(target_os = "windows")]
    {
        #[repr(C)]
        struct MemoryStatusEx {
            length: u32,
            memory_load: u32,
            total_phys: u64,
            avail_phys: u64,
            total_page_file: u64,
            avail_page_file: u64,
            total_virtual: u64,
            avail_virtual: u64,
            avail_extended_virtual: u64,
        }
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
        }
        let mut status = MemoryStatusEx {
            length: std::mem::size_of::<MemoryStatusEx>() as u32,
            memory_load: 0,
            total_phys: 0,
            avail_phys: 0,
            total_page_file: 0,
            avail_page_file: 0,
            total_virtual: 0,
            avail_virtual: 0,
            avail_extended_virtual: 0,
        };
        // SAFETY: the Windows API fills the repr(C) structure whose size is supplied in length.
        if unsafe { GlobalMemoryStatusEx(&mut status) } != 0 {
            return status.total_phys;
        }
    }
    0
}

fn get_cached_video_mp4(
    path: &str,
    topic: &str,
    transcode: &str,
) -> anyhow::Result<Arc<tempfile::NamedTempFile>> {
    get_cached_video_mp4_inner(path, topic, transcode, None)
}

fn get_cached_video_mp4_prefetch(
    path: &str,
    topic: &str,
    transcode: &str,
    generation: u64,
) -> anyhow::Result<Arc<tempfile::NamedTempFile>> {
    get_cached_video_mp4_inner(path, topic, transcode, Some(generation))
}

fn prefetch_cancelled_for(control: Option<&PrefetchControl>, current_generation: u64, promoted: bool) -> bool {
    control.is_some_and(|control| current_generation != control.generation && !promoted)
}

fn prefetch_cancelled(control: Option<&PrefetchControl>) -> bool {
    let promoted = control.is_some_and(|control| {
        PREFETCH_PROMOTED_KEYS.get_or_init(|| Mutex::new(HashSet::new()))
            .lock().map(|keys| keys.contains(&control.key)).unwrap_or(false)
    });
    prefetch_cancelled_for(control, PREFETCH_GENERATION.load(Ordering::Acquire), promoted)
}

fn check_prefetch_cancel(control: Option<&PrefetchControl>) -> anyhow::Result<()> {
    if prefetch_cancelled(control) { anyhow::bail!("视频预加载已取消"); }
    Ok(())
}

fn get_cached_video_mp4_inner(
    path: &str,
    topic: &str,
    transcode: &str,
    generation: Option<u64>,
) -> anyhow::Result<Arc<tempfile::NamedTempFile>> {
    if generation.is_some_and(|expected| PREFETCH_GENERATION.load(Ordering::Acquire) != expected) { anyhow::bail!("视频预加载已取消"); }
    let key = video_cache_key(path, topic, transcode)?;
    let control = generation.map(|generation| PrefetchControl { generation, key: key.clone() });
    let budget = video_cache_budget();
    let (lock, ready) = VIDEO_CACHE.get_or_init(|| {
        (Mutex::new(VideoCacheState::default()), Condvar::new())
    });

    loop {
        check_prefetch_cancel(control.as_ref())?;
        let mut state = lock.lock().map_err(|_| anyhow::anyhow!("视频缓存锁已损坏"))?;
        if let Some(index) = state.entries.iter().position(|entry| entry.key == key) {
            let item = state.entries.remove(index).expect("cache index was checked");
            let file = item.file.clone();
            state.entries.push_back(item);
            return Ok(file);
        }
        if state.building.contains(&key) {
            if generation.is_none() {
                if let Ok(mut promoted) = PREFETCH_PROMOTED_KEYS.get_or_init(|| Mutex::new(HashSet::new())).lock() { promoted.insert(key.clone()); }
            }
        } else {
            state.building.insert(key.clone());
            break;
        }
        let (guard, _) = ready.wait_timeout(state, Duration::from_millis(50))
            .map_err(|_| anyhow::anyhow!("视频缓存锁已损坏"))?;
        drop(guard);
    }

    // Build outside the global cache lock: different MCAP files can be muxed concurrently.
    // Requests for the same key wait above and reuse the single completed result.
    let built = (|| -> anyhow::Result<(Arc<tempfile::NamedTempFile>, u64)> {
        let (temp, codec) = build_video_mp4(path, topic, control.as_ref())?;
        check_prefetch_cancel(control.as_ref())?;
        let temp = if codec == "h265" && transcode.eq_ignore_ascii_case("h264") {
            transcode_h265_to_h264(temp, control.as_ref())?
        } else {
            temp
        };
        check_prefetch_cancel(control.as_ref())?;
        let size = temp.as_file().metadata()?.len();
        Ok((Arc::new(temp), size))
    })();

    let mut state = lock.lock().map_err(|_| anyhow::anyhow!("视频缓存锁已损坏"))?;
    state.building.remove(&key);
    if let Ok(mut promoted) = PREFETCH_PROMOTED_KEYS.get_or_init(|| Mutex::new(HashSet::new())).lock() { promoted.remove(&key); }
    if let Ok((file, size)) = &built {
        if *size <= budget.max_bytes {
            while state.entries.len() >= budget.max_entries
                || state.total_bytes.saturating_add(*size) > budget.max_bytes
            {
                let Some(oldest) = state.entries.pop_front() else { break; };
                state.total_bytes = state.total_bytes.saturating_sub(oldest.size);
            }
            state.entries.push_back(VideoCacheItem {
                key,
                file: file.clone(),
                size: *size,
            });
            state.total_bytes = state.total_bytes.saturating_add(*size);
        }
    }
    ready.notify_all();
    built.map(|(file, _)| file)
}

fn video_cache_key(path: &str, topic: &str, transcode: &str) -> anyhow::Result<String> {
    // Normalize relative paths, "." segments, and symlink aliases so the same
    // MCAP file cannot occupy multiple cache entries under different spellings.
    let canonical_path = Path::new(path).canonicalize()?;
    let metadata = std::fs::metadata(&canonical_path)?;
    let modified = metadata.modified().unwrap_or(UNIX_EPOCH)
        .duration_since(UNIX_EPOCH).unwrap_or_default();
    Ok(format!(
        "{}|{}|{}|{}|{}|{}|{}",
        canonical_path.display(),
        metadata.len(),
        modified.as_secs(),
        modified.subsec_nanos(),
        topic,
        transcode,
        env!("CARGO_PKG_VERSION")
    ))
}

struct VideoMetadata {
    codec: &'static str,
    vps: Option<Vec<u8>>,
    sps: Vec<u8>,
    pps: Vec<u8>,
    width: u32,
    height: u32,
    first_keyframe_index: usize,
    fallback_delta: u64,
}

fn video_nalus(data: &[u8]) -> Vec<&[u8]> {
    if has_annex_b(data) {
        split_annex_b(data)
    } else {
        split_length_prefixed_nalus(data)
    }
}

fn normalize_annex_b(data: &[u8]) -> anyhow::Result<Vec<u8>> {
    if has_annex_b(data) {
        return Ok(data.to_vec());
    }
    let nalus = split_length_prefixed_nalus(data);
    if nalus.is_empty() {
        anyhow::bail!("视频帧既不是 Annex-B，也不是有效的 4 字节长度前缀码流");
    }
    let capacity = data.len().saturating_add(nalus.len().saturating_mul(4));
    let mut out = Vec::with_capacity(capacity);
    for nal in nalus {
        out.extend_from_slice(&[0, 0, 0, 1]);
        out.extend_from_slice(nal);
    }
    Ok(out)
}

fn is_keyframe(codec: &str, data: &[u8]) -> bool {
    is_keyframe_payload(codec, data)
}

fn is_keyframe_payload(codec: &str, data: &[u8]) -> bool {
    video_nalus(data).iter().any(|nal| {
        if nal.is_empty() { return false; }
        if codec == "h264" {
            nal[0] & 0x1f == 5
        } else {
            (16..=21).contains(&((nal[0] >> 1) & 0x3f))
        }
    })
}

fn scan_video_metadata(path: &str, topic: &str, control: Option<&PrefetchControl>) -> anyhow::Result<VideoMetadata> {
    let (_file, mmap) = open_messages(path)?;
    let mut codec: Option<&'static str> = None;
    let mut vps: Option<Vec<u8>> = None;
    let mut sps: Option<Vec<u8>> = None;
    let mut pps: Option<Vec<u8>> = None;
    let mut first_keyframe_index = None;
    let mut video_count = 0usize;
    let mut total_video_bytes = 0u64;
    let mut previous_timestamp = None;
    let mut deltas = Vec::with_capacity(FRAME_DELTA_SAMPLE_LIMIT);

    for item in mcap::MessageStream::new(&mmap[..])? {
        check_prefetch_cancel(control)?;
        let message = item?;
        if message.channel.topic != topic {
            continue;
        }
        let schema = message.channel.schema.as_ref().map(|s| s.name.as_str()).unwrap_or("");
        match decode_media(&message.data, schema, &message.channel.message_encoding) {
            Ok(Some(Media::Video { codec: found, data })) => {
                if codec.is_some_and(|existing| existing != found) {
                    anyhow::bail!("同一 Topic 混合了 H.264/H.265 编码，拒绝生成错误 MP4");
                }
                codec = Some(found);
                total_video_bytes = total_video_bytes.saturating_add(data.len() as u64);
                if total_video_bytes > MAX_VIDEO_OUTPUT_BYTES {
                    anyhow::bail!("视频编码数据超过 16 GiB 安全处理上限");
                }
                let nalus = video_nalus(&data);
                for nal in nalus {
                    if nal.is_empty() { continue; }
                    if found == "h264" {
                        match nal[0] & 0x1f {
                            7 if sps.is_none() => sps = Some(nal.to_vec()),
                            8 if pps.is_none() => pps = Some(nal.to_vec()),
                            _ => {}
                        }
                    } else {
                        match (nal[0] >> 1) & 0x3f {
                            32 if vps.is_none() => vps = Some(nal.to_vec()),
                            33 if sps.is_none() => sps = Some(nal.to_vec()),
                            34 if pps.is_none() => pps = Some(nal.to_vec()),
                            _ => {}
                        }
                    }
                }
                if first_keyframe_index.is_none() && is_keyframe_payload(found, &data) {
                    first_keyframe_index = Some(video_count);
                }
                if first_keyframe_index.is_some_and(|first| video_count > first)
                    && deltas.len() < FRAME_DELTA_SAMPLE_LIMIT
                {
                    if let Some(previous) = previous_timestamp {
                        let delta = message.log_time.saturating_sub(previous);
                        if delta > 0 && delta <= 2_000_000_000 {
                            deltas.push(delta);
                        }
                    }
                }
                previous_timestamp = Some(message.log_time);
                video_count += 1;
            }
            Ok(Some(Media::Image(_))) => anyhow::bail!("同一 Topic 混合图像与视频消息，暂不支持混合播放"),
            Ok(None) | Err(_) => {}
        }
    }

    let codec = codec.ok_or_else(|| anyhow::anyhow!("Topic 中未找到 H.264/H.265 视频帧"))?;
    let first_keyframe_index = first_keyframe_index
        .ok_or_else(|| anyhow::anyhow!("{codec} 码流中没有关键帧"))?;
    let sps = sps.ok_or_else(|| anyhow::anyhow!("{codec} 码流缺少 SPS 参数集"))?;
    let pps = pps.ok_or_else(|| anyhow::anyhow!("{codec} 码流缺少 PPS 参数集"))?;
    if codec == "h265" && vps.is_none() {
        anyhow::bail!("H.265 码流缺少 VPS 参数集");
    }
    if video_count <= first_keyframe_index {
        anyhow::bail!("关键帧之后没有可封装样本");
    }

    let (width, height) = if codec == "h264" {
        parse_h264_dimensions(&sps)?
    } else {
        parse_h265_dimensions(&sps)?
    };
    deltas.sort_unstable();
    let fallback_delta = deltas.get(deltas.len() / 2).copied().unwrap_or(33_333_333);

    Ok(VideoMetadata {
        codec,
        vps,
        sps,
        pps,
        width,
        height,
        first_keyframe_index,
        fallback_delta,
    })
}

fn build_video_mp4(path: &str, topic: &str, control: Option<&PrefetchControl>) -> anyhow::Result<(tempfile::NamedTempFile, &'static str)> {
    // Pass 1: retain only codec configuration and a bounded frame-interval sample.
    let metadata = scan_video_metadata(path, topic, control)?;
    check_prefetch_cancel(control)?;
    let fps = (1_000_000_000f64 / metadata.fallback_delta as f64).clamp(1.0, 240.0);
    let video_codec = if metadata.codec == "h264" { VideoCodec::H264 } else { VideoCodec::H265 };
    let temp = tempfile::Builder::new().suffix(".mp4").tempfile()?;
    let mut muxer = MuxerBuilder::new(temp)
        .video(video_codec, metadata.width, metadata.height, fps)
        .with_fast_start(false)
        .build_streaming()?;

    let mut configured = Vec::new();
    if let Some(vps) = &metadata.vps {
        configured.extend_from_slice(&[0, 0, 0, 1]);
        configured.extend_from_slice(vps);
    }
    configured.extend_from_slice(&[0, 0, 0, 1]);
    configured.extend_from_slice(&metadata.sps);
    configured.extend_from_slice(&[0, 0, 0, 1]);
    configured.extend_from_slice(&metadata.pps);

    // Pass 2: decode and mux one MCAP message at a time. No frame-sized collection is kept.
    let (_file, mmap) = open_messages(path)?;
    let mut video_index = 0usize;
    let mut previous_timestamp = None;
    let mut adjusted_timestamp = 0u64;
    let mut written = 0usize;
    for item in mcap::MessageStream::new(&mmap[..])? {
        check_prefetch_cancel(control)?;
        let message = item?;
        if message.channel.topic != topic {
            continue;
        }
        let schema = message.channel.schema.as_ref().map(|s| s.name.as_str()).unwrap_or("");
        let Ok(Some(Media::Video { codec, data })) =
            decode_media(&message.data, schema, &message.channel.message_encoding)
        else {
            continue;
        };
        if codec != metadata.codec {
            anyhow::bail!("第二遍扫描发现视频编码发生变化");
        }
        if video_index < metadata.first_keyframe_index {
            video_index += 1;
            continue;
        }

        let mut sample = normalize_annex_b(&data)?;
        let keyframe = is_keyframe(metadata.codec, &sample);
        if written == 0 {
            if !keyframe {
                anyhow::bail!("第二遍扫描的首个样本不是关键帧，MCAP 文件可能已发生变化");
            }
            let mut first_sample = configured.clone();
            first_sample.extend_from_slice(&sample);
            sample = first_sample;
        }

        let pts = if let Some(previous) = previous_timestamp {
            let delta = if message.log_time > previous
                && message.log_time - previous <= 2_000_000_000
            {
                message.log_time - previous
            } else {
                metadata.fallback_delta
            };
            adjusted_timestamp = adjusted_timestamp.saturating_add(delta);
            adjusted_timestamp
        } else {
            0
        };
        previous_timestamp = Some(message.log_time);
        muxer.write_video(pts as f64 / 1_000_000_000f64, &sample, keyframe)?;
        written += 1;
        video_index += 1;

    }
    if written == 0 {
        anyhow::bail!("第二遍扫描未找到可封装的视频帧");
    }
    muxer.finish_in_place()?;
    let output = muxer.into_writer();
    let size = output.as_file().metadata()?.len();
    if size > MAX_VIDEO_OUTPUT_BYTES {
        anyhow::bail!("生成的 MP4 超过 16 GiB 安全上限");
    }
    output.as_file().sync_all()?;
    Ok((output, metadata.codec))
}

fn transcode_h265_to_h264(
    input: tempfile::NamedTempFile,
    control: Option<&PrefetchControl>,
) -> anyhow::Result<tempfile::NamedTempFile> {
    if !detect_ffmpeg() {
        anyhow::bail!("当前系统未安装 FFmpeg，无法将 H.265 转码为 H.264");
    }
    let mut child = Command::new("ffmpeg")
        .args(["-y", "-hide_banner", "-loglevel", "error", "-i"])
        .arg(input.path())
        .args([
            "-c:v", "libx264", "-pix_fmt", "yuv420p", "-preset", "veryfast",
            "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", "pipe:1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut stdout = child.stdout.take().ok_or_else(|| anyhow::anyhow!("FFmpeg stdout 不可用"))?;
    let mut stderr = child.stderr.take().ok_or_else(|| anyhow::anyhow!("FFmpeg stderr 不可用"))?;
    let stderr_reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stderr.read_to_end(&mut bytes);
        bytes
    });
    let (sender, receiver) = std::sync::mpsc::sync_channel::<Vec<u8>>(4);
    let stdout_reader = std::thread::spawn(move || {
        loop {
            let mut chunk = vec![0u8; 1024 * 1024];
            match stdout.read(&mut chunk) {
                Ok(0) | Err(_) => break,
                Ok(count) => {
                    chunk.truncate(count);
                    if sender.send(chunk).is_err() {
                        break;
                    }
                }
            }
        }
    });
    let mut output = tempfile::Builder::new().suffix(".mp4").tempfile()?;
    let mut copied = 0u64;
    loop {
        if prefetch_cancelled(control) {
            let _ = child.kill();
            let _ = child.wait();
            drop(receiver);
            let _ = stdout_reader.join();
            let _ = stderr_reader.join();
            anyhow::bail!("视频预加载已取消");
        }
        match receiver.recv_timeout(Duration::from_millis(100)) {
            Ok(chunk) => {
                copied = copied.saturating_add(chunk.len() as u64);
                if copied > MAX_VIDEO_OUTPUT_BYTES {
                    let _ = child.kill();
                    let _ = child.wait();
                    drop(receiver);
                    let _ = stdout_reader.join();
                    let _ = stderr_reader.join();
                    anyhow::bail!("FFmpeg 转码输出超过 16 GiB 安全上限");
                }
                if let Err(error) = output.as_file_mut().write_all(&chunk) {
                    let _ = child.kill();
                    let _ = child.wait();
                    drop(receiver);
                    let _ = stdout_reader.join();
                    let _ = stderr_reader.join();
                    return Err(error.into());
                }
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let status = child.wait()?;
    let _ = stdout_reader.join();
    let stderr = stderr_reader.join().unwrap_or_default();
    if !status.success() {
        let detail = String::from_utf8_lossy(&stderr);
        anyhow::bail!("FFmpeg H.265→H.264 转码失败: {}", detail.trim());
    }
    if copied == 0 {
        anyhow::bail!("FFmpeg 转码未生成 MP4 数据");
    }
    output.as_file().sync_all()?;
    Ok(output)
}

struct BitReader<'a> {
    data: &'a [u8],
    bit_pos: usize,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self { Self { data, bit_pos: 0 } }

    fn read_bit(&mut self) -> anyhow::Result<u32> {
        if self.bit_pos >= self.data.len().saturating_mul(8) {
            anyhow::bail!("SPS 比特流越界");
        }
        let value = u32::from((self.data[self.bit_pos / 8] >> (7 - self.bit_pos % 8)) & 1);
        self.bit_pos += 1;
        Ok(value)
    }

    fn read_bits(&mut self, count: usize) -> anyhow::Result<u32> {
        if count > 32 { anyhow::bail!("SPS 位字段长度超过 32"); }
        let mut value = 0u32;
        for _ in 0..count { value = (value << 1) | self.read_bit()?; }
        Ok(value)
    }

    fn skip_bits(&mut self, count: usize) -> anyhow::Result<()> {
        self.bit_pos = self.bit_pos.checked_add(count)
            .filter(|pos| *pos <= self.data.len().saturating_mul(8))
            .ok_or_else(|| anyhow::anyhow!("SPS 比特流跳过越界"))?;
        Ok(())
    }

    fn read_ue(&mut self) -> anyhow::Result<u32> {
        let mut zeros = 0usize;
        while self.read_bit()? == 0 {
            zeros += 1;
            if zeros > 31 { anyhow::bail!("SPS Exp-Golomb 前导零过长"); }
        }
        if zeros == 0 { return Ok(0); }
        Ok(((1u32 << zeros) - 1).saturating_add(self.read_bits(zeros)?))
    }

    fn read_se(&mut self) -> anyhow::Result<i32> {
        let value = self.read_ue()?;
        if value & 1 == 0 { Ok(-((value / 2) as i32)) } else { Ok(((value + 1) / 2) as i32) }
    }
}

fn rbsp_from_nal(nal: &[u8], header_len: usize) -> anyhow::Result<Vec<u8>> {
    if nal.len() <= header_len { anyhow::bail!("SPS NAL 长度不足"); }
    let mut out = Vec::with_capacity(nal.len() - header_len);
    let mut zeros = 0usize;
    for byte in &nal[header_len..] {
        if zeros >= 2 && *byte == 3 {
            zeros = 0;
            continue;
        }
        out.push(*byte);
        if *byte == 0 { zeros += 1; } else { zeros = 0; }
    }
    Ok(out)
}

fn skip_scaling_list(br: &mut BitReader<'_>, size: usize) -> anyhow::Result<()> {
    let mut last_scale = 8i32;
    let mut next_scale = 8i32;
    for _ in 0..size {
        if next_scale != 0 {
            let delta = br.read_se()?;
            next_scale = (last_scale + delta + 256) % 256;
        }
        if next_scale != 0 { last_scale = next_scale; }
    }
    Ok(())
}

fn parse_h264_dimensions(sps: &[u8]) -> anyhow::Result<(u32, u32)> {
    let rbsp = rbsp_from_nal(sps, 1)?;
    if rbsp.len() < 4 { anyhow::bail!("H.264 SPS 数据不足"); }
    let profile = rbsp[0];
    let mut br = BitReader::new(&rbsp[3..]);
    let _sps_id = br.read_ue()?;
    let mut chroma = 1u32;
    let mut separate_colour_plane = 0u32;
    if matches!(profile, 100 | 110 | 122 | 144 | 244 | 44 | 83 | 86 | 118 | 128 | 138 | 139 | 134 | 135) {
        chroma = br.read_ue()?;
        if chroma == 3 { separate_colour_plane = br.read_bit()?; }
        let _bit_depth_luma = br.read_ue()?;
        let _bit_depth_chroma = br.read_ue()?;
        br.skip_bits(1)?;
        if br.read_bit()? == 1 {
            let limit = if chroma == 3 { 12 } else { 8 };
            for index in 0..limit {
                if br.read_bit()? == 1 {
                    skip_scaling_list(&mut br, if index < 6 { 16 } else { 64 })?;
                }
            }
        }
    }
    let _log2_max_frame_num = br.read_ue()?;
    let poc_type = br.read_ue()?;
    if poc_type == 0 {
        let _ = br.read_ue()?;
    } else if poc_type == 1 {
        br.skip_bits(1)?;
        let _ = br.read_se()?;
        let _ = br.read_se()?;
        let count = br.read_ue()?;
        if count > 256 { anyhow::bail!("H.264 SPS 参考帧数异常"); }
        for _ in 0..count { let _ = br.read_se()?; }
    }
    let _max_refs = br.read_ue()?;
    br.skip_bits(1)?;
    let width_mbs = br.read_ue()?.saturating_add(1);
    let height_map = br.read_ue()?.saturating_add(1);
    let frame_only = br.read_bit()?;
    if frame_only == 0 { br.skip_bits(1)?; }
    br.skip_bits(1)?;
    let cropping = br.read_bit()?;
    let (mut left, mut right, mut top, mut bottom) = (0, 0, 0, 0);
    if cropping == 1 {
        left = br.read_ue()?;
        right = br.read_ue()?;
        top = br.read_ue()?;
        bottom = br.read_ue()?;
    }
    let chroma_array = if separate_colour_plane == 1 { 0 } else { chroma };
    let mut crop_x = 1u32;
    let mut crop_y = 2 - frame_only;
    match chroma_array {
        1 => { crop_x = 2; crop_y *= 2; }
        2 => crop_x = 2,
        _ => {}
    }
    let width = width_mbs.saturating_mul(16).saturating_sub(left.saturating_add(right).saturating_mul(crop_x));
    let height = (2 - frame_only).saturating_mul(height_map).saturating_mul(16)
        .saturating_sub(top.saturating_add(bottom).saturating_mul(crop_y));
    if width == 0 || height == 0 || width > 65535 || height > 65535 {
        anyhow::bail!("H.264 分辨率异常: {width}x{height}");
    }
    Ok((width, height))
}

fn parse_h265_dimensions(sps: &[u8]) -> anyhow::Result<(u32, u32)> {
    let rbsp = rbsp_from_nal(sps, 2)?;
    let mut br = BitReader::new(&rbsp);
    br.skip_bits(4)?;
    let max_sub_layers = br.read_bits(3)? as usize;
    if max_sub_layers > 6 { anyhow::bail!("H.265 SPS 子层数量异常"); }
    br.skip_bits(1)?;
    br.skip_bits(96)?; // general profile_tier_level
    let mut profile_present = vec![0u32; max_sub_layers];
    let mut level_present = vec![0u32; max_sub_layers];
    for i in 0..max_sub_layers {
        profile_present[i] = br.read_bit()?;
        level_present[i] = br.read_bit()?;
    }
    if max_sub_layers > 0 {
        br.skip_bits((8 - max_sub_layers) * 2)?;
    }
    for i in 0..max_sub_layers {
        if profile_present[i] == 1 { br.skip_bits(88)?; }
        if level_present[i] == 1 { br.skip_bits(8)?; }
    }
    let _sps_id = br.read_ue()?;
    let chroma = br.read_ue()?;
    if chroma == 3 { br.skip_bits(1)?; }
    let width = br.read_ue()?;
    let height = br.read_ue()?;
    let window = br.read_bit()?;
    let (mut left, mut right, mut top, mut bottom) = (0, 0, 0, 0);
    if window == 1 {
        left = br.read_ue()?;
        right = br.read_ue()?;
        top = br.read_ue()?;
        bottom = br.read_ue()?;
    }
    let sub_w = if chroma == 1 || chroma == 2 { 2 } else { 1 };
    let sub_h = if chroma == 1 { 2 } else { 1 };
    let final_w = width.saturating_sub(left.saturating_add(right).saturating_mul(sub_w));
    let final_h = height.saturating_sub(top.saturating_add(bottom).saturating_mul(sub_h));
    if final_w == 0 || final_h == 0 || final_w > 65535 || final_h > 65535 {
        anyhow::bail!("H.265 分辨率异常: {final_w}x{final_h}");
    }
    Ok((final_w, final_h))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn foreground_only_promotes_matching_prefetch_build() {
        let control = PrefetchControl { generation: 7, key: "episode-a".into() };
        assert!(prefetch_cancelled_for(Some(&control), 8, false));
        assert!(!prefetch_cancelled_for(Some(&control), 8, true));
        assert!(!prefetch_cancelled_for(Some(&control), 7, false));
        assert!(!prefetch_cancelled_for(None, 8, false));
    }

    #[test]
    fn video_cache_key_normalizes_relative_segments() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("episode.mcap");
        std::fs::write(&file, b"mcap").unwrap();
        let alias = directory.path().join(".").join("episode.mcap");
        let first = video_cache_key(file.to_str().unwrap(), "/cam_arm_l/color/video", "").unwrap();
        let second = video_cache_key(alias.to_str().unwrap(), "/cam_arm_l/color/video", "").unwrap();
        assert_eq!(first, second);
    }

    #[test]
    fn video_cache_budget_matches_go_memory_policy() {
        let mib = 1024 * 1024;
        let gib = 1024 * mib;
        for (memory, expected) in [
            (0, 384 * mib),
            (4 * gib, 384 * mib),
            (8 * gib, 512 * mib),
            (12 * gib, 768 * mib),
            (16 * gib, 1024 * mib),
            (24 * gib, 1536 * mib),
            (32 * gib, 1536 * mib),
        ] {
            assert_eq!(compute_video_cache_budget(memory, None).max_bytes, expected);
        }
        assert_eq!(compute_video_cache_budget(16 * gib, Some(2048)).max_bytes, 2048 * mib);
        assert_eq!(compute_video_cache_budget(16 * gib, Some(16)).max_bytes, 64 * mib);
        assert_eq!(compute_video_cache_budget(16 * gib, Some(8192)).max_bytes, 4096 * mib);
        assert_eq!(compute_video_cache_budget(16 * gib, Some(0)).max_bytes, 1024 * mib);
        assert_eq!(compute_video_cache_budget(16 * gib, None).max_entries, 16);
    }

    #[test]
    fn protobuf_compressed_video_keeps_h264_access_unit() {
        let sample = [
            0, 0, 0, 1, 0x67, 0x42, 0xc0, 0x1e, 0xd9, 0x01, 0x41, 0xfa, 0x10,
            0, 0, 0, 1, 0x68, 0xce, 0x3c, 0x80,
            0, 0, 0, 1, 0x65, 0x88, 0x84, 0x21,
        ];
        let mut message = vec![0x12, 0x04, b'h', b'2', b'6', b'4'];
        message.extend_from_slice(&[0x1a, sample.len() as u8]);
        message.extend_from_slice(&sample);
        let media = decode_media(&message, "foxglove.CompressedVideo", "protobuf").unwrap();
        match media {
            Some(Media::Video { codec, data }) => {
                assert_eq!(codec, "h264");
                assert_eq!(data, sample);
            }
            _ => panic!("expected H.264 video media"),
        }
    }

    #[test]
    fn cdr_compressed_video_keeps_h265_access_unit() {
        let sample = [
            0, 0, 0, 1, 0x40, 0x01, 0x0c, 0x01,
            0, 0, 0, 1, 0x42, 0x01, 0x01, 0x01,
            0, 0, 0, 1, 0x44, 0x01, 0xc1, 0x73,
            0, 0, 0, 1, 0x26, 0x01, 0xaf, 0x09,
        ];
        let mut msg = vec![0x00, 0x01, 0x00, 0x00];
        msg.extend_from_slice(&10u32.to_le_bytes());
        msg.extend_from_slice(&20u32.to_le_bytes());
        msg.extend_from_slice(&9u32.to_le_bytes());
        msg.extend_from_slice(b"stereo_l");
        msg.push(0);
        while msg.len() % 4 != 0 { msg.push(0); }
        msg.extend_from_slice(&(sample.len() as u32).to_le_bytes());
        msg.extend_from_slice(&sample);
        while msg.len() % 4 != 0 { msg.push(0); }
        msg.extend_from_slice(&5u32.to_le_bytes());
        msg.extend_from_slice(b"h265");
        msg.push(0);
        while msg.len() % 4 != 0 { msg.push(0); }
        let media = decode_media(&msg, "foxglove_msgs/msg/CompressedVideo", "cdr").unwrap();
        match media {
            Some(Media::Video { codec, data }) => {
                assert_eq!(codec, "h265");
                assert_eq!(data, sample);
            }
            _ => panic!("expected H.265 video media"),
        }
    }

    #[test]
    fn real_h264_sps_dimensions_and_mp4_muxing_when_ffmpeg_available() {
        if !detect_ffmpeg() { return; }
        let output = Command::new("ffmpeg")
            .args(["-y", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i",
                "color=c=black:s=160x120:r=15", "-frames:v", "1", "-c:v", "libx264",
                "-threads", "1", "-preset", "ultrafast", "-tune", "zerolatency", "-f", "h264", "pipe:1"])
            .output().unwrap();
        if !output.status.success() { return; }
        let sps = split_annex_b(&output.stdout).into_iter()
            .find(|nal| !nal.is_empty() && nal[0] & 0x1f == 7).unwrap();
        let (width, height) = parse_h264_dimensions(sps).unwrap();
        assert_eq!((width, height), (160, 120));
        let temp = tempfile::Builder::new().suffix(".mp4").tempfile().unwrap();
        let mut muxer = MuxerBuilder::new(temp)
            .video(VideoCodec::H264, width, height, 15.0)
            .with_fast_start(false)
            .build_streaming().unwrap();
        muxer.write_video(0.0, &output.stdout, true).unwrap();
        muxer.finish_in_place().unwrap();
        let mp4 = muxer.into_writer();
        let bytes = std::fs::read(mp4.path()).unwrap();
        assert!(bytes.windows(4).any(|part| part == b"ftyp"));
    }

    #[tokio::test]
    async fn serves_mjpeg_frames_as_multipart_stream() {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        drop(sender);
        let response = serve_mjpeg_receiver(receiver, Frame {
            timestamp: 0,
            mime: "image/jpeg",
            codec: "jpeg",
            data: vec![0xff, 0xd8, 0xff, 0xd9],
        });
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::CONTENT_TYPE).unwrap().to_str().unwrap().starts_with("multipart/x-mixed-replace"));
        let body = axum::body::to_bytes(response.into_body(), 1024).await.unwrap();
        assert!(body.windows(13).any(|part| part == b"--mcapframe\r\n"));
        assert!(body.windows(4).any(|part| part == [0xff, 0xd8, 0xff, 0xd9]));
    }

    #[tokio::test]
    async fn serves_mp4_byte_ranges() {
        use std::io::Write as _;
        let mut temp = tempfile::Builder::new().suffix(".mp4").tempfile().unwrap();
        temp.write_all(b"0123456789").unwrap();
        let response = serve_mp4_range(Arc::new(temp), Some("bytes=2-5".into())).await;
        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers().get(header::CONTENT_RANGE).unwrap(), "bytes 2-5/10");
        let body = axum::body::to_bytes(response.into_body(), 64).await.unwrap();
        assert_eq!(&body[..], b"2345");
    }

    #[test]
    fn cdr_raw_rgb_image_is_encoded_to_jpeg() {
        let mut msg = vec![0x00, 0x01, 0x00, 0x00];
        msg.extend_from_slice(&1u32.to_le_bytes());
        msg.extend_from_slice(&2u32.to_le_bytes());
        msg.extend_from_slice(&9u32.to_le_bytes());
        msg.extend_from_slice(b"cam_head");
        msg.push(0);
        while msg.len() % 4 != 0 { msg.push(0); }
        msg.extend_from_slice(&6u32.to_le_bytes()); // height
        msg.extend_from_slice(&8u32.to_le_bytes()); // width
        msg.extend_from_slice(&5u32.to_le_bytes()); // rgb8 plus NUL
        msg.extend_from_slice(b"rgb8");
        msg.push(0);
        while msg.len() % 4 != 0 { msg.push(0); }
        msg.push(0); // is_bigendian
        while msg.len() % 4 != 0 { msg.push(0); }
        let pixels: Vec<u8> = (0..8 * 6 * 3).map(|i| (i % 251) as u8).collect();
        msg.extend_from_slice(&(8u32 * 3).to_le_bytes()); // step
        msg.extend_from_slice(&(pixels.len() as u32).to_le_bytes());
        msg.extend_from_slice(&pixels);
        let frame = decode_ros_raw_image(&msg, true).unwrap().unwrap();
        assert_eq!(frame.codec, "jpeg");
        assert!(frame.data.starts_with(&[0xff, 0xd8, 0xff]));
    }

    #[test]
    fn real_h265_sps_dimensions_and_mp4_muxing_when_ffmpeg_available() {
        if !detect_ffmpeg() { return; }
        let output = Command::new("ffmpeg")
            .args(["-y", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i",
                "color=c=black:s=160x120:r=15", "-frames:v", "1", "-c:v", "libx265",
                "-threads", "1", "-x265-params", "pools=1:frame-threads=1", "-f", "hevc", "pipe:1"])
            .output().unwrap();
        if !output.status.success() { return; }
        let sps = split_annex_b(&output.stdout).into_iter()
            .find(|nal| nal.len() >= 2 && ((nal[0] >> 1) & 0x3f) == 33).unwrap();
        let (width, height) = parse_h265_dimensions(sps).unwrap();
        assert_eq!((width, height), (160, 120));
        let temp = tempfile::Builder::new().suffix(".mp4").tempfile().unwrap();
        let mut muxer = MuxerBuilder::new(temp)
            .video(VideoCodec::H265, width, height, 15.0)
            .with_fast_start(false)
            .build_streaming().unwrap();
        muxer.write_video(0.0, &output.stdout, true).unwrap();
        muxer.finish_in_place().unwrap();
        let mp4 = muxer.into_writer();
        let bytes = std::fs::read(mp4.path()).unwrap();
        assert!(bytes.windows(4).any(|part| part == b"ftyp"));
        let transcoded = transcode_h265_to_h264(mp4, None).unwrap();
        let transcoded_bytes = std::fs::read(transcoded.path()).unwrap();
        assert!(transcoded_bytes.windows(4).any(|part| part == b"ftyp"));
        let verify = Command::new("ffmpeg")
            .args(["-v", "error", "-i"])
            .arg(transcoded.path())
            .args(["-f", "null", "-"])
            .output().unwrap();
        assert!(verify.status.success(), "H.265→H.264 transcode output should decode");
    }

    #[test]
    fn maps_video_probe_errors_to_go_http_statuses() {
        assert_eq!(
            video_error_status(&anyhow::anyhow!("缺少 MCAP 文件或视频 Topic")),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            video_error_status(&anyhow::anyhow!("仅支持播放 .mcap 文件")),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            video_error_status(&anyhow::anyhow!("读取 MCAP 失败: invalid magic")),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            video_error_status(&anyhow::Error::new(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "missing",
            ))),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            video_error_status(&anyhow::anyhow!("无法解析 Topic")),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[test]
    fn parses_single_and_suffix_byte_ranges() {
        assert_eq!(parse_byte_range(None, 100).unwrap(), (0, 99, false));
        assert_eq!(parse_byte_range(Some("bytes=10-19"), 100).unwrap(), (10, 19, true));
        assert_eq!(parse_byte_range(Some("bytes=90-"), 100).unwrap(), (90, 99, true));
        assert_eq!(parse_byte_range(Some("bytes=-10"), 100).unwrap(), (90, 99, true));
        assert!(parse_byte_range(Some("bytes=100-"), 100).is_err());
        assert!(parse_byte_range(Some("bytes=0-1,4-5"), 100).is_err());
    }

    #[test]
    fn detects_embedded_jpeg_payload() {
        let payload = [0x01, 0x02, 0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10];
        assert_eq!(embedded_image_frame(&payload).unwrap().mime, "image/jpeg");
    }

    #[test]
    fn detects_jpeg_png_and_webp_magic() {
        assert_eq!(image_frame(&[0xff, 0xd8, 0xff, 0]).unwrap().mime, "image/jpeg");
        assert_eq!(image_frame(b"\x89PNG\r\n\x1a\nrest").unwrap().mime, "image/png");
        assert_eq!(image_frame(b"RIFF0000WEBPdata").unwrap().mime, "image/webp");
    }

    #[test]
    fn protobuf_extracts_nested_jpeg_payload() {
        let jpeg = [0xff, 0xd8, 0xff, 0xe0, 0x00, 0x10, b'J', b'F', b'I', b'F'];
        let mut inner = vec![0x1a, jpeg.len() as u8];
        inner.extend_from_slice(&jpeg);
        let mut outer = vec![0x0a, inner.len() as u8];
        outer.extend_from_slice(&inner);
        let found = decode_protobuf(&outer, "compressedimage", 0).unwrap();
        assert!(matches!(found, Some(Media::Image(_))));
    }

    #[test]
    fn ros1_compressed_image_payload_is_extracted() {
        let mut msg = Vec::new();
        msg.extend_from_slice(&0u32.to_le_bytes()); // seq
        msg.extend_from_slice(&0u32.to_le_bytes()); // stamp sec
        msg.extend_from_slice(&0u32.to_le_bytes()); // stamp nsec
        msg.extend_from_slice(&1u32.to_le_bytes()); // frame_id len
        msg.push(0);
        msg.extend_from_slice(&5u32.to_le_bytes()); // format len
        msg.extend_from_slice(b"jpeg\0");
        let jpeg = [0xff, 0xd8, 0xff, 0xe0];
        msg.extend_from_slice(&(jpeg.len() as u32).to_le_bytes());
        msg.extend_from_slice(&jpeg);
        let found = decode_ros_compressed(&msg, false, "sensor_msgs/compressedimage").unwrap();
        assert!(matches!(found, Some(Media::Image(_))));
    }

    #[test]
    fn ros1_raw_rgb_image_is_encoded_to_jpeg() {
        let mut msg = Vec::new();
        msg.extend_from_slice(&0u32.to_le_bytes()); // seq
        msg.extend_from_slice(&0u32.to_le_bytes()); // stamp sec
        msg.extend_from_slice(&0u32.to_le_bytes()); // stamp nsec
        msg.extend_from_slice(&1u32.to_le_bytes()); // frame_id length
        msg.push(0);
        msg.extend_from_slice(&1u32.to_le_bytes()); // height
        msg.extend_from_slice(&1u32.to_le_bytes()); // width
        msg.extend_from_slice(&5u32.to_le_bytes()); // encoding length
        msg.extend_from_slice(b"rgb8\0");
        msg.push(0); // is_bigendian
        msg.extend_from_slice(&3u32.to_le_bytes()); // step
        msg.extend_from_slice(&3u32.to_le_bytes()); // data length
        msg.extend_from_slice(&[255, 0, 0]);
        let frame = decode_ros_raw_image(&msg, false).unwrap().unwrap();
        assert_eq!(frame.mime, "image/jpeg");
        assert!(frame.data.starts_with(&[0xff, 0xd8, 0xff]));
    }

    #[test]
    fn normalizes_length_prefixed_nalus_for_streaming_muxer() {
        let payload = [0, 0, 0, 2, 0x65, 0x88, 0, 0, 0, 2, 0x06, 0x05];
        assert_eq!(
            normalize_annex_b(&payload).unwrap(),
            [0, 0, 0, 1, 0x65, 0x88, 0, 0, 0, 1, 0x06, 0x05]
        );
    }

    #[test]
    fn detects_h264_and_h265_keyframes_in_length_prefixed_samples() {
        let h264_idr = [0, 0, 0, 2, 0x65, 0x88];
        let h265_idr = [0, 0, 0, 2, 0x26, 0x01];
        assert!(is_keyframe_payload("h264", &h264_idr));
        assert!(is_keyframe_payload("h265", &h265_idr));
    }

    #[test]
    fn classifies_length_prefixed_h264_payload() {
        let payload = [0, 0, 0, 2, 0x65, 0x88];
        assert_eq!(classify_video_payload(&payload, "h264", "video"), Some("h264"));
    }

    #[test]
    fn decode_media_preserves_malformed_protobuf_error() {
        let error = decode_media(&[0x0a, 0x05, 1, 2], "image", "protobuf")
            .err().expect("malformed protobuf should retain its decoder error");
        assert!(error.to_string().contains("越界"));
    }

    #[test]
    fn rejects_truncated_protobuf() {
        assert!(decode_protobuf(&[0x0a, 0x05, 1, 2], "image", 0).is_err());
    }
}
