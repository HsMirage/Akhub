//! RFC 2046 `multipart/form-data` 解析与零拷贝/临时文件流式改写引擎。
//!
//! 设计目标：
//! - 从 `Content-Type` 请求头解析 `boundary=`（支持引号、空白、RFC 2046 preamble），
//!   缺失时安全回退到正文首个 `--` 分隔行；
//! - 单遍流式扫描完成 `model`、`stream`、`response_format`、`non_file_text_bytes`
//!   与全部非文件 `model` 值区间的提取，严格排除带 `filename=` / `filename*=` 的文件 part，
//!   严格校验闭合分隔符 `--boundary--`（不会被 `--boundary-extra` 误触发）；
//! - 与 `passthrough::read_body` 使用相同的 8 MiB 内存阈值：超过 8 MiB 自动落入
//!   数据目录临时文件，转发时通过 `reqwest::Body::wrap_stream` 按区间拼接流式发送，
//!   消除大视频/音频/图片上传的 3× 内存放大。

use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderValue, header};
use futures::{Stream, StreamExt as _};
use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _, AsyncWriteExt as _};

use crate::domain::Protocol;
use crate::gateway::error::{ErrorCode, GatewayError};

/// multipart 请求体在内存中的默认上限（8 MiB）；超过后落临时文件。
pub const IN_MEMORY_MULTIPART_LIMIT: usize = 8 * 1024 * 1024;

/// 扫描临时文件与流式转发时的分块大小（64 KiB）。
const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// 单个 part 头部区域上限（64 KiB），防止畸形无空行报文耗尽内存。
const MAX_PART_HEADER_BYTES: usize = 64 * 1024;

/// 控制字段（`model` / `stream` / `response_format`）值捕获上限（4 KiB）。
const MAX_CONTROL_VALUE_BYTES: usize = 4 * 1024;

/// 单遍扫描得到的 multipart 摘要信息。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MultipartSummary {
    /// 首个非空、非文件 `name="model"` part 的值（两端去空白）。
    pub model: Option<String>,
    /// 是否存在非文件 `name="stream"` part 且其值为真（`true`/`1`/`yes`/`on`）。
    pub streaming: bool,
    /// 首个非空、非文件 `name="response_format"` part 的值（两端去空白）。
    pub response_format: Option<String>,
    /// 仅限非文件的媒体计价字段，不保存提示词或文件内容。复用原有单遍扫描和长度上限。
    pub(crate) pricing_fields: serde_json::Value,
    /// 所有非文件 part 的值字节总数（用于 TPM 估算，排除文件本体）。
    pub non_file_text_bytes: usize,
    /// 全部非文件 `name="model"` part 的值字节区间 `(start, end)`（有序、不重叠）。
    pub model_value_spans: Vec<(usize, usize)>,
}

/// 供跨协议媒体适配器使用的解析后 multipart 字段/文件项。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartPart {
    pub name: String,
    pub filename: Option<String>,
    pub content_type: Option<String>,
    pub data: Vec<u8>,
}

impl MultipartPart {
    pub fn is_file(&self) -> bool {
        self.filename.is_some()
    }

    pub fn text(&self) -> Option<&str> {
        std::str::from_utf8(&self.data).ok()
    }
}

/// 可重放的 multipart 请求体：小体常驻内存，大体落临时文件。
#[derive(Debug, Clone)]
pub struct MultipartBody {
    storage: MultipartStorage,
    /// 保留客户端原始 `Content-Type`（含 boundary）。
    pub content_type: HeaderValue,
    /// 原始请求体总字节数。
    pub total_bytes: usize,
    /// 单遍扫描得到的字段摘要与 `model` 改写区间。
    pub summary: MultipartSummary,
}

#[derive(Debug, Clone)]
enum MultipartStorage {
    Memory(Bytes),
    TempFile(Arc<tempfile::NamedTempFile>),
}

/// 判断请求头是否为 `multipart/form-data`。
pub fn is_multipart_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .trim_start()
                .as_bytes()
                .get(..b"multipart/form-data".len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"multipart/form-data"))
        })
}

/// 校验拟写入 multipart `model` 字段的上游模型名是否安全。
pub fn validate_model_replacement(model: &str) -> Result<(), io::Error> {
    if model.is_empty() || model.chars().any(char::is_control) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "上游模型名包含 multipart 不安全字符或为空",
        ));
    }
    Ok(())
}

impl MultipartBody {
    /// 是否落盘在临时文件中（便于监控与单元测试断言）。
    pub fn is_spooled(&self) -> bool {
        matches!(self.storage, MultipartStorage::TempFile(_))
    }

    /// 供跨协议媒体适配器（如 multipart `edits` → Chat / multipart `/v1/videos` → Ark）
    /// 提取全部表单字段与文件 part（带总字节数上限保护）。
    pub async fn extract_parts(&self, max_total_bytes: usize) -> io::Result<Vec<MultipartPart>> {
        if self.total_bytes > max_total_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("multipart 请求体超过适配上限 {max_total_bytes} 字节"),
            ));
        }
        let ct = self.content_type.to_str().ok().map(str::to_string);
        match &self.storage {
            MultipartStorage::Memory(bytes) => {
                let mut cursor = io::Cursor::new(bytes.as_ref());
                parse_multipart_parts_reader(&mut cursor, ct.as_deref())
            }
            MultipartStorage::TempFile(temp_file) => {
                let guard = Arc::clone(temp_file);
                tokio::task::spawn_blocking(move || -> io::Result<Vec<MultipartPart>> {
                    let mut reader = guard.reopen()?;
                    parse_multipart_parts_reader(&mut reader, ct.as_deref())
                })
                .await
                .map_err(io::Error::other)?
            }
        }
    }

    /// 计算按给定 `rewritten_model` 拼接后的精确字节长度。
    ///
    /// 调用方可在发往上游时附带 `Content-Length`，避免部分上游不兼容 chunked multipart。
    pub fn content_length(&self, rewritten_model: Option<&str>) -> usize {
        let Some(model) = rewritten_model else {
            return self.total_bytes;
        };
        if self.summary.model_value_spans.is_empty() {
            return self.total_bytes;
        }
        let removed: usize = self
            .summary
            .model_value_spans
            .iter()
            .map(|(start, end)| end.saturating_sub(*start))
            .sum();
        let added = model
            .len()
            .saturating_mul(self.summary.model_value_spans.len());
        self.total_bytes
            .saturating_sub(removed)
            .saturating_add(added)
    }

    /// 生成可发送的 `reqwest::Body`。
    ///
    /// - 内存态：零整包拷贝，直接切片引用 `Bytes` 并在全部非文件 `name="model"` 位置插入新值；
    /// - 临时文件态：重新打开独立文件描述符，通过 `reqwest::Body::wrap_stream` 异步分块流式拼接，
    ///   绝不把整份大文件读回内存；支持跨重试目标多次调用。
    pub fn to_reqwest_body(&self, rewritten_model: Option<&str>) -> io::Result<reqwest::Body> {
        if let Some(model) = rewritten_model {
            validate_model_replacement(model)?;
        }
        match (&self.storage, rewritten_model) {
            (MultipartStorage::Memory(bytes), None) => Ok(reqwest::Body::from(bytes.clone())),
            (MultipartStorage::Memory(bytes), Some(_))
                if self.summary.model_value_spans.is_empty() =>
            {
                Ok(reqwest::Body::from(bytes.clone()))
            }
            _ => {
                let stream = self.splice_stream(rewritten_model)?;
                Ok(reqwest::Body::wrap_stream(stream))
            }
        }
    }

    /// 构造拼接后的异步字节流（供 `to_reqwest_body` 及单元测试复用）。
    pub fn splice_stream(
        &self,
        rewritten_model: Option<&str>,
    ) -> io::Result<Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send>>> {
        if let Some(model) = rewritten_model {
            validate_model_replacement(model)?;
        }
        let replacement = rewritten_model
            .filter(|_| !self.summary.model_value_spans.is_empty())
            .map(|m| Bytes::copy_from_slice(m.as_bytes()));

        match &self.storage {
            MultipartStorage::Memory(bytes) => {
                let mut chunks: Vec<Bytes> =
                    Vec::with_capacity(self.summary.model_value_spans.len().saturating_mul(2) + 1);
                match replacement {
                    Some(rep) => {
                        let mut cursor = 0usize;
                        for &(start, end) in &self.summary.model_value_spans {
                            let start = start.min(bytes.len());
                            let end = end.min(bytes.len()).max(start);
                            if start > cursor {
                                chunks.push(bytes.slice(cursor..start));
                            }
                            if !rep.is_empty() {
                                chunks.push(rep.clone());
                            }
                            cursor = end;
                        }
                        if cursor < bytes.len() {
                            chunks.push(bytes.slice(cursor..bytes.len()));
                        }
                    }
                    None => {
                        if !bytes.is_empty() {
                            chunks.push(bytes.clone());
                        }
                    }
                }
                Ok(Box::pin(futures::stream::iter(
                    chunks.into_iter().map(Ok::<Bytes, io::Error>),
                )))
            }
            MultipartStorage::TempFile(temp_file) => {
                let mut ops: Vec<SpliceOp> =
                    Vec::with_capacity(self.summary.model_value_spans.len().saturating_mul(2) + 1);
                match replacement {
                    Some(rep) => {
                        let mut cursor = 0usize;
                        for &(start, end) in &self.summary.model_value_spans {
                            let start = start.min(self.total_bytes);
                            let end = end.min(self.total_bytes).max(start);
                            if start > cursor {
                                ops.push(SpliceOp::FileRange {
                                    start: cursor as u64,
                                    len: (start - cursor) as u64,
                                });
                            }
                            if !rep.is_empty() {
                                ops.push(SpliceOp::Literal(rep.clone()));
                            }
                            cursor = end;
                        }
                        if cursor < self.total_bytes {
                            ops.push(SpliceOp::FileRange {
                                start: cursor as u64,
                                len: (self.total_bytes - cursor) as u64,
                            });
                        }
                    }
                    None => {
                        if self.total_bytes > 0 {
                            ops.push(SpliceOp::FileRange {
                                start: 0,
                                len: self.total_bytes as u64,
                            });
                        }
                    }
                }

                // 持有 Arc<NamedTempFile> 确保流存活期间临时文件不会被提前删除。
                let guard = Arc::clone(temp_file);
                let std_file = guard.reopen()?;
                let stream = async_stream::try_stream! {
                    let _keep_alive = guard;
                    let mut file = tokio::fs::File::from_std(std_file);
                    let mut current_pos = 0u64;
                    for op in ops {
                        match op {
                            SpliceOp::Literal(lit) => {
                                yield lit;
                            }
                            SpliceOp::FileRange { start, mut len } => {
                                if start != current_pos {
                                    file.seek(io::SeekFrom::Start(start)).await?;
                                    current_pos = start;
                                }
                                while len > 0 {
                                    let to_read = (len as usize).min(STREAM_CHUNK_BYTES);
                                    let mut buf = vec![0u8; to_read];
                                    let read = file.read(&mut buf).await?;
                                    if read == 0 {
                                        Err(io::Error::new(
                                            io::ErrorKind::UnexpectedEof,
                                            "multipart 临时文件意外截断",
                                        ))?;
                                    }
                                    buf.truncate(read);
                                    current_pos += read as u64;
                                    len -= read as u64;
                                    yield Bytes::from(buf);
                                }
                            }
                        }
                    }
                };
                Ok(Box::pin(stream))
            }
        }
    }
}

enum SpliceOp {
    FileRange { start: u64, len: u64 },
    Literal(Bytes),
}

/// 读取 multipart 请求体并执行单遍扫描。
///
/// 小于等于 `IN_MEMORY_MULTIPART_LIMIT`（8 MiB）时常驻内存，超出后自动落入 `temp_dir`
/// 下的临时文件并在阻塞线程池上执行流式扫描，避免阻塞 Tokio 工作线程。
pub async fn read_multipart_body(
    body: Body,
    content_type: Option<&str>,
    max_bytes: usize,
    protocol: Protocol,
    temp_dir: &Path,
) -> Result<MultipartBody, GatewayError> {
    read_multipart_body_with_threshold(
        body,
        content_type,
        max_bytes,
        IN_MEMORY_MULTIPART_LIMIT,
        protocol,
        temp_dir,
    )
    .await
}

/// 可指定内存落盘阈值的内部实现（供单元测试覆盖落盘与流式拼接路径）。
pub(crate) async fn read_multipart_body_with_threshold(
    body: Body,
    content_type: Option<&str>,
    max_bytes: usize,
    in_memory_limit: usize,
    protocol: Protocol,
    temp_dir: &Path,
) -> Result<MultipartBody, GatewayError> {
    let too_large = || {
        GatewayError::new(
            ErrorCode::RequestTooLarge,
            format!("请求体超过上限 {max_bytes} 字节，或读取中断"),
        )
        .with_protocol(protocol)
    };
    let disk_error = |error: io::Error| {
        tracing::warn!(%error, "multipart 临时请求体读写失败");
        GatewayError::new(ErrorCode::InternalError, "内部错误，详见服务端日志")
            .with_protocol(protocol)
    };

    let header_value = content_type
        .and_then(|ct| HeaderValue::from_str(ct).ok())
        .unwrap_or_else(|| HeaderValue::from_static("multipart/form-data"));
    let ct_owned = content_type.map(str::to_string);

    let mut stream = body.into_data_stream();
    let mut memory: Vec<u8> = Vec::new();
    let mut spooled: Option<(Arc<tempfile::NamedTempFile>, tokio::fs::File)> = None;
    let mut size = 0usize;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|_| too_large())?;
        size = size.saturating_add(chunk.len());
        if size > max_bytes {
            return Err(too_large());
        }
        if spooled.is_none() && memory.len().saturating_add(chunk.len()) > in_memory_limit {
            let temp_dir_owned = temp_dir.to_path_buf();
            let (temp, std_writer) = tokio::task::spawn_blocking(
                move || -> io::Result<(tempfile::NamedTempFile, std::fs::File)> {
                    if !temp_dir_owned.exists() {
                        std::fs::create_dir_all(&temp_dir_owned)?;
                    }
                    let created = tempfile::Builder::new()
                        .prefix("multipart-")
                        .tempfile_in(&temp_dir_owned)?;
                    let writer = created.as_file().try_clone()?;
                    Ok((created, writer))
                },
            )
            .await
            .map_err(|error| disk_error(io::Error::other(error)))?
            .map_err(disk_error)?;

            let mut writer = tokio::fs::File::from_std(std_writer);
            if !memory.is_empty() {
                writer.write_all(&memory).await.map_err(disk_error)?;
                memory = Vec::new();
            }
            spooled = Some((Arc::new(temp), writer));
        }
        match &mut spooled {
            Some((_, writer)) => writer.write_all(&chunk).await.map_err(disk_error)?,
            None => memory.extend_from_slice(&chunk),
        }
    }

    match spooled {
        Some((temp, mut writer)) => {
            writer.flush().await.map_err(disk_error)?;
            drop(writer);
            let scan_temp = Arc::clone(&temp);
            let ct_for_scan = ct_owned.clone();
            let summary = tokio::task::spawn_blocking(move || -> io::Result<MultipartSummary> {
                let mut reader = scan_temp.reopen()?;
                scan_multipart_reader(&mut reader, ct_for_scan.as_deref())
            })
            .await
            .map_err(|error| disk_error(io::Error::other(error)))?
            .map_err(disk_error)?;

            Ok(MultipartBody {
                storage: MultipartStorage::TempFile(temp),
                content_type: header_value,
                total_bytes: size,
                summary,
            })
        }
        None => {
            let bytes = Bytes::from(memory);
            let summary = scan_multipart_slice(&bytes, ct_owned.as_deref());
            Ok(MultipartBody {
                storage: MultipartStorage::Memory(bytes),
                content_type: header_value,
                total_bytes: size,
                summary,
            })
        }
    }
}

/// 从 `Content-Type` 头值解析 `boundary=` 参数。
///
/// 支持引号包裹（含 `\"` / `\\` 转义）、参数两侧空白与不区分大小写的参数名。
pub fn parse_boundary(content_type: &str) -> Option<String> {
    let bytes = content_type.as_bytes();
    // 跳过 media-type 本身（首个 `;` 之前）。
    let semi = bytes.iter().position(|&b| b == b';')?;
    let params = parse_header_params(&bytes[semi + 1..]);
    for (name, value) in params {
        if name.eq_ignore_ascii_case("boundary") {
            let trimmed = value.trim_matches(|c| c == ' ' || c == '\t');
            if !trimmed.is_empty()
                && trimmed.len() <= 256
                && !trimmed.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0)
            {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

/// 对内存中的完整 multipart 字节切片执行单遍扫描。
pub fn scan_multipart_slice(body: &[u8], content_type: Option<&str>) -> MultipartSummary {
    let mut cursor = io::Cursor::new(body);
    scan_multipart_reader(&mut cursor, content_type).unwrap_or_default()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ControlField<'a> {
    Pricing(&'a str),
    Model,
    Stream,
    ResponseFormat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DelimiterKind {
    NextPart { line_end_after_lf: usize },
    Closing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DelimiterCheck {
    Match(DelimiterKind),
    NotMatch,
    NeedMoreData,
}

/// 带 2 字节前向保留窗口的流式分块读取器：保证 `buf[pos - 1]` / `buf[pos - 2]`
/// 在任意位置都可安全检查前导 `\r\n` 或 `\n`，且内存占用恒定在 ~64–128 KiB。
struct ChunkWindow<'a, R: io::Read> {
    reader: &'a mut R,
    buf: Vec<u8>,
    pos: usize,
    base_offset: usize,
    eof: bool,
}

impl<'a, R: io::Read> ChunkWindow<'a, R> {
    fn new(reader: &'a mut R) -> Self {
        Self {
            reader,
            buf: Vec::with_capacity(STREAM_CHUNK_BYTES + 4096),
            pos: 0,
            base_offset: 0,
            eof: false,
        }
    }

    fn abs_pos(&self) -> usize {
        self.base_offset + self.pos
    }

    /// 压缩已消费的前缀（保留最多 2 字节用于检查 `\r\n`），同步维护绝对偏移。
    fn compact_prefix(&mut self) {
        let drop_len = self.pos.saturating_sub(2);
        if drop_len > 0 {
            self.buf.drain(..drop_len);
            self.base_offset += drop_len;
            self.pos -= drop_len;
        }
    }

    /// 压缩已消费的前缀（保留最多 2 字节用于检查 `\r\n`）并尽量补足到至少 `min_avail` 字节。
    fn compact_and_fill(&mut self, min_avail: usize) -> io::Result<()> {
        self.compact_prefix();
        while !self.eof && self.buf.len().saturating_sub(self.pos) < min_avail {
            let mut scratch = [0u8; STREAM_CHUNK_BYTES];
            let read = self.reader.read(&mut scratch)?;
            if read == 0 {
                self.eof = true;
                break;
            }
            self.buf.extend_from_slice(&scratch[..read]);
        }
        Ok(())
    }

    /// 补读更多数据前先释放 `pos` 之前已扫描的前缀（保留前导 2 字节），防止连续跨块候选导致窗口膨胀。
    fn fill_more(&mut self) -> io::Result<bool> {
        self.compact_prefix();
        if self.eof {
            return Ok(false);
        }
        let mut scratch = [0u8; STREAM_CHUNK_BYTES];
        let read = self.reader.read(&mut scratch)?;
        if read == 0 {
            self.eof = true;
            return Ok(false);
        }
        self.buf.extend_from_slice(&scratch[..read]);
        Ok(true)
    }
}

/// 单遍流式扫描 RFC 2046 multipart 输入流。
fn scan_multipart_reader<R: io::Read>(
    reader: &mut R,
    content_type: Option<&str>,
) -> io::Result<MultipartSummary> {
    let mut summary = MultipartSummary::default();
    let mut win = ChunkWindow::new(reader);

    // 1. 解析 delimiter（`--<boundary>`）：优先使用 Content-Type 头，缺失时回退到首行 `--...`。
    let delimiter: Vec<u8> = if let Some(boundary) = content_type.and_then(parse_boundary) {
        let mut d = Vec::with_capacity(boundary.len() + 2);
        d.extend_from_slice(b"--");
        d.extend_from_slice(boundary.as_bytes());
        d
    } else {
        win.compact_and_fill(1024)?;
        let Some(fallback) = detect_fallback_delimiter(&win.buf[win.pos..]) else {
            return Ok(summary);
        };
        fallback
    };

    let min_lookahead = delimiter.len() + 4;

    // 2. 定位首个 `--boundary`（允许 RFC 2046 preamble 存在）。
    match advance_to_first_delimiter(&mut win, &delimiter, min_lookahead)? {
        Some(DelimiterKind::NextPart { line_end_after_lf }) => {
            win.pos = line_end_after_lf;
        }
        Some(DelimiterKind::Closing) | None => return Ok(summary),
    }

    // 3. 逐个扫描 part（头部 + 正文）。
    loop {
        let Some((part_name, is_file)) = read_part_headers(&mut win)? else {
            return Ok(summary);
        };
        let value_start = win.abs_pos();
        let control_field = if is_file {
            None
        } else {
            match part_name.as_deref() {
                Some("model") => Some(ControlField::Model),
                Some("stream") => Some(ControlField::Stream),
                Some("response_format") => Some(ControlField::ResponseFormat),
                Some(
                    name @ ("n" | "seconds" | "duration" | "size" | "resolution" | "quality"
                    | "mode"),
                ) => Some(ControlField::Pricing(name)),
                _ => None,
            }
        };

        let mut captured: Vec<u8> = Vec::new();
        let Some((boundary_idx, kind)) = scan_until_next_delimiter(
            &mut win,
            &delimiter,
            min_lookahead,
            control_field.is_some(),
            &mut captured,
        )?
        else {
            return Ok(summary);
        };

        let boundary_abs = win.base_offset + boundary_idx;
        let mut trim = 0usize;
        if boundary_abs > value_start && boundary_idx > 0 && win.buf[boundary_idx - 1] == b'\n' {
            trim = 1;
            if boundary_abs.saturating_sub(1) > value_start
                && boundary_idx >= 2
                && win.buf[boundary_idx - 2] == b'\r'
            {
                trim = 2;
            }
        }
        let value_end = boundary_abs.saturating_sub(trim);
        let value_len = value_end.saturating_sub(value_start);

        if !is_file {
            summary.non_file_text_bytes = summary.non_file_text_bytes.saturating_add(value_len);
            if let Some(field) = control_field {
                let value_text =
                    if value_len <= MAX_CONTROL_VALUE_BYTES && captured.len() >= value_len {
                        std::str::from_utf8(&captured[..value_len]).ok()
                    } else {
                        None
                    };
                match field {
                    ControlField::Model => {
                        summary.model_value_spans.push((value_start, value_end));
                        if summary.model.is_none()
                            && let Some(text) = value_text
                        {
                            let trimmed = text.trim();
                            if !trimmed.is_empty() {
                                summary.model = Some(trimmed.to_string());
                            }
                        }
                    }
                    ControlField::Stream => {
                        if let Some(text) = value_text
                            && is_truthy_form_flag(text)
                        {
                            summary.streaming = true;
                        }
                    }
                    ControlField::Pricing(name) => {
                        // 非法或重复的数量字段不能默认为一张。
                        let value = value_text.map(str::trim).map(serde_json::Value::from);
                        summary.pricing_fields[name] = if summary.pricing_fields.get(name).is_some()
                        {
                            serde_json::Value::Null
                        } else {
                            value.unwrap_or(serde_json::Value::Null)
                        };
                    }
                    ControlField::ResponseFormat => {
                        if summary.response_format.is_none()
                            && let Some(text) = value_text
                        {
                            let trimmed = text.trim();
                            if !trimmed.is_empty() {
                                summary.response_format = Some(trimmed.to_string());
                            }
                        }
                    }
                }
            }
        }

        match kind {
            DelimiterKind::Closing => return Ok(summary),
            DelimiterKind::NextPart { line_end_after_lf } => {
                win.pos = line_end_after_lf;
            }
        }
    }
}

/// 回退 boundary 检测：当 `Content-Type` 缺失 `boundary=` 时，从首行 `--<boundary>` 推断。
fn detect_fallback_delimiter(data: &[u8]) -> Option<Vec<u8>> {
    if !data.starts_with(b"--") {
        return None;
    }
    let nl = data.iter().position(|&b| b == b'\n')?;
    let mut end = if nl > 0 && data[nl - 1] == b'\r' {
        nl - 1
    } else {
        nl
    };
    while end > 2 && matches!(data[end - 1], b' ' | b'\t') {
        end -= 1;
    }
    if end <= 2 || end > 258 {
        return None;
    }
    Some(data[..end].to_vec())
}

/// 跳过可选 RFC 2046 preamble，定位首个有效 delimiter。
fn advance_to_first_delimiter<R: io::Read>(
    win: &mut ChunkWindow<'_, R>,
    delimiter: &[u8],
    min_lookahead: usize,
) -> io::Result<Option<DelimiterKind>> {
    loop {
        win.compact_and_fill(STREAM_CHUNK_BYTES.max(min_lookahead))?;
        let mut search = win.pos;
        loop {
            // 候选位置：要么在绝对偏移 0，要么紧跟在某个 `\n` 之后。
            let candidate = if win.base_offset + search == 0 {
                Some(search)
            } else {
                let nl_start = search.saturating_sub(1);
                win.buf[nl_start..]
                    .iter()
                    .position(|&b| b == b'\n')
                    .map(|rel| nl_start + rel + 1)
            };

            let Some(idx) = candidate else {
                break;
            };
            if idx >= win.buf.len() {
                break;
            }

            if win.buf[idx..].len() < delimiter.len() {
                if !win.eof {
                    // 可能被分块截断，保留从 idx 开始的字节并补读。
                    win.pos = idx;
                    if win.fill_more()? {
                        search = win.pos;
                        continue;
                    }
                }
                break;
            }

            if win.buf[idx..].starts_with(delimiter) {
                match classify_delimiter_at(&win.buf, idx, delimiter.len(), win.eof) {
                    DelimiterCheck::Match(kind) => return Ok(Some(kind)),
                    DelimiterCheck::NeedMoreData => {
                        win.pos = idx;
                        if win.fill_more()? {
                            search = win.pos;
                            continue;
                        }
                        if let DelimiterCheck::Match(kind) =
                            classify_delimiter_at(&win.buf, win.pos, delimiter.len(), win.eof)
                        {
                            return Ok(Some(kind));
                        }
                        return Ok(None);
                    }
                    DelimiterCheck::NotMatch => {}
                }
            }
            // 前进到下一个 `\n` 搜索。
            search = idx + 1;
            if search >= win.buf.len() {
                break;
            }
        }

        if win.eof {
            return Ok(None);
        }
        // 保留尾部重叠字节，防止跨块 boundary 被漏扫。
        let keep = delimiter.len() + 4;
        if win.buf.len() > win.pos + keep {
            win.pos = win.buf.len() - keep;
        }
    }
}

struct ParsedPartHeaders {
    name: Option<String>,
    filename: Option<String>,
    content_type: Option<String>,
}

/// 读取一个 part 的头部，返回 `(Option<name>, is_file)`；遇到截断返回 `Ok(None)`。
fn read_part_headers<R: io::Read>(
    win: &mut ChunkWindow<'_, R>,
) -> io::Result<Option<(Option<String>, bool)>> {
    let Some(parsed) = read_part_headers_full(win)? else {
        return Ok(None);
    };
    Ok(Some((parsed.name, parsed.filename.is_some())))
}

/// 读取一个 part 的完整头部信息：`(name, filename, content_type)`。
fn read_part_headers_full<R: io::Read>(
    win: &mut ChunkWindow<'_, R>,
) -> io::Result<Option<ParsedPartHeaders>> {
    let mut part_name: Option<String> = None;
    let mut filename: Option<String> = None;
    let mut content_type: Option<String> = None;
    let mut header_bytes = 0usize;

    loop {
        let line_nl = loop {
            if let Some(rel) = win.buf[win.pos..].iter().position(|&b| b == b'\n') {
                break win.pos + rel;
            }
            if win.buf.len().saturating_sub(win.pos) > MAX_PART_HEADER_BYTES {
                return Ok(None);
            }
            if !win.fill_more()? {
                return Ok(None);
            }
        };

        let line_len = (line_nl + 1).saturating_sub(win.pos);
        header_bytes = header_bytes.saturating_add(line_len);
        if header_bytes > MAX_PART_HEADER_BYTES {
            return Ok(None);
        }

        let line_end = if line_nl > win.pos && win.buf[line_nl - 1] == b'\r' {
            line_nl - 1
        } else {
            line_nl
        };
        let line = &win.buf[win.pos..line_end];
        if line.is_empty() {
            win.pos = line_nl + 1;
            return Ok(Some(ParsedPartHeaders {
                name: part_name,
                filename,
                content_type,
            }));
        }
        if let Some((name, parsed_filename)) = parse_content_disposition_full(line) {
            if parsed_filename.is_some() {
                filename = parsed_filename;
            }
            if name.is_some() {
                part_name = name;
            }
        } else if let Some(ct) = parse_content_type_line(line) {
            content_type = Some(ct);
        }
        win.pos = line_nl + 1;
    }
}

fn parse_content_type_line(line: &[u8]) -> Option<String> {
    let colon = line.iter().position(|&b| b == b':')?;
    if !trim_ascii(&line[..colon]).eq_ignore_ascii_case(b"content-type") {
        return None;
    }
    let val = std::str::from_utf8(trim_ascii(&line[colon + 1..])).ok()?;
    let mime = val.split(';').next()?.trim();
    (!mime.is_empty()).then(|| mime.to_string())
}

fn parse_content_disposition_full(line: &[u8]) -> Option<(Option<String>, Option<String>)> {
    let colon = line.iter().position(|&b| b == b':')?;
    if !trim_ascii(&line[..colon]).eq_ignore_ascii_case(b"content-disposition") {
        return None;
    }
    let value = &line[colon + 1..];
    let semi = value.iter().position(|&b| b == b';')?;
    let mut name: Option<String> = None;
    let mut filename: Option<String> = None;
    for (k, v) in parse_header_params(&value[semi + 1..]) {
        if k.eq_ignore_ascii_case("name") && name.is_none() {
            name = Some(v);
        } else if k.eq_ignore_ascii_case("filename") || k.eq_ignore_ascii_case("filename*") {
            filename = Some(v);
        }
    }
    Some((name, filename))
}

fn parse_multipart_parts_reader<R: io::Read>(
    reader: &mut R,
    content_type: Option<&str>,
) -> io::Result<Vec<MultipartPart>> {
    let mut parts = Vec::new();
    let mut win = ChunkWindow::new(reader);
    let delimiter: Vec<u8> = if let Some(boundary) = content_type.and_then(parse_boundary) {
        let mut d = Vec::with_capacity(boundary.len() + 2);
        d.extend_from_slice(b"--");
        d.extend_from_slice(boundary.as_bytes());
        d
    } else {
        win.compact_and_fill(1024)?;
        let Some(fallback) = detect_fallback_delimiter(&win.buf[win.pos..]) else {
            return Ok(parts);
        };
        fallback
    };
    let min_lookahead = delimiter.len() + 4;
    match advance_to_first_delimiter(&mut win, &delimiter, min_lookahead)? {
        Some(DelimiterKind::NextPart { line_end_after_lf }) => {
            win.pos = line_end_after_lf;
        }
        Some(DelimiterKind::Closing) | None => return Ok(parts),
    }

    loop {
        let Some(ParsedPartHeaders {
            name: part_name,
            filename,
            content_type: part_ct,
        }) = read_part_headers_full(&mut win)?
        else {
            return Ok(parts);
        };
        let value_start = win.abs_pos();
        let mut data = Vec::new();
        let Some((boundary_idx, kind)) =
            scan_until_next_delimiter_collect(&mut win, &delimiter, min_lookahead, &mut data)?
        else {
            return Ok(parts);
        };
        let boundary_abs = win.base_offset + boundary_idx;
        let mut trim = 0usize;
        if boundary_abs > value_start && boundary_idx > 0 && win.buf[boundary_idx - 1] == b'\n' {
            trim = 1;
            if boundary_abs.saturating_sub(1) > value_start
                && boundary_idx >= 2
                && win.buf[boundary_idx - 2] == b'\r'
            {
                trim = 2;
            }
        }
        let value_len = boundary_abs
            .saturating_sub(trim)
            .saturating_sub(value_start);
        data.truncate(value_len);
        if let Some(name) = part_name {
            parts.push(MultipartPart {
                name,
                filename,
                content_type: part_ct,
                data,
            });
        }
        match kind {
            DelimiterKind::Closing => return Ok(parts),
            DelimiterKind::NextPart { line_end_after_lf } => {
                win.pos = line_end_after_lf;
            }
        }
    }
}

fn scan_until_next_delimiter_collect<R: io::Read>(
    win: &mut ChunkWindow<'_, R>,
    delimiter: &[u8],
    min_lookahead: usize,
    out: &mut Vec<u8>,
) -> io::Result<Option<(usize, DelimiterKind)>> {
    loop {
        win.compact_and_fill(STREAM_CHUNK_BYTES.max(min_lookahead))?;
        let mut search = win.pos;
        loop {
            let nl_start = search.saturating_sub(1);
            let Some(rel_nl) = win.buf[nl_start..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let idx = nl_start + rel_nl + 1;
            if idx >= win.buf.len() {
                break;
            }
            if win.buf[idx..].len() < delimiter.len() {
                if !win.eof {
                    out.extend_from_slice(&win.buf[win.pos..idx]);
                    win.pos = idx;
                    if win.fill_more()? {
                        search = win.pos;
                        continue;
                    }
                }
                break;
            }
            if win.buf[idx..].starts_with(delimiter) {
                match classify_delimiter_at(&win.buf, idx, delimiter.len(), win.eof) {
                    DelimiterCheck::Match(kind) => {
                        out.extend_from_slice(&win.buf[win.pos..idx]);
                        return Ok(Some((idx, kind)));
                    }
                    DelimiterCheck::NeedMoreData => {
                        out.extend_from_slice(&win.buf[win.pos..idx]);
                        win.pos = idx;
                        if win.fill_more()? {
                            search = win.pos;
                            continue;
                        }
                        if let DelimiterCheck::Match(kind) =
                            classify_delimiter_at(&win.buf, win.pos, delimiter.len(), win.eof)
                        {
                            return Ok(Some((win.pos, kind)));
                        }
                        return Ok(None);
                    }
                    DelimiterCheck::NotMatch => {}
                }
            }
            search = idx + 1;
            if search >= win.buf.len() {
                break;
            }
        }
        if win.eof {
            return Ok(None);
        }
        let keep = delimiter.len() + 4;
        if win.buf.len() > win.pos + keep {
            let safe_end = win.buf.len() - keep;
            out.extend_from_slice(&win.buf[win.pos..safe_end]);
            win.pos = safe_end;
        }
    }
}

/// 在 part 正文中扫描下一个有效 boundary delimiter，同时按需收集少量控制字段字节。
fn scan_until_next_delimiter<R: io::Read>(
    win: &mut ChunkWindow<'_, R>,
    delimiter: &[u8],
    min_lookahead: usize,
    capture: bool,
    captured: &mut Vec<u8>,
) -> io::Result<Option<(usize, DelimiterKind)>> {
    loop {
        win.compact_and_fill(STREAM_CHUNK_BYTES.max(min_lookahead))?;
        let mut search = win.pos;

        loop {
            // 每次 part 正文的起点都紧跟头部空行的 `\n`，因此任何有效 boundary 都位于 `\n` 之后。
            let nl_start = search.saturating_sub(1);
            let Some(rel_nl) = win.buf[nl_start..].iter().position(|&b| b == b'\n') else {
                break;
            };
            let idx = nl_start + rel_nl + 1;
            if idx >= win.buf.len() {
                break;
            }

            if win.buf[idx..].len() < delimiter.len() {
                if !win.eof {
                    append_captured(capture, captured, &win.buf[win.pos..idx]);
                    win.pos = idx;
                    if win.fill_more()? {
                        search = win.pos;
                        continue;
                    }
                }
                break;
            }

            if win.buf[idx..].starts_with(delimiter) {
                match classify_delimiter_at(&win.buf, idx, delimiter.len(), win.eof) {
                    DelimiterCheck::Match(kind) => {
                        append_captured(capture, captured, &win.buf[win.pos..idx]);
                        return Ok(Some((idx, kind)));
                    }
                    DelimiterCheck::NeedMoreData => {
                        append_captured(capture, captured, &win.buf[win.pos..idx]);
                        win.pos = idx;
                        if win.fill_more()? {
                            search = win.pos;
                            continue;
                        }
                        // fill_more() 首次观测到 EOF：RFC 2046 允许闭合 `--boundary--` 后无 CRLF，
                        // 用更新后的 win.eof 重新判定同一候选。
                        if let DelimiterCheck::Match(kind) =
                            classify_delimiter_at(&win.buf, win.pos, delimiter.len(), win.eof)
                        {
                            return Ok(Some((win.pos, kind)));
                        }
                        return Ok(None);
                    }
                    DelimiterCheck::NotMatch => {}
                }
            }
            search = idx + 1;
            if search >= win.buf.len() {
                break;
            }
        }

        if win.eof {
            return Ok(None);
        }
        // 安全推进消费游标，尾部保留 `delimiter.len() + 4` 字节避免跨块漏匹配。
        let keep = delimiter.len() + 4;
        if win.buf.len() > win.pos + keep {
            let safe_end = win.buf.len() - keep;
            append_captured(capture, captured, &win.buf[win.pos..safe_end]);
            win.pos = safe_end;
        }
    }
}

fn append_captured(capture: bool, captured: &mut Vec<u8>, slice: &[u8]) {
    if !capture || captured.len() >= MAX_CONTROL_VALUE_BYTES + 2 {
        return;
    }
    let remain = (MAX_CONTROL_VALUE_BYTES + 2) - captured.len();
    let take = slice.len().min(remain);
    captured.extend_from_slice(&slice[..take]);
}

/// 严格校验 `buf[idx..]`（已确认以 `--boundary` 开头）之后的 RFC 2046 后缀：
/// - 闭合分隔符：必须紧跟 `--`，其后为可选 LWSP（空格/Tab）+ `\r\n` / `\n` / EOF；
/// - 下一段分隔符：可选 LWSP + `\r\n` / `\n`；
/// - 单个 `-`（例如 `--boundary-extra`）或非空白字符严格判为 `NotMatch`。
fn classify_delimiter_at(
    buf: &[u8],
    idx: usize,
    delimiter_len: usize,
    eof: bool,
) -> DelimiterCheck {
    let after = idx + delimiter_len;
    if after >= buf.len() {
        return if eof {
            DelimiterCheck::NotMatch
        } else {
            DelimiterCheck::NeedMoreData
        };
    }

    // 检查闭合标记 `--`
    if buf[after] == b'-' {
        if after + 1 >= buf.len() {
            return if eof {
                DelimiterCheck::NotMatch
            } else {
                DelimiterCheck::NeedMoreData
            };
        }
        if buf[after + 1] != b'-' {
            // 单个 `-` 后接其他字符（如 `--boundary-2`），绝不是闭合边界！
            return DelimiterCheck::NotMatch;
        }
        let mut cur = after + 2;
        while cur < buf.len() && matches!(buf[cur], b' ' | b'\t') {
            if cur - after > 256 {
                return DelimiterCheck::NotMatch;
            }
            cur += 1;
        }
        if cur >= buf.len() {
            return if eof {
                DelimiterCheck::Match(DelimiterKind::Closing)
            } else {
                DelimiterCheck::NeedMoreData
            };
        }
        if buf[cur] == b'\n' {
            return DelimiterCheck::Match(DelimiterKind::Closing);
        }
        if buf[cur] == b'\r' {
            if cur + 1 >= buf.len() && !eof {
                return DelimiterCheck::NeedMoreData;
            }
            if cur + 1 < buf.len() && buf[cur + 1] == b'\n' {
                return DelimiterCheck::Match(DelimiterKind::Closing);
            }
        }
        return DelimiterCheck::NotMatch;
    }

    // 非闭合分隔符：允许可选 LWSP，随后必须是 `\r\n` 或 `\n`。
    let mut cur = after;
    while cur < buf.len() && matches!(buf[cur], b' ' | b'\t') {
        if cur - after > 256 {
            return DelimiterCheck::NotMatch;
        }
        cur += 1;
    }
    if cur >= buf.len() {
        return if eof {
            DelimiterCheck::NotMatch
        } else {
            DelimiterCheck::NeedMoreData
        };
    }
    if buf[cur] == b'\n' {
        return DelimiterCheck::Match(DelimiterKind::NextPart {
            line_end_after_lf: cur + 1,
        });
    }
    if buf[cur] == b'\r' {
        if cur + 1 >= buf.len() {
            return if eof {
                DelimiterCheck::NotMatch
            } else {
                DelimiterCheck::NeedMoreData
            };
        }
        if buf[cur + 1] == b'\n' {
            return DelimiterCheck::Match(DelimiterKind::NextPart {
                line_end_after_lf: cur + 2,
            });
        }
    }
    DelimiterCheck::NotMatch
}

/// 遵循 HTTP/MIME 引号规则解析 `; key=value` 参数列表。
fn parse_header_params(input: &[u8]) -> Vec<(String, String)> {
    let mut params = Vec::new();
    let mut i = 0usize;
    let len = input.len();
    while i < len {
        // 跳过分隔符与空白
        while i < len && (input[i].is_ascii_whitespace() || input[i] == b';') {
            i += 1;
        }
        if i >= len {
            break;
        }
        let key_start = i;
        while i < len && input[i] != b'=' && input[i] != b';' {
            i += 1;
        }
        let key_bytes = trim_ascii(&input[key_start..i]);
        if i >= len || input[i] == b';' {
            i += 1;
            continue;
        }
        // 跳过 '='
        i += 1;
        while i < len && input[i].is_ascii_whitespace() {
            i += 1;
        }
        let value = if i < len && input[i] == b'"' {
            // 引号值，支持 `\"` / `\\`
            i += 1;
            let mut out = Vec::new();
            while i < len {
                let b = input[i];
                if b == b'\\' && i + 1 < len {
                    out.push(input[i + 1]);
                    i += 2;
                    continue;
                }
                if b == b'"' {
                    i += 1;
                    break;
                }
                out.push(b);
                i += 1;
            }
            // 跳到下一个 `;`
            while i < len && input[i] != b';' {
                i += 1;
            }
            String::from_utf8_lossy(&out).into_owned()
        } else {
            let val_start = i;
            while i < len && input[i] != b';' {
                i += 1;
            }
            String::from_utf8_lossy(trim_ascii(&input[val_start..i])).into_owned()
        };
        if !key_bytes.is_empty() {
            params.push((String::from_utf8_lossy(key_bytes).into_owned(), value));
        }
    }
    params
}

fn is_truthy_form_flag(raw: &str) -> bool {
    matches!(
        raw.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes" | "on"
    )
}

fn trim_ascii(bytes: &[u8]) -> &[u8] {
    let start = bytes
        .iter()
        .position(|byte| !byte.is_ascii_whitespace())
        .unwrap_or(bytes.len());
    let end = bytes
        .iter()
        .rposition(|byte| !byte.is_ascii_whitespace())
        .map_or(start, |position| position + 1);
    &bytes[start..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn collect_spliced(body: &MultipartBody, rewritten_model: Option<&str>) -> Vec<u8> {
        let mut stream = body.splice_stream(rewritten_model).unwrap();
        let mut out = Vec::new();
        while let Some(chunk) = stream.next().await {
            out.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(out.len(), body.content_length(rewritten_model));
        out
    }

    #[test]
    fn parses_quoted_and_unquoted_boundaries_with_whitespace() {
        assert_eq!(
            parse_boundary("multipart/form-data; boundary=----WebKitFormBoundary7MA4YWxk"),
            Some("----WebKitFormBoundary7MA4YWxk".into())
        );
        assert_eq!(
            parse_boundary(r#"multipart/form-data; charset=utf-8; BOUNDARY="abc=123;def""#),
            Some("abc=123;def".into())
        );
        assert_eq!(
            parse_boundary("multipart/form-data;   boundary =  \"quoted-b\"  "),
            Some("quoted-b".into())
        );
        assert_eq!(parse_boundary("multipart/form-data"), None);
    }

    #[tokio::test]
    async fn handles_rfc2046_preamble_and_quoted_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let boundary = "b=1;2";
        let raw = format!(
            "This is an RFC 2046 preamble.\r\nIt spans multiple lines.\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"prompt\"\r\n\r\n\
             draw a cat\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"model\"\r\n\r\n\
             gpt-image-1\r\n\
             --{boundary}--\r\n\
             epilogue ignored"
        );
        let ct = format!("multipart/form-data; boundary=\"{boundary}\"");
        let parsed = read_multipart_body(
            Body::from(raw.clone()),
            Some(&ct),
            1024 * 1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();

        assert!(!parsed.is_spooled());
        assert_eq!(parsed.summary.model.as_deref(), Some("gpt-image-1"));
        assert!(!parsed.summary.streaming);
        assert_eq!(parsed.summary.model_value_spans.len(), 1);
        assert_eq!(
            parsed.summary.non_file_text_bytes,
            "draw a cat".len() + "gpt-image-1".len()
        );

        let rewritten = collect_spliced(&parsed, Some("upstream-img-v2")).await;
        let rewritten_str = String::from_utf8(rewritten).unwrap();
        assert!(rewritten_str.contains("upstream-img-v2"));
        assert!(!rewritten_str.contains("gpt-image-1"));
        assert!(rewritten_str.starts_with("This is an RFC 2046 preamble."));
    }

    #[tokio::test]
    async fn rewrites_all_duplicate_model_parts_and_ignores_filename_model_parts() {
        let dir = tempfile::tempdir().unwrap();
        let boundary = "dupbound";
        let raw = format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"model\"; filename=\"model.bin\"\r\n\
             Content-Type: application/octet-stream\r\n\r\n\
             BINARY-FILE-CONTENT-NOT-MODEL\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"model\"\r\n\r\n\
             logical-v1\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"stream\"; filename*=\"utf-8''stream.txt\"\r\n\r\n\
             true\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"model\"\r\n\r\n\
             logical-v1-dup\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"response_format\"\r\n\r\n\
             srt\r\n\
             --{boundary}--\r\n"
        );
        let ct = format!("multipart/form-data; boundary={boundary}");
        let parsed = read_multipart_body(
            Body::from(raw),
            Some(&ct),
            1024 * 1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();

        assert_eq!(parsed.summary.model.as_deref(), Some("logical-v1"));
        assert!(
            !parsed.summary.streaming,
            "带 filename*= 的 stream 文件 part 绝不能被当作流式开关"
        );
        assert_eq!(parsed.summary.response_format.as_deref(), Some("srt"));
        assert_eq!(parsed.summary.model_value_spans.len(), 2);
        assert_eq!(
            parsed.summary.non_file_text_bytes,
            "logical-v1".len() + "logical-v1-dup".len() + "srt".len()
        );

        let rewritten = collect_spliced(&parsed, Some("real-upstream")).await;
        let text = String::from_utf8(rewritten).unwrap();
        assert!(text.contains("BINARY-FILE-CONTENT-NOT-MODEL"));
        assert!(!text.contains("logical-v1"));
        assert_eq!(text.matches("real-upstream").count(), 2);
    }

    #[test]
    fn single_dash_suffix_is_not_treated_as_closing_boundary() {
        let boundary = "abc";
        let raw = format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"prompt\"\r\n\r\n\
             hello\r\n--{boundary}-not-closing\r\nworld\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"model\"\r\n\r\n\
             sora-2\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"stream\"\r\n\r\n\
             true\r\n\
             --{boundary}--\r\n"
        );
        let ct = format!("multipart/form-data; boundary={boundary}");
        let summary = scan_multipart_slice(raw.as_bytes(), Some(&ct));
        assert_eq!(summary.model.as_deref(), Some("sora-2"));
        assert!(summary.streaming);
        assert_eq!(summary.model_value_spans.len(), 1);
    }

    #[tokio::test]
    async fn missing_model_succeeds_for_files_and_variations() {
        let dir = tempfile::tempdir().unwrap();
        let boundary = "filebound";
        let raw = format!(
            "--{boundary}\r\n\
             Content-Disposition: form-data; name=\"purpose\"\r\n\r\n\
             batch\r\n\
             --{boundary}\r\n\
             Content-Disposition: form-data; name=\"file\"; filename=\"input.jsonl\"\r\n\r\n\
             {{\"custom_id\":\"1\"}}\r\n\
             --{boundary}--\r\n"
        );
        let ct = format!("multipart/form-data; boundary={boundary}");
        let parsed = read_multipart_body(
            Body::from(raw.clone()),
            Some(&ct),
            1024 * 1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();

        assert_eq!(parsed.summary.model, None);
        assert!(parsed.summary.model_value_spans.is_empty());
        assert_eq!(parsed.summary.non_file_text_bytes, "batch".len());

        let pass = collect_spliced(&parsed, None).await;
        assert_eq!(pass, raw.as_bytes());
    }

    #[tokio::test]
    async fn spools_over_8_mib_to_tempfile_and_splices_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let boundary = "bigvideoboundary999";
        let payload_len = IN_MEMORY_MULTIPART_LIMIT + 512 * 1024; // 8.5 MiB
        let mut raw = Vec::with_capacity(payload_len + 1024);
        raw.extend_from_slice(
            format!(
                "--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"model\"\r\n\r\n\
                 veo-logical\r\n\
                 --{boundary}\r\n\
                 Content-Disposition: form-data; name=\"input_reference\"; filename=\"clip.mp4\"\r\n\
                 Content-Type: video/mp4\r\n\r\n"
            )
            .as_bytes(),
        );
        // 写入含换行符的伪视频字节，覆盖跨 64 KiB 块与前导 `\n` 扫描逻辑。
        let pattern = b"0123456789\n--bigvideoboundary999-fake\nABCDEFGH";
        while raw.len() < payload_len {
            raw.extend_from_slice(pattern);
        }
        raw.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"stream\"\r\n\r\n\
                 true\r\n\
                 --{boundary}\r\n\
                 Content-Disposition: form-data; name=\"model\"\r\n\r\n\
                 veo-logical\r\n\
                 --{boundary}--\r\n"
            )
            .as_bytes(),
        );

        let ct = format!("multipart/form-data; boundary={boundary}");
        let parsed = read_multipart_body(
            Body::from(raw.clone()),
            Some(&ct),
            16 * 1024 * 1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();

        assert!(parsed.is_spooled(), ">8 MiB 请求必须落盘到临时文件");
        assert_eq!(parsed.summary.model.as_deref(), Some("veo-logical"));
        assert!(parsed.summary.streaming);
        assert_eq!(parsed.summary.model_value_spans.len(), 2);
        assert_eq!(
            parsed.summary.non_file_text_bytes,
            "veo-logical".len() * 2 + "true".len()
        );

        // 第一次改写（模拟尝试目标 A）
        let out_a = collect_spliced(&parsed, Some("upstream-a-video")).await;
        let expected_a = String::from_utf8_lossy(&raw)
            .replace("\r\n\r\nveo-logical\r\n", "\r\n\r\nupstream-a-video\r\n");
        assert_eq!(out_a, expected_a.as_bytes());

        // 第二次改写（模拟重试目标 B，验证临时文件可重复打开且流独立）
        let out_b = collect_spliced(&parsed, Some("u-b")).await;
        let expected_b =
            String::from_utf8_lossy(&raw).replace("\r\n\r\nveo-logical\r\n", "\r\n\r\nu-b\r\n");
        assert_eq!(out_b, expected_b.as_bytes());

        // 验证 to_reqwest_body 能正常构造。
        let _req_body = parsed.to_reqwest_body(Some("upstream-a-video")).unwrap();
    }

    #[test]
    fn fallback_boundary_without_header_works() {
        let raw = "--fallback123\r\n\
                   Content-Disposition: form-data; name=\"model\"\r\n\r\n\
                   whisper-1\r\n\
                   --fallback123--\r\n";
        let summary = scan_multipart_slice(raw.as_bytes(), None);
        assert_eq!(summary.model.as_deref(), Some("whisper-1"));
        assert_eq!(summary.model_value_spans.len(), 1);
    }

    #[tokio::test]
    async fn rejects_unsafe_model_replacement() {
        let dir = tempfile::tempdir().unwrap();
        let raw = "--b\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nm\r\n--b--\r\n";
        let parsed = read_multipart_body(
            Body::from(raw),
            Some("multipart/form-data; boundary=b"),
            1024,
            Protocol::OpenAiChat,
            dir.path(),
        )
        .await
        .unwrap();
        assert!(parsed.to_reqwest_body(Some("bad\r\nmodel")).is_err());
        assert!(parsed.to_reqwest_body(Some("")).is_err());
    }

    #[test]
    fn closing_delimiter_without_trailing_crlf_after_large_part_is_accepted_and_truncated_rejected()
    {
        let boundary = "eof-boundary";
        let big_file = vec![b'X'; 70 * 1024];
        let mut valid = Vec::new();
        valid.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.bin\"\r\n\r\n"
            )
            .as_bytes(),
        );
        valid.extend_from_slice(&big_file);
        valid.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\nsora-2\r\n--{boundary}--"
            )
            .as_bytes(),
        );
        let summary = scan_multipart_slice(
            &valid,
            Some(&format!("multipart/form-data; boundary={boundary}")),
        );
        assert_eq!(summary.model.as_deref(), Some("sora-2"));
        assert_eq!(summary.model_value_spans.len(), 1);

        // 真正截断的分隔符（缺少第二个 `-`）或仅带孤立 `\r` 缺 `\n` 都必须判为不完整。
        let truncated = &valid[..valid.len() - 1];
        let bad_summary = scan_multipart_slice(
            truncated,
            Some(&format!("multipart/form-data; boundary={boundary}")),
        );
        assert_eq!(bad_summary.model, None);

        let mut trailing_cr = valid.clone();
        trailing_cr.push(b'\r');
        let cr_summary = scan_multipart_slice(
            &trailing_cr,
            Some(&format!("multipart/form-data; boundary={boundary}")),
        );
        assert_eq!(cr_summary.model, None);
    }
}
