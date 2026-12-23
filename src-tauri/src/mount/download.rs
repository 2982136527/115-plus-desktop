//! GET / HEAD：从 115 CDN 直链流式读取文件。
//!
//! 直链由 [`CloudBackend::download_url`] 提供（生产环境经前端桥接），这里负责：
//! - 透传 `Range`（dav-server 会把客户端的 Range 转成 `seek` + 连续读取）
//! - 流式转发，不在内存里缓存整个文件
//! - 直链过期（403 / 416 / 连接错误）时刷新一次并重试

use std::collections::HashMap;
use std::io::SeekFrom;
use std::sync::{Arc, Mutex};

use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;

use bytes::Bytes;
use dav_server::fs::{DavFile, FsError, FsFuture, FsResult};
use futures_util::{StreamExt, stream::BoxStream};
use reqwest::StatusCode;
use reqwest::header::{CONTENT_RANGE, HeaderValue, RANGE, USER_AGENT};
use tauri::{AppHandle, Manager};

use super::backend::{BackendError, CloudBackend, CloudItem, DownloadTarget};
use super::fs::CloudMeta;
use crate::proxy::{ProxyDecision, ProxyFeature, ProxyState};

/// CDN 直链缓存有效期：与下载引擎保持一致，20 分钟。
const URL_TTL: Duration = Duration::from_secs(20 * 60);
/// 读取缓冲区大小，与 dav-server 的 READ_BUF_SIZE 对齐。
pub const READ_CHUNK: usize = 16 * 1024;
const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
    (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";

/// 把后端错误映射成 WebDAV 文件系统错误。
pub fn map_backend_error(error: BackendError) -> FsError {
    match error {
        BackendError::NotFound(_) => FsError::NotFound,
        BackendError::Exists(_) => FsError::Exists,
        BackendError::Message(msg) => {
            log::warn!("[挂载] 后端调用失败：{}", msg);
            FsError::GeneralFailure
        }
    }
}

/// 直链缓存：同一 pick_code 在 TTL 内复用，避免每次 GET 都请求 115。
///
/// 直链和它的绑定 UA 一起缓存，保证请求 CDN 时两者始终配套。
#[derive(Clone, Default)]
pub struct UrlCache {
    inner: Arc<Mutex<HashMap<String, (DownloadTarget, Instant)>>>,
}

impl UrlCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, pick_code: &str) -> Option<DownloadTarget> {
        let cache = self.inner.lock().ok()?;
        let (target, at) = cache.get(pick_code)?;
        if at.elapsed() < URL_TTL {
            Some(target.clone())
        } else {
            None
        }
    }

    pub fn put(&self, pick_code: &str, target: DownloadTarget) {
        if let Ok(mut cache) = self.inner.lock() {
            cache.insert(pick_code.to_string(), (target, Instant::now()));
        }
    }

    pub fn invalidate(&self, pick_code: &str) {
        if let Ok(mut cache) = self.inner.lock() {
            cache.remove(pick_code);
        }
    }
}

/// 按统一代理设置构建下载用的 HTTP 客户端。
pub fn build_http_client(app: &AppHandle) -> reqwest::Client {
    let decision = app
        .try_state::<Arc<ProxyState>>()
        .map(|state| state.resolve(ProxyFeature::Download))
        .unwrap_or(ProxyDecision::System);
    log::debug!("[挂载] 下载代理：{}", decision.describe());

    let builder = match decision {
        ProxyDecision::Explicit { url } => match reqwest::Proxy::all(url) {
            Ok(proxy) => reqwest::Client::builder().proxy(proxy),
            Err(err) => {
                log::warn!("[挂载] 解析下载代理失败，回退直连：{}", err);
                reqwest::Client::builder()
            }
        },
        ProxyDecision::System => reqwest::Client::builder(),
        ProxyDecision::Direct => reqwest::Client::builder().no_proxy(),
    };

    builder
        .connect_timeout(Duration::from_secs(20))
        .build()
        .unwrap_or_else(|err| {
            log::warn!("[挂载] 创建下载客户端失败，使用默认客户端：{}", err);
            reqwest::Client::new()
        })
}

type ByteStream = BoxStream<'static, reqwest::Result<Bytes>>;

/// 只读文件句柄：按需从直链拉流。
pub struct ReadFile {
    backend: Arc<dyn CloudBackend>,
    item: CloudItem,
    client: reqwest::Client,
    urls: UrlCache,
    pos: u64,
    /// dav-server 要求 DavFile: Sync，而 reqwest 的字节流不是 Sync，这里用异步锁包一层。
    stream: AsyncMutex<Option<ByteStream>>,
    /// 服务端返回了完整内容（客户端 Range 被忽略）时需要跳过的字节数。
    skip: u64,
    /// 本次打开是否已经刷新过直链。
    refreshed: bool,
}

impl std::fmt::Debug for ReadFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadFile")
            .field("name", &self.item.name)
            .field("pos", &self.pos)
            .field("len", &self.item.size)
            .finish()
    }
}

impl ReadFile {
    pub fn new(
        backend: Arc<dyn CloudBackend>,
        item: CloudItem,
        client: reqwest::Client,
        urls: UrlCache,
    ) -> Self {
        Self {
            backend,
            item,
            client,
            urls,
            pos: 0,
            stream: AsyncMutex::new(None),
            skip: 0,
            refreshed: false,
        }
    }

    async fn resolve_url(&mut self) -> Result<DownloadTarget, FsError> {
        if let Some(target) = self.urls.get(&self.item.pick_code) {
            return Ok(target);
        }
        let target = self
            .backend
            .download_url(&self.item.pick_code)
            .await
            .map_err(map_backend_error)?;
        self.urls.put(&self.item.pick_code, target.clone());
        Ok(target)
    }

    /// 建立（或重建）从当前 `pos` 开始的字节流。
    async fn start_stream(&mut self) -> FsResult<()> {
        loop {
            let target = self.resolve_url().await?;
            // 115 的直链与申请时的 UA 绑定，必须用后端返回的 UA 请求 CDN。
            let user_agent = if target.user_agent.trim().is_empty() {
                BROWSER_UA
            } else {
                target.user_agent.as_str()
            };
            let range = HeaderValue::from_str(&format!("bytes={}-", self.pos));
            let mut request = self.client.get(&target.url).header(USER_AGENT, user_agent);
            if let Ok(range) = range {
                request = request.header(RANGE, range);
            }

            match request.send().await {
                Ok(response) => {
                    let status = response.status();
                    if status == StatusCode::PARTIAL_CONTENT {
                        self.skip = 0;
                        *self.stream.lock().await = Some(response.bytes_stream().boxed());
                        return Ok(());
                    }
                    if status.is_success() {
                        // 服务端忽略了 Range，返回了完整内容，需要自行跳过前缀。
                        self.skip = self.pos;
                        *self.stream.lock().await = Some(response.bytes_stream().boxed());
                        return Ok(());
                    }
                    if status == StatusCode::RANGE_NOT_SATISFIABLE {
                        // 已经读到文件末尾之后，按空流处理。
                        *self.stream.lock().await = Some(futures_util::stream::empty().boxed());
                        return Ok(());
                    }
                    log::warn!(
                        "[挂载] 直链请求失败 name={} status={} content_range={:?}",
                        self.item.name,
                        status,
                        response.headers().get(CONTENT_RANGE)
                    );
                }
                Err(err) => {
                    log::warn!("[挂载] 直链连接失败 name={}: {}", self.item.name, err);
                }
            }

            // 直链可能已过期：刷新一次后重试。
            if self.refreshed {
                return Err(FsError::GeneralFailure);
            }
            self.refreshed = true;
            self.urls.invalidate(&self.item.pick_code);
        }
    }

    async fn pull(&mut self) -> FsResult<Option<Bytes>> {
        loop {
            if self.stream.lock().await.is_none() {
                self.start_stream().await?;
            }

            let mut slot = self.stream.lock().await;
            let Some(stream) = slot.as_mut() else {
                return Ok(None);
            };

            match stream.next().await {
                Some(Ok(mut chunk)) => {
                    if self.skip > 0 {
                        let skip = self.skip.min(chunk.len() as u64);
                        chunk = chunk.slice(skip as usize..);
                        self.skip -= skip;
                        if chunk.is_empty() {
                            continue;
                        }
                    }
                    return Ok(Some(chunk));
                }
                Some(Err(err)) => {
                    // 流中断：丢弃当前流，刷新直链后从当前 pos 重试一次。
                    *slot = None;
                    drop(slot);
                    log::warn!("[挂载] 读取流中断 name={}: {}", self.item.name, err);
                    if self.refreshed {
                        return Err(FsError::GeneralFailure);
                    }
                    self.refreshed = true;
                    self.urls.invalidate(&self.item.pick_code);
                }
                None => {
                    *slot = None;
                    return Ok(None);
                }
            }
        }
    }
}

impl DavFile for ReadFile {
    fn metadata(&'_ mut self) -> FsFuture<'_, Box<dyn dav_server::fs::DavMetaData>> {
        Box::pin(async move {
            Ok(Box::new(CloudMeta::from(&self.item)) as Box<dyn dav_server::fs::DavMetaData>)
        })
    }

    fn write_buf(&'_ mut self, _buf: Box<dyn bytes::Buf + Send>) -> FsFuture<'_, ()> {
        Box::pin(async { Err(FsError::Forbidden) })
    }

    fn write_bytes(&'_ mut self, _buf: Bytes) -> FsFuture<'_, ()> {
        Box::pin(async { Err(FsError::Forbidden) })
    }

    fn read_bytes(&'_ mut self, count: usize) -> FsFuture<'_, Bytes> {
        Box::pin(async move {
            let remaining = self.item.size.saturating_sub(self.pos);
            let want = (count as u64).min(remaining);
            if want == 0 {
                return Ok(Bytes::new());
            }

            let mut out: Vec<u8> = Vec::with_capacity(want as usize);
            while (out.len() as u64) < want {
                match self.pull().await {
                    Ok(Some(chunk)) => {
                        let needed = (want - out.len() as u64) as usize;
                        if chunk.len() <= needed {
                            out.extend_from_slice(&chunk);
                        } else {
                            out.extend_from_slice(&chunk[..needed]);
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        // 已经读到部分数据时先返回，下次读取从新的位置继续。
                        if out.is_empty() {
                            return Err(err);
                        }
                        break;
                    }
                }
            }

            self.pos += out.len() as u64;
            Ok(Bytes::from(out))
        })
    }

    fn seek(&'_ mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        Box::pin(async move {
            let len = self.item.size;
            let target: i128 = match pos {
                SeekFrom::Start(offset) => offset as i128,
                SeekFrom::End(offset) => len as i128 + offset as i128,
                SeekFrom::Current(offset) => self.pos as i128 + offset as i128,
            };
            if target < 0 {
                return Err(FsError::GeneralFailure);
            }
            let target = target as u64;
            if target != self.pos {
                self.pos = target;
                *self.stream.lock().await = None;
                self.skip = 0;
            }
            Ok(self.pos)
        })
    }

    fn flush(&'_ mut self) -> FsFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}
