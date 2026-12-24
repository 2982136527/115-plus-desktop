//! 把 115 目录树映射成可复用的文件系统操作层。
//!
//! 这里既实现 `dav-server` 的 [`DavFileSystem`]（WebDAV 适配器），也对外暴露一组
//! 按路径段操作的异步方法，供 FUSE 适配器（`fuse.rs`）复用同一套路径解析与缓存。
//!
//! 路径 → cid 的解析依赖目录列表缓存，MKCOL / PUT / DELETE / MOVE / COPY 之后主动失效。
//!
//! 字段映射：`fn` 名称、`fs` 大小、`fc == "0"` 文件夹、`fid` id、`pc` pick_code、
//! `uet` 修改时间（unix 秒）。这些字段由前端桥接归一化成 [`CloudItem`]。

use std::collections::HashMap;
use std::path::Component;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use dav_server::davpath::DavPath;
use dav_server::fs::{
    DavDirEntry, DavFile, DavFileSystem, DavMetaData, FsError, FsFuture, FsResult, FsStream,
    OpenOptions, ReadDirMeta,
};
use futures_util::StreamExt;

use super::backend::{BackendError, CloudBackend, CloudItem, ROOT_CID};
use super::download::{ReadFile, UrlCache, map_backend_error};
use super::upload::WriteFile;

/// 目录列表缓存有效期。写操作会主动失效，所以这个 TTL 只影响外部客户端的改动可见性。
/// 115 的访问频率限制较严，放宽到 60s 避免文件管理器一次刷新触发多次 fileList。
const DIR_TTL: Duration = Duration::from_secs(60);
/// 路径 → cid 缓存有效期。
const PATH_TTL: Duration = Duration::from_secs(10 * 60);
/// 命中 115 访问频率限制（770004）时的退避重试间隔。
const RATE_LIMIT_BACKOFF: [Duration; 3] = [
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];
/// 115 访问频率限制的错误特征。
const RATE_LIMIT_MARKERS: [&str; 2] = ["770004", "已达到当前访问上限"];

/// 115 文件 / 文件夹的元数据。
#[derive(Debug, Clone)]
pub struct CloudMeta {
    len: u64,
    is_dir: bool,
    modified: u64,
}

impl CloudMeta {
    pub fn new(len: u64, is_dir: bool, modified: u64) -> Self {
        Self {
            len,
            is_dir,
            modified,
        }
    }
}

impl From<&CloudItem> for CloudMeta {
    fn from(item: &CloudItem) -> Self {
        Self {
            len: if item.is_dir { 0 } else { item.size },
            is_dir: item.is_dir,
            modified: item.modified,
        }
    }
}

impl DavMetaData for CloudMeta {
    fn len(&self) -> u64 {
        self.len
    }

    fn modified(&self) -> FsResult<SystemTime> {
        Ok(UNIX_EPOCH + Duration::from_secs(self.modified))
    }

    fn created(&self) -> FsResult<SystemTime> {
        Ok(UNIX_EPOCH + Duration::from_secs(self.modified))
    }

    fn is_dir(&self) -> bool {
        self.is_dir
    }

    fn is_symlink(&self) -> bool {
        false
    }
}

/// 目录项。
#[derive(Debug, Clone)]
struct CloudDirEntry {
    item: CloudItem,
}

impl DavDirEntry for CloudDirEntry {
    fn name(&self) -> Vec<u8> {
        self.item.name.as_bytes().to_vec()
    }

    fn metadata(&'_ self) -> FsFuture<'_, Box<dyn DavMetaData>> {
        let meta = CloudMeta::from(&self.item);
        Box::pin(async move { Ok(Box::new(meta) as Box<dyn DavMetaData>) })
    }
}

struct CachedDir {
    items: Arc<Vec<CloudItem>>,
    /// name → item 映射，供 lookup / getattr 直接命中缓存。
    by_name: HashMap<String, CloudItem>,
    at: Instant,
}

fn is_rate_limited(error: &BackendError) -> bool {
    match error {
        BackendError::Message(msg) => RATE_LIMIT_MARKERS.iter().any(|marker| msg.contains(marker)),
        _ => false,
    }
}

fn invalidate_caches(
    cache: &Mutex<HashMap<String, CachedDir>>,
    paths: &Mutex<HashMap<Vec<String>, (String, Instant)>>,
    cid: &str,
) {
    if let Ok(mut cache) = cache.lock() {
        cache.remove(cid);
    }
    if let Ok(mut paths) = paths.lock() {
        let roots: Vec<Vec<String>> = paths
            .iter()
            .filter(|(_, (value, _))| value == cid)
            .map(|(path, _)| path.clone())
            .collect();
        paths.retain(|path, (value, _)| {
            value != cid && !roots.iter().any(|root| path.starts_with(root))
        });
    }
}

/// 以目录列表缓存失效回调的形式，把缓存句柄交给写操作。
pub type Invalidator = Arc<dyn Fn(&str) + Send + Sync>;

/// WebDAV / FUSE 共用的云端文件系统。
#[derive(Clone)]
pub struct CloudFs {
    backend: Arc<dyn CloudBackend>,
    root_cid: Arc<String>,
    client: reqwest::Client,
    urls: UrlCache,
    cache: Arc<Mutex<HashMap<String, CachedDir>>>,
    /// 路径段 → 目录 cid 缓存，减少逐段解析时的重复 list。
    paths: Arc<Mutex<HashMap<Vec<String>, (String, Instant)>>>,
    /// 同一 cid 的并发 list 合并成一次（single-flight）。
    flights: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    dir_ttl: Duration,
    path_ttl: Duration,
    retry_backoff: Arc<Vec<Duration>>,
}

impl CloudFs {
    pub fn new(backend: Arc<dyn CloudBackend>, root_cid: String, client: reqwest::Client) -> Self {
        Self {
            backend,
            root_cid: Arc::new(if root_cid.trim().is_empty() {
                ROOT_CID.to_string()
            } else {
                root_cid
            }),
            client,
            urls: UrlCache::new(),
            cache: Arc::new(Mutex::new(HashMap::new())),
            paths: Arc::new(Mutex::new(HashMap::new())),
            flights: Arc::new(Mutex::new(HashMap::new())),
            dir_ttl: DIR_TTL,
            path_ttl: PATH_TTL,
            retry_backoff: Arc::new(RATE_LIMIT_BACKOFF.to_vec()),
        }
    }

    /// 调整目录缓存有效期（测试用）。
    pub fn with_cache_ttl(mut self, ttl: Duration) -> Self {
        self.dir_ttl = ttl;
        self
    }

    /// 调整 770004 重试退避间隔（测试用）。
    pub fn with_retry_backoff(mut self, backoff: Vec<Duration>) -> Self {
        self.retry_backoff = Arc::new(backoff);
        self
    }

    pub fn backend_ref(&self) -> Arc<dyn CloudBackend> {
        self.backend.clone()
    }

    pub fn http_client(&self) -> reqwest::Client {
        self.client.clone()
    }

    pub fn url_cache(&self) -> UrlCache {
        self.urls.clone()
    }

    /// 目录缓存失效回调（FUSE 写入完成后需要主动清缓存）。
    pub fn invalidator(&self) -> Invalidator {
        let cache = self.cache.clone();
        let paths = self.paths.clone();
        Arc::new(move |cid: &str| invalidate_caches(&cache, &paths, cid))
    }

    /// 把 DavPath 拆成未编码的路径段。
    fn segments(path: &DavPath) -> Vec<String> {
        Self::segments_of(&path.as_pathbuf())
    }

    /// 把本地路径拆成路径段（FUSE 用）。
    pub fn segments_of(path: &std::path::Path) -> Vec<String> {
        path.components()
            .filter_map(|component| match component {
                Component::Normal(part) => Some(part.to_string_lossy().to_string()),
                _ => None,
            })
            .collect()
    }

    fn fresh_items(&self, cid: &str) -> Option<Arc<Vec<CloudItem>>> {
        let cache = self.cache.lock().ok()?;
        let entry = cache.get(cid)?;
        if entry.at.elapsed() < self.dir_ttl {
            Some(entry.items.clone())
        } else {
            None
        }
    }

    fn stale_items(&self, cid: &str) -> Option<Arc<Vec<CloudItem>>> {
        self.cache
            .lock()
            .ok()?
            .get(cid)
            .map(|entry| entry.items.clone())
    }

    fn find_child_cached(&self, parent_cid: &str, name: &str) -> Option<CloudItem> {
        let cache = self.cache.lock().ok()?;
        let entry = cache.get(parent_cid)?;
        if entry.at.elapsed() < self.dir_ttl {
            entry.by_name.get(name).cloned()
        } else {
            None
        }
    }

    fn store_dir(&self, cid: &str, items: &Arc<Vec<CloudItem>>) {
        let by_name = items
            .iter()
            .map(|item| (item.name.clone(), item.clone()))
            .collect();
        if let Ok(mut cache) = self.cache.lock() {
            cache.insert(
                cid.to_string(),
                CachedDir {
                    items: items.clone(),
                    by_name,
                    at: Instant::now(),
                },
            );
        }
    }

    fn flight(&self, cid: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut flights = self.flights.lock().unwrap_or_else(|err| err.into_inner());
        flights
            .entry(cid.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// 拉取目录并在 770004 时按约定退避重试。
    async fn fetch_dir(&self, cid: &str) -> Result<Arc<Vec<CloudItem>>, BackendError> {
        let backoff = self.retry_backoff.clone();
        let mut attempt = 0usize;
        loop {
            match self.backend.list(cid).await {
                Ok(items) => return Ok(Arc::new(items)),
                Err(err) if attempt < backoff.len() && is_rate_limited(&err) => {
                    let delay = backoff[attempt];
                    attempt += 1;
                    log::warn!(
                        "[挂载] 目录 cid={} 触发 115 访问频率限制，{}ms 后第 {} 次重试：{}",
                        cid,
                        delay.as_millis(),
                        attempt,
                        err
                    );
                    tokio::time::sleep(delay).await;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn list_dir(&self, cid: &str) -> FsResult<Arc<Vec<CloudItem>>> {
        if let Some(items) = self.fresh_items(cid) {
            return Ok(items);
        }

        // single-flight：同一 cid 的并发请求只让第一个去拉，其余等待后命中缓存。
        let flight = self.flight(cid);
        let guard = flight.lock().await;
        let result = async {
            if let Some(items) = self.fresh_items(cid) {
                return Ok(items);
            }
            let stale = self.stale_items(cid);
            match self.fetch_dir(cid).await {
                Ok(items) => {
                    self.store_dir(cid, &items);
                    Ok(items)
                }
                Err(err) => {
                    if !matches!(err, BackendError::NotFound(_))
                        && let Some(stale) = stale
                    {
                        log::warn!("[挂载] 目录 cid={} 刷新失败，回退旧缓存：{}", cid, err);
                        return Ok(stale);
                    }
                    Err(match err {
                        BackendError::NotFound(msg) => {
                            log::debug!("[挂载] 目录不存在 cid={} ({})", cid, msg);
                            FsError::NotFound
                        }
                        other => map_backend_error(other),
                    })
                }
            }
        }
        .await;
        drop(guard);
        if let Ok(mut flights) = self.flights.lock()
            && flights
                .get(cid)
                .is_some_and(|existing| Arc::ptr_eq(existing, &flight))
        {
            flights.remove(cid);
        }
        result
    }

    fn invalidate(&self, cid: &str) {
        invalidate_caches(&self.cache, &self.paths, cid);
    }

    fn cached_path(&self, segments: &[String]) -> Option<String> {
        let paths = self.paths.lock().ok()?;
        let (cid, at) = paths.get(segments)?;
        if at.elapsed() < self.path_ttl {
            Some(cid.clone())
        } else {
            None
        }
    }

    fn cache_path(&self, segments: Vec<String>, cid: String) {
        if let Ok(mut paths) = self.paths.lock() {
            paths.insert(segments, (cid, Instant::now()));
        }
    }

    /// 逐段解析出目录 cid，命中路径缓存时跳过逐段 list。
    async fn resolve_dir(&self, segments: &[String]) -> FsResult<String> {
        let mut cid = self.root_cid.as_ref().clone();
        for depth in 1..=segments.len() {
            let prefix = &segments[..depth];
            if let Some(cached) = self.cached_path(prefix) {
                cid = cached;
                continue;
            }
            let items = self.list_dir(&cid).await?;
            let found = items
                .iter()
                .find(|item| item.name == segments[depth - 1])
                .ok_or(FsError::NotFound)?;
            if !found.is_dir {
                return Err(FsError::Forbidden);
            }
            cid = found.id.clone();
            self.cache_path(prefix.to_vec(), cid.clone());
        }
        Ok(cid)
    }

    async fn find_child(&self, parent_cid: &str, name: &str) -> FsResult<Option<CloudItem>> {
        if let Some(item) = self.find_child_cached(parent_cid, name) {
            return Ok(Some(item));
        }
        let items = self.list_dir(parent_cid).await?;
        Ok(items.iter().find(|item| item.name == name).cloned())
    }

    /// 解析出目标条目的父目录 cid 与条目本身。
    async fn lookup(&self, path: &DavPath) -> FsResult<(String, CloudItem)> {
        let segments = Self::segments(path);
        let Some((name, parents)) = segments.split_last() else {
            return Err(FsError::Forbidden);
        };
        let parent_cid = self.resolve_dir(parents).await?;
        let item = self
            .find_child(&parent_cid, name)
            .await?
            .ok_or(FsError::NotFound)?;
        Ok((parent_cid, item))
    }

    /// 从 write 路径解析出父目录 cid 与文件名。
    async fn write_target(&self, path: &DavPath) -> FsResult<(String, String)> {
        let segments = Self::segments(path);
        Self::write_target_segments(self, &segments).await
    }

    async fn write_target_segments(&self, segments: &[String]) -> FsResult<(String, String)> {
        let Some((name, parents)) = segments.split_last() else {
            return Err(FsError::Forbidden);
        };
        if name.is_empty() {
            return Err(FsError::Forbidden);
        }
        let parent_cid = self.resolve_dir(parents).await?;
        Ok((parent_cid, name.clone()))
    }

    // ---- 供 FUSE 适配器复用的按路径段操作 ----

    /// 解析父目录 cid（FUSE 写句柄需要）。
    pub async fn resolve_parent_cid(&self, segments: &[String]) -> FsResult<String> {
        self.resolve_dir(segments).await
    }

    /// 列出目录内容。
    pub async fn list_segments(&self, segments: &[String]) -> FsResult<Arc<Vec<CloudItem>>> {
        let cid = self.resolve_dir(segments).await?;
        self.list_dir(&cid).await
    }

    /// 查找单个条目，不存在时返回 `None`。
    pub async fn lookup_item(&self, segments: &[String]) -> FsResult<Option<CloudItem>> {
        let Some((name, parents)) = segments.split_last() else {
            return Ok(None);
        };
        let parent_cid = match self.resolve_dir(parents).await {
            Ok(cid) => cid,
            Err(FsError::NotFound) => return Ok(None),
            Err(err) => return Err(err),
        };
        self.find_child(&parent_cid, name).await
    }

    /// 在指定父目录下新建文件夹。
    pub async fn create_dir_at(&self, parent: &[String], name: &str) -> FsResult<()> {
        let parent_cid = self.resolve_dir(parent).await?;
        if self.find_child(&parent_cid, name).await?.is_some() {
            return Err(FsError::Exists);
        }
        self.backend
            .mkdir(&parent_cid, name)
            .await
            .map_err(map_backend_error)?;
        self.invalidate(&parent_cid);
        Ok(())
    }

    /// 删除条目。
    pub async fn delete_at(&self, segments: &[String], expect_dir: bool) -> FsResult<()> {
        let (parent_cid, item) = self.lookup_segments(segments).await?;
        if item.is_dir != expect_dir {
            return Err(FsError::Forbidden);
        }
        self.backend
            .delete(vec![item.id.clone()])
            .await
            .map_err(map_backend_error)?;
        self.invalidate(&parent_cid);
        self.invalidate(&item.id);
        Ok(())
    }

    async fn lookup_segments(&self, segments: &[String]) -> FsResult<(String, CloudItem)> {
        let Some((name, parents)) = segments.split_last() else {
            return Err(FsError::Forbidden);
        };
        let parent_cid = self.resolve_dir(parents).await?;
        let item = self
            .find_child(&parent_cid, name)
            .await?
            .ok_or(FsError::NotFound)?;
        Ok((parent_cid, item))
    }

    /// 重命名 / 移动条目（目标同名文件会被覆盖）。
    pub async fn rename_at(&self, from: &[String], to: &[String]) -> FsResult<()> {
        let (from_parent, item) = self.lookup_segments(from).await?;
        let (to_parent, to_name) = self.write_target_segments(to).await?;

        if from_parent == to_parent && item.name == to_name {
            return Ok(());
        }

        if let Some(dest) = self.find_child(&to_parent, &to_name).await?
            && dest.id != item.id
        {
            if dest.is_dir {
                return Err(FsError::Exists);
            }
            self.backend
                .delete(vec![dest.id])
                .await
                .map_err(map_backend_error)?;
            self.invalidate(&to_parent);
        }

        if from_parent != to_parent {
            self.backend
                .move_to(vec![item.id.clone()], &to_parent)
                .await
                .map_err(map_backend_error)?;
            self.invalidate(&from_parent);
        }
        if item.name != to_name {
            self.backend
                .rename(&item.id, &to_name)
                .await
                .map_err(map_backend_error)?;
        }
        self.invalidate(&to_parent);
        self.invalidate(&item.id);
        Ok(())
    }

    /// 复制条目（目标同名文件会被覆盖）。
    pub async fn copy_at(&self, from: &[String], to: &[String]) -> FsResult<()> {
        let (_, item) = self.lookup_segments(from).await?;
        let (to_parent, to_name) = self.write_target_segments(to).await?;

        if let Some(dest) = self.find_child(&to_parent, &to_name).await?
            && dest.id != item.id
        {
            if dest.is_dir {
                return Err(FsError::Exists);
            }
            self.backend
                .delete(vec![dest.id])
                .await
                .map_err(map_backend_error)?;
            self.invalidate(&to_parent);
        }

        let before: Vec<String> = self
            .list_dir(&to_parent)
            .await?
            .iter()
            .map(|child| child.id.clone())
            .collect();

        self.backend
            .copy_to(vec![item.id.clone()], &to_parent)
            .await
            .map_err(map_backend_error)?;
        self.invalidate(&to_parent);

        // 云端复制保持原名，目标名不同时需要再重命名一次。
        if to_name != item.name {
            let after = self.list_dir(&to_parent).await?;
            if let Some(created) = after
                .iter()
                .find(|child| child.name == item.name && !before.contains(&child.id))
            {
                self.backend
                    .rename(&created.id, &to_name)
                    .await
                    .map_err(map_backend_error)?;
                self.invalidate(&to_parent);
            }
        }
        Ok(())
    }

    /// 打开只读句柄。
    pub async fn open_read(&self, segments: &[String]) -> FsResult<ReadFile> {
        let (_, item) = self.lookup_segments(segments).await?;
        if item.is_dir {
            return Err(FsError::Forbidden);
        }
        Ok(ReadFile::new(
            self.backend.clone(),
            item,
            self.client.clone(),
            self.urls.clone(),
        ))
    }

    /// 打开写入句柄。`create_new` 为真时目标已存在则返回 `Exists`。
    pub async fn open_write(&self, segments: &[String], create_new: bool) -> FsResult<WriteFile> {
        let (parent_cid, name) = self.write_target_segments(segments).await?;
        let existing = self.find_child(&parent_cid, &name).await?;
        if existing.as_ref().is_some_and(|item| item.is_dir) {
            return Err(FsError::Forbidden);
        }
        if create_new && existing.is_some() {
            return Err(FsError::Exists);
        }
        WriteFile::create(
            self.backend.clone(),
            parent_cid,
            name,
            existing.map(|item| item.id),
            Some(self.invalidator()),
        )
        .await
    }
}

impl DavFileSystem for CloudFs {
    fn open<'a>(
        &'a self,
        path: &'a DavPath,
        options: OpenOptions,
    ) -> FsFuture<'a, Box<dyn DavFile>> {
        Box::pin(async move {
            let segments = Self::segments(path);
            if options.write {
                let file = self.open_write(&segments, options.create_new).await?;
                return Ok(Box::new(file) as Box<dyn DavFile>);
            }
            let file = self.open_read(&segments).await?;
            Ok(Box::new(file) as Box<dyn DavFile>)
        })
    }

    fn read_dir<'a>(
        &'a self,
        path: &'a DavPath,
        _meta: ReadDirMeta,
    ) -> FsFuture<'a, FsStream<Box<dyn DavDirEntry>>> {
        Box::pin(async move {
            let items = self.list_segments(&Self::segments(path)).await?;

            let entries: Vec<FsResult<Box<dyn DavDirEntry>>> = items
                .iter()
                .map(|item| {
                    Ok(Box::new(CloudDirEntry { item: item.clone() }) as Box<dyn DavDirEntry>)
                })
                .collect();

            Ok(futures_util::stream::iter(entries).boxed())
        })
    }

    fn metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        Box::pin(async move {
            let segments = Self::segments(path);
            if segments.is_empty() {
                return Ok(Box::new(CloudMeta::new(0, true, 0)) as Box<dyn DavMetaData>);
            }
            let (_, item) = self.lookup(path).await?;
            Ok(Box::new(CloudMeta::from(&item)) as Box<dyn DavMetaData>)
        })
    }

    fn symlink_metadata<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, Box<dyn DavMetaData>> {
        self.metadata(path)
    }

    fn create_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let (parent_cid, name) = self.write_target(path).await?;
            if self.find_child(&parent_cid, &name).await?.is_some() {
                return Err(FsError::Exists);
            }
            self.backend
                .mkdir(&parent_cid, &name)
                .await
                .map_err(map_backend_error)?;
            self.invalidate(&parent_cid);
            Ok(())
        })
    }

    fn remove_dir<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move { self.delete_at(&Self::segments(path), true).await })
    }

    fn remove_file<'a>(&'a self, path: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move { self.delete_at(&Self::segments(path), false).await })
    }

    fn rename<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let from = Self::segments(from);
            let to = Self::segments(to);
            self.rename_at(&from, &to).await
        })
    }

    fn copy<'a>(&'a self, from: &'a DavPath, to: &'a DavPath) -> FsFuture<'a, ()> {
        Box::pin(async move {
            let from = Self::segments(from);
            let to = Self::segments(to);
            self.copy_at(&from, &to).await
        })
    }

    fn get_quota(&'_ self) -> FsFuture<'_, (u64, Option<u64>)> {
        Box::pin(async { Err(FsError::NotImplemented) })
    }
}
