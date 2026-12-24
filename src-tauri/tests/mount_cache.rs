//! 挂载缓存 / single-flight / 770004 退避与 stale-while-error 测试。

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use oof_plus_desktop_lib::mount::backend::{
    BackendError, BackendFuture, CloudBackend, CloudItem, DownloadTarget, MemoryBackend,
};
use oof_plus_desktop_lib::mount::fs::CloudFs;

const RATE_LIMIT: &str =
    r#"{"state":false,"code":770004,"message":"已达到当前访问上限，请稍后再试"}"#;

/// 包一层内存后端，统计 list 调用次数，并可注入 770004 错误与延迟。
struct CountingBackend {
    inner: MemoryBackend,
    list_calls: AtomicUsize,
    fail_list: AtomicUsize,
    delay: Duration,
}

impl CountingBackend {
    fn new() -> Self {
        Self {
            inner: MemoryBackend::new(),
            list_calls: AtomicUsize::new(0),
            fail_list: AtomicUsize::new(0),
            delay: Duration::ZERO,
        }
    }
}

impl CloudBackend for CountingBackend {
    fn list<'a>(&'a self, cid: &'a str) -> BackendFuture<'a, Vec<CloudItem>> {
        Box::pin(async move {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let remaining = self.fail_list.load(Ordering::SeqCst);
            if remaining > 0 {
                self.fail_list.fetch_sub(1, Ordering::SeqCst);
                return Err(BackendError::Message(RATE_LIMIT.to_string()));
            }
            self.inner.list(cid).await
        })
    }

    fn download_url<'a>(&'a self, pick_code: &'a str) -> BackendFuture<'a, DownloadTarget> {
        self.inner.download_url(pick_code)
    }

    fn mkdir<'a>(&'a self, parent_cid: &'a str, name: &'a str) -> BackendFuture<'a, String> {
        self.inner.mkdir(parent_cid, name)
    }

    fn delete<'a>(&'a self, ids: Vec<String>) -> BackendFuture<'a, ()> {
        self.inner.delete(ids)
    }

    fn rename<'a>(&'a self, id: &'a str, new_name: &'a str) -> BackendFuture<'a, ()> {
        self.inner.rename(id, new_name)
    }

    fn move_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()> {
        self.inner.move_to(ids, to_cid)
    }

    fn copy_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()> {
        self.inner.copy_to(ids, to_cid)
    }

    fn upload_file<'a>(
        &'a self,
        local_path: &'a str,
        target_cid: &'a str,
        file_name: &'a str,
    ) -> BackendFuture<'a, ()> {
        self.inner.upload_file(local_path, target_cid, file_name)
    }
}

fn make_fs(backend: Arc<CountingBackend>) -> CloudFs {
    CloudFs::new(backend, "0".to_string(), reqwest::Client::new())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readdir_lookup_getattr_hits_list_once() {
    let backend = Arc::new(CountingBackend::new());
    let docs = backend.inner.insert_dir("0", "docs");
    backend.inner.insert_file(&docs, "a.txt", b"hello".to_vec());
    let fs = make_fs(backend.clone());

    // readdir：读根目录。
    let root = fs.list_segments(&[]).await.unwrap();
    assert_eq!(root.len(), 1);

    // lookup / getattr：多次查询同一目录与文件。
    for _ in 0..3 {
        let item = fs.lookup_item(&["docs".to_string()]).await.unwrap().unwrap();
        assert!(item.is_dir);
        let file = fs
            .lookup_item(&["docs".to_string(), "a.txt".to_string()])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(file.name, "a.txt");
    }
    // 再 readdir 一次（相当于文件管理器刷新）。
    fs.list_segments(&["docs".to_string()]).await.unwrap();

    assert_eq!(
        backend.list_calls.load(Ordering::SeqCst),
        2,
        "根目录与 docs 各只应触发一次 list"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_list_single_flight() {
    let mut backend = CountingBackend::new();
    backend.delay = Duration::from_millis(100);
    backend.inner.insert_dir("0", "docs");
    let backend = Arc::new(backend);
    let fs = make_fs(backend.clone());

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let fs = fs.clone();
        tasks.push(tokio::spawn(async move { fs.list_segments(&[]).await }));
    }
    for task in tasks {
        let items = task.await.unwrap().unwrap();
        assert_eq!(items.len(), 1);
    }

    assert_eq!(
        backend.list_calls.load(Ordering::SeqCst),
        1,
        "并发 list 应合并成一次后端调用"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rate_limit_backs_off_then_returns_stale() {
    let backend = Arc::new(CountingBackend::new());
    backend.inner.insert_dir("0", "docs");
    let fs = make_fs(backend.clone())
        .with_cache_ttl(Duration::ZERO)
        .with_retry_backoff(vec![
            Duration::from_millis(1),
            Duration::from_millis(1),
            Duration::from_millis(1),
        ]);

    // 第一次正常拉取并写入缓存。
    let fresh = fs.list_segments(&[]).await.unwrap();
    assert_eq!(fresh.len(), 1);
    assert_eq!(backend.list_calls.load(Ordering::SeqCst), 1);

    // 之后后端一直返回 770004：3 次退避重试全部失败后应回退旧缓存。
    backend.fail_list.store(10, Ordering::SeqCst);
    let stale = fs.list_segments(&[]).await.unwrap();
    assert_eq!(stale.len(), 1, "770004 时应返回 stale 数据而不是错误");
    assert_eq!(
        backend.list_calls.load(Ordering::SeqCst),
        1 + 4,
        "首次 + 1 次初始尝试 + 3 次退避重试"
    );

    // 退避期间后端恢复：重试应成功并返回新数据。
    backend.fail_list.store(2, Ordering::SeqCst);
    let recovered = fs.list_segments(&[]).await.unwrap();
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        backend.list_calls.load(Ordering::SeqCst),
        1 + 4 + 3,
        "两次 770004 后第三次成功"
    );
}
