//! FUSE 适配器端到端测试：在临时目录真实挂载，再用系统命令 / 标准库读写。
//!
//! 只在 Linux + 有 `/dev/fuse` 的环境运行；环境不具备时直接跳过（CI 容器里常见）。

#![cfg(target_os = "linux")]

use std::convert::Infallible;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use dav_server::body::Body;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use oof_plus_desktop_lib::mount::backend::{MEMORY_USER_AGENT, MemoryBackend};
use oof_plus_desktop_lib::mount::fs::CloudFs;
use oof_plus_desktop_lib::mount::fuse;
use tokio::net::TcpListener;

const A_TXT: &[u8] = b"hello world";

/// 本地 CDN mock：直接按 pick_code 从内存后端取字节，并记录请求的 `User-Agent`。
async fn spawn_blob_server(backend: Arc<MemoryBackend>) -> (String, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task_backend = backend;
    let agents: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let task_agents = agents.clone();

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let backend = task_backend.clone();
            let agents = task_agents.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = service_fn(move |req: Request<Incoming>| {
                    let backend = backend.clone();
                    let agents = agents.clone();
                    async move {
                        let agent = req
                            .headers()
                            .get("User-Agent")
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        agents.lock().unwrap().push(agent);
                        Ok::<_, Infallible>(serve_blob(&backend, &req))
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await;
            });
        }
    });

    (base, agents)
}

fn serve_blob(backend: &MemoryBackend, req: &Request<Incoming>) -> Response<Body> {
    let key = req.uri().path().trim_start_matches('/').to_string();
    let data = backend.read_by_id(&key);
    match data {
        Some(bytes) => Response::new(Body::from(Bytes::from(bytes))),
        None => {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::NOT_FOUND;
            response
        }
    }
}

fn temp_mount_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("115-mount-test-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

// 多线程运行时：测试线程会被 FUSE 系统调用阻塞，blob 服务需要其它 worker 继续跑。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fuse_mount_roundtrip() {
    if let Err(reason) = fuse::check_available() {
        eprintln!("跳过 FUSE 测试：{reason}");
        return;
    }

    let backend = Arc::new(MemoryBackend::new());
    let docs_id = backend.insert_dir("0", "docs");
    backend.insert_file(&docs_id, "a.txt", A_TXT.to_vec());
    let (blob_base, agents) = spawn_blob_server(backend.clone()).await;
    backend.set_download_base(Some(blob_base));

    let cloud_fs = Arc::new(CloudFs::new(
        backend.clone(),
        "0".to_string(),
        reqwest::Client::new(),
    ));
    let mount_dir = temp_mount_dir();
    let mount = fuse::mount(cloud_fs, mount_dir.clone()).expect("FUSE 挂载失败");

    // ls：能看到云端目录。
    let output = Command::new("ls").arg(&mount_dir).output().unwrap();
    let listing = String::from_utf8_lossy(&output.stdout);
    assert!(listing.contains("docs"), "ls 应列出 docs，实际：{listing}");
    assert!(output.status.success());

    // cat：读到云端文件内容，且 CDN 收到的是直链绑定的 UA。
    let content = std::fs::read(mount_dir.join("docs/a.txt")).unwrap();
    assert_eq!(content, A_TXT);
    {
        let seen = agents.lock().unwrap().clone();
        assert!(!seen.is_empty(), "CDN 应至少收到一次读取请求");
        assert!(
            seen.iter().all(|agent| agent == MEMORY_USER_AGENT),
            "CDN 请求应携带直链绑定的 UA {MEMORY_USER_AGENT}，实际：{seen:?}"
        );
    }

    // mkdir：写到云端。
    std::fs::create_dir(mount_dir.join("newdir")).unwrap();
    assert!(
        backend.child_names("0").contains(&"newdir".to_string()),
        "云端应出现 newdir：{:?}",
        backend.child_names("0")
    );

    // touch + 写入：内容上传到云端。
    std::fs::write(mount_dir.join("docs/uploaded.txt"), b"uploaded body").unwrap();
    assert_eq!(
        backend.read_file("uploaded.txt").as_deref(),
        Some(&b"uploaded body"[..])
    );

    // 追加写：保留原内容（需要先把云端旧内容落到临时文件）。
    use std::io::Write as _;
    let mut append = std::fs::OpenOptions::new()
        .append(true)
        .open(mount_dir.join("docs/uploaded.txt"))
        .unwrap();
    append.write_all(b" + tail").unwrap();
    drop(append);
    assert_eq!(
        backend.read_file("uploaded.txt").as_deref(),
        Some(&b"uploaded body + tail"[..])
    );

    // mv：重命名。
    std::fs::rename(
        mount_dir.join("docs/uploaded.txt"),
        mount_dir.join("docs/renamed.txt"),
    )
    .unwrap();
    assert!(backend.read_file("renamed.txt").is_some());
    assert!(backend.read_file("uploaded.txt").is_none());

    // rm：删除。
    std::fs::remove_file(mount_dir.join("docs/renamed.txt")).unwrap();
    assert!(backend.read_file("renamed.txt").is_none());

    // rmdir。
    std::fs::remove_dir(mount_dir.join("newdir")).unwrap();
    assert!(!backend.child_names("0").contains(&"newdir".to_string()));

    mount.unmount();

    // 卸载后挂载点应恢复成普通空目录。
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(std::fs::read_dir(&mount_dir).unwrap().next().is_none());
    assert!(Path::new(&mount_dir).is_dir());
    let _ = std::fs::remove_dir(&mount_dir);
}
