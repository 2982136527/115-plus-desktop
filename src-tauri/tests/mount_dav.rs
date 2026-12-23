//! 挂载功能的协议级集成测试：真实起本地 WebDAV 服务 + 内存后端 + 本地 CDN mock。
//!
//! 覆盖：OPTIONS / PROPFIND / GET / HEAD / Range / MKCOL / PUT / DELETE / MOVE / COPY
//! 以及局域网模式下的 Basic 认证。

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use dav_server::body as dav_server_body;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use oof_plus_desktop_lib::mount::backend::{CloudBackend, MEMORY_USER_AGENT, MemoryBackend};
use oof_plus_desktop_lib::mount::fs::CloudFs;
use oof_plus_desktop_lib::mount::server::{DavServerConfig, RunningServer, start};
use tokio::net::TcpListener;

type BlobStore = Arc<Mutex<HashMap<String, Vec<u8>>>>;
type UserAgents = Arc<Mutex<Vec<String>>>;

const A_TXT: &[u8] = b"hello world";
const B_TXT: &[u8] = b"second file";

/// 起一个极简 CDN：`GET /<pick_code>` 返回对应内容，支持单区间 Range。
///
/// 同时记录每个请求的 `User-Agent`，用来验证挂载读取用的是直链绑定的 UA。
async fn spawn_blob_server() -> (String, BlobStore, UserAgents) {
    let store: BlobStore = Arc::new(Mutex::new(HashMap::new()));
    let user_agents: UserAgents = Arc::new(Mutex::new(Vec::new()));
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let task_store = store.clone();
    let task_agents = user_agents.clone();

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let store = task_store.clone();
            let agents = task_agents.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let service = service_fn(move |req: Request<Incoming>| {
                    let store = store.clone();
                    let agents = agents.clone();
                    async move {
                        let agent = req
                            .headers()
                            .get("User-Agent")
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        agents.lock().unwrap().push(agent);
                        Ok::<_, Infallible>(serve_blob(&store, &req))
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(io, service)
                    .await;
            });
        }
    });

    (base, store, user_agents)
}

fn serve_blob(store: &BlobStore, req: &Request<Incoming>) -> Response<dav_server_body::Body> {
    let path = req.uri().path().trim_start_matches('/').to_string();
    let data = store.lock().unwrap().get(&path).cloned();
    let Some(data) = data else {
        let mut response = Response::new(dav_server_body::Body::empty());
        *response.status_mut() = StatusCode::NOT_FOUND;
        return response;
    };

    let len = data.len() as u64;
    let range = req
        .headers()
        .get(hyper::header::RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("bytes="));

    match range {
        Some(range) => {
            let (start, end) = range.split_once('-').unwrap_or(("", ""));
            let start: u64 = start.parse().unwrap_or(0);
            let end: u64 = end.parse().unwrap_or(len.saturating_sub(1));
            let end = end.min(len.saturating_sub(1));
            if start >= len {
                let mut response = Response::new(dav_server_body::Body::empty());
                *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
                return response;
            }
            let slice = data[start as usize..=end as usize].to_vec();
            let mut response = Response::new(dav_server_body::Body::from(Bytes::from(slice)));
            *response.status_mut() = StatusCode::PARTIAL_CONTENT;
            response.headers_mut().insert(
                "Content-Range",
                format!("bytes {start}-{end}/{len}").parse().unwrap(),
            );
            response
        }
        None => {
            let mut response = Response::new(dav_server_body::Body::from(Bytes::from(data)));
            response
                .headers_mut()
                .insert("Content-Length", len.to_string().parse().unwrap());
            response
        }
    }
}

struct Fixture {
    server: RunningServer,
    backend: Arc<MemoryBackend>,
    client: reqwest::Client,
    user_agents: UserAgents,
}

impl Fixture {
    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{}", self.server.port(), path)
    }
}

async fn setup(allow_lan: bool) -> Fixture {
    let (blob_base, blobs, user_agents) = spawn_blob_server().await;

    let backend = Arc::new(MemoryBackend::new());
    backend.set_download_base(Some(blob_base));

    let docs_id = backend.insert_dir("0", "docs");
    let a_id = backend.insert_file(&docs_id, "a.txt", A_TXT.to_vec());
    let b_id = backend.insert_file(&docs_id, "b.txt", B_TXT.to_vec());
    backend.insert_file("0", "root.txt", b"root file".to_vec());

    {
        let mut store = blobs.lock().unwrap();
        store.insert(a_id, A_TXT.to_vec());
        store.insert(b_id, B_TXT.to_vec());
    }

    let cloud_backend: Arc<dyn CloudBackend> = backend.clone();
    let fs = CloudFs::new(cloud_backend, "0".to_string(), reqwest::Client::new());
    let server = start(
        fs,
        DavServerConfig {
            port: 0,
            allow_lan,
            username: "user".to_string(),
            password: "pass".to_string(),
        },
    )
    .await
    .expect("WebDAV 服务启动失败");

    Fixture {
        server,
        backend,
        client: reqwest::Client::new(),
        user_agents,
    }
}

fn method(name: &str) -> Method {
    Method::from_bytes(name.as_bytes()).unwrap()
}

#[tokio::test]
async fn options_advertises_webdav_class_2() {
    let fixture = setup(false).await;

    let response = fixture
        .client
        .request(method("OPTIONS"), fixture.url("/"))
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let dav = response
        .headers()
        .get("DAV")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert!(dav.contains("1,2"), "DAV 头应包含 1,2，实际：{dav}");
    let author = response
        .headers()
        .get("MS-Author-Via")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    assert_eq!(author, "DAV");

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn propfind_depth_one_lists_root() {
    let fixture = setup(false).await;

    let response = fixture
        .client
        .request(method("PROPFIND"), fixture.url("/"))
        .header("Depth", "1")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::MULTI_STATUS);
    let body = response.text().await.unwrap();
    assert!(body.contains("<"), "PROPFIND 应返回 XML");
    assert!(body.contains("/docs/"), "应列出 docs 目录：{body}");
    assert!(body.contains("root.txt"), "应列出 root.txt：{body}");
    assert!(body.contains("getcontentlength"), "应包含内容长度属性");

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn get_and_head_return_bytes() {
    let fixture = setup(false).await;

    let response = fixture
        .client
        .get(fixture.url("/docs/a.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.bytes().await.unwrap().as_ref(), A_TXT);

    let response = fixture
        .client
        .head(fixture.url("/docs/a.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("Content-Length")
            .and_then(|value| value.to_str().ok()),
        Some(A_TXT.len().to_string().as_str())
    );

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn get_uses_user_agent_bound_to_download_url() {
    let fixture = setup(false).await;

    // 115 的直链与申请时的 UA 绑定，读文件必须用后端给的 UA 请求 CDN。
    let response = fixture
        .client
        .get(fixture.url("/docs/a.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.bytes().await.unwrap().as_ref(), A_TXT);

    let agents = fixture.user_agents.lock().unwrap().clone();
    assert!(!agents.is_empty(), "CDN 应至少收到一次请求");
    assert!(
        agents.iter().all(|agent| agent == MEMORY_USER_AGENT),
        "CDN 请求应携带直链绑定的 UA {MEMORY_USER_AGENT}，实际：{agents:?}"
    );

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn get_with_range_returns_206() {
    let fixture = setup(false).await;

    let response = fixture
        .client
        .get(fixture.url("/docs/a.txt"))
        .header("Range", "bytes=6-10")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        response
            .headers()
            .get("Content-Range")
            .and_then(|value| value.to_str().ok()),
        Some(format!("bytes 6-10/{}", A_TXT.len()).as_str())
    );
    assert_eq!(response.bytes().await.unwrap().as_ref(), b"world");

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn mkcol_creates_directory_in_backend() {
    let fixture = setup(false).await;

    let response = fixture
        .client
        .request(method("MKCOL"), fixture.url("/new"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert!(
        fixture
            .backend
            .child_names("0")
            .contains(&"new".to_string())
    );

    // 再建一次应冲突。
    let response = fixture
        .client
        .request(method("MKCOL"), fixture.url("/new"))
        .send()
        .await
        .unwrap();
    assert!(
        response.status() == StatusCode::METHOD_NOT_ALLOWED
            || response.status() == StatusCode::CONFLICT,
        "重复 MKCOL 应失败，实际：{}",
        response.status()
    );

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn put_uploads_and_overwrites() {
    let fixture = setup(false).await;

    fixture
        .client
        .request(method("MKCOL"), fixture.url("/new"))
        .send()
        .await
        .unwrap();

    let response = fixture
        .client
        .put(fixture.url("/new/upload.txt"))
        .body("first content")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(
        fixture.backend.read_file("upload.txt").as_deref(),
        Some(&b"first content"[..])
    );

    let response = fixture
        .client
        .put(fixture.url("/new/upload.txt"))
        .body("replaced")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        fixture.backend.read_file("upload.txt").as_deref(),
        Some(&b"replaced"[..])
    );
    fixture.server.shutdown().await;
}

#[tokio::test]
async fn delete_removes_entry() {
    let fixture = setup(false).await;

    let response = fixture
        .client
        .delete(fixture.url("/docs/a.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(fixture.backend.read_file("a.txt").is_none());

    let response = fixture
        .client
        .delete(fixture.url("/docs/a.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn move_and_copy_rename_and_duplicate() {
    let fixture = setup(false).await;

    fixture
        .client
        .request(method("MKCOL"), fixture.url("/new"))
        .send()
        .await
        .unwrap();

    // MOVE：改名并换目录。
    let response = fixture
        .client
        .request(method("MOVE"), fixture.url("/docs/b.txt"))
        .header("Destination", fixture.url("/new/b2.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(fixture.backend.read_file("b2.txt").as_deref(), Some(B_TXT));

    // COPY：复制一份。
    let response = fixture
        .client
        .request(method("COPY"), fixture.url("/new/b2.txt"))
        .header("Destination", fixture.url("/docs/b3.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(fixture.backend.read_file("b3.txt").as_deref(), Some(B_TXT));

    fixture.server.shutdown().await;
}

#[tokio::test]
async fn lan_mode_requires_basic_auth() {
    let fixture = setup(true).await;

    let response = fixture
        .client
        .request(method("PROPFIND"), fixture.url("/"))
        .header("Depth", "0")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = fixture
        .client
        .request(method("PROPFIND"), fixture.url("/"))
        .header("Depth", "0")
        .basic_auth("user", Some("pass"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::MULTI_STATUS);

    fixture.server.shutdown().await;
}
