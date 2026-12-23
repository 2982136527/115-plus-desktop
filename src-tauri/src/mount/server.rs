//! 本地 WebDAV 服务（hyper 1 + `dav-server`）。
//!
//! - 默认只监听 `127.0.0.1`，端口默认 11500，被占用时顺延到 11510。
//! - 「允许局域网访问」时改监听 `0.0.0.0`，并强制 HTTP Basic 认证。
//! - 使用 `MemLs` 锁系统，Windows 资源管理器 / macOS Finder 写入前会先 LOCK。

use std::convert::Infallible;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use base64::Engine;
use dav_server::memls::MemLs;
use dav_server::{DavHandler, fs::GuardedFileSystem};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::fs::CloudFs;

/// 默认端口。
pub const DEFAULT_PORT: u16 = 11500;
/// 端口被占用时向后顺延的档数。
pub const PORT_FALLBACK: u16 = 10;

#[derive(Debug, Clone)]
pub struct DavServerConfig {
    pub port: u16,
    pub allow_lan: bool,
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone)]
struct BasicAuth {
    username: String,
    password: String,
}

/// 运行中的 WebDAV 服务句柄。
pub struct RunningServer {
    port: u16,
    bind_addr: SocketAddr,
    url: String,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl RunningServer {
    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn bind_addr(&self) -> SocketAddr {
        self.bind_addr
    }

    /// 停止服务并等待监听任务退出。
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), &mut self.task).await;
        self.task.abort();
    }
}

fn unauthorized() -> Response<dav_server::body::Body> {
    let mut response = Response::new(dav_server::body::Body::empty());
    *response.status_mut() = StatusCode::UNAUTHORIZED;
    response.headers_mut().insert(
        "WWW-Authenticate",
        "Basic realm=\"115+\"".parse().expect("固定的认证头"),
    );
    response
}

fn authorized(auth: &Option<BasicAuth>, req: &Request<Incoming>) -> bool {
    let Some(auth) = auth else {
        return true;
    };
    let Some(value) = req.headers().get(hyper::header::AUTHORIZATION) else {
        return false;
    };
    let Ok(value) = value.to_str() else {
        return false;
    };
    let Some(encoded) = value
        .strip_prefix("Basic ")
        .or_else(|| value.strip_prefix("basic "))
    else {
        return false;
    };
    let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(encoded.trim()) else {
        return false;
    };
    let Ok(decoded) = String::from_utf8(decoded) else {
        return false;
    };
    let Some((username, password)) = decoded.split_once(':') else {
        return false;
    };
    username == auth.username && password == auth.password
}

/// 起服务。`config.port == 0` 时由系统分配端口（测试用）。
pub async fn start(fs: CloudFs, config: DavServerConfig) -> Result<RunningServer, String> {
    let handler = Arc::new(
        DavHandler::builder()
            .filesystem(Box::new(fs) as Box<dyn GuardedFileSystem<()>>)
            .locksystem(MemLs::new())
            .hide_symlinks(true)
            .build_handler(),
    );

    let auth = if config.allow_lan {
        Some(BasicAuth {
            username: if config.username.trim().is_empty() {
                "115plus".to_string()
            } else {
                config.username.clone()
            },
            password: config.password.clone(),
        })
    } else {
        None
    };
    let auth = Arc::new(auth);

    let mut listener = None;
    let mut last_error = String::new();
    let attempts = if config.port == 0 {
        1
    } else {
        PORT_FALLBACK + 1
    };

    for offset in 0..attempts {
        let port = if config.port == 0 {
            0
        } else {
            config.port.saturating_add(offset)
        };
        let ip = if config.allow_lan {
            Ipv4Addr::UNSPECIFIED
        } else {
            Ipv4Addr::LOCALHOST
        };
        let addr = SocketAddr::from((ip, port));
        match TcpListener::bind(addr).await {
            Ok(bound) => {
                listener = Some(bound);
                break;
            }
            Err(err) => {
                last_error = err.to_string();
                log::debug!("[挂载] 端口 {} 绑定失败：{}", port, err);
            }
        }
    }

    let listener = listener.ok_or_else(|| {
        format!(
            "无法监听本地端口 {}~{}：{}",
            config.port,
            config.port.saturating_add(PORT_FALLBACK),
            last_error
        )
    })?;
    let bind_addr = listener
        .local_addr()
        .map_err(|err| format!("读取监听地址失败：{err}"))?;
    let port = bind_addr.port();

    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let task_handler = handler.clone();
    let task_auth = auth.clone();

    let task = tokio::spawn(async move {
        let mut connections: Vec<JoinHandle<()>> = Vec::new();
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let (stream, _peer) = match accepted {
                        Ok(value) => value,
                        Err(err) => {
                            log::warn!("[挂载] 接受连接失败：{}", err);
                            continue;
                        }
                    };
                    let handler = task_handler.clone();
                    let auth = task_auth.clone();
                    connections.retain(|handle| !handle.is_finished());
                    connections.push(tokio::spawn(async move {
                        let io = TokioIo::new(stream);
                        let service = service_fn(move |req: Request<Incoming>| {
                            let handler = handler.clone();
                            let auth = auth.clone();
                            async move {
                                if !authorized(&auth, &req) {
                                    return Ok::<_, Infallible>(unauthorized());
                                }
                                Ok::<_, Infallible>(handler.handle(req).await)
                            }
                        });
                        if let Err(err) = hyper::server::conn::http1::Builder::new()
                            .serve_connection(io, service)
                            .await
                        {
                            log::debug!("[挂载] 连接结束：{}", err);
                        }
                    }));
                }
            }
        }
        for handle in connections {
            handle.abort();
        }
        log::info!("[挂载] WebDAV 服务已停止 port={}", port);
    });

    let host = if config.allow_lan {
        local_ipv4().unwrap_or(Ipv4Addr::LOCALHOST).to_string()
    } else {
        bind_addr.ip().to_string()
    };
    let url = format!("http://{}:{}/", host, port);
    log::info!(
        "[挂载] WebDAV 服务已启动 {} 局域网={}",
        url,
        config.allow_lan
    );

    Ok(RunningServer {
        port,
        bind_addr,
        url,
        shutdown: Some(shutdown_tx),
        task,
    })
}

/// 取本机局域网 IPv4（用于展示「允许局域网访问」时的可复制地址）。
fn local_ipv4() -> Option<Ipv4Addr> {
    // 通过一次无实际数据的 UDP connect 让内核选择出口网卡地址。
    let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((Ipv4Addr::new(223, 5, 5, 5), 53)).ok()?;
    match socket.local_addr().ok()?.ip() {
        std::net::IpAddr::V4(ip) => Some(ip),
        _ => None,
    }
}
