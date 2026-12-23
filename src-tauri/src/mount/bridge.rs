//! 前端桥接层。
//!
//! 仓库铁律：Rust 不直接调用 115 HTTP 接口。这里把需要云端数据的操作打包成
//! `mount-api-request` 事件发给前端，前端用已登录的 alova 实例执行后通过
//! `mount_provide_api_response` / `mount_provide_api_error` 回填，Rust 用 oneshot
//! 等待结果（带超时）。这样自动复用登录态、token 刷新、限速和代理。

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use log::{debug, error, warn};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tauri::{AppHandle, Emitter};
use tokio::sync::oneshot;
use tokio::time::{Duration, timeout};
use uuid::Uuid;

use super::backend::{
    BackendError, BackendFuture, CloudBackend, CloudItem, DownloadTarget, ROOT_CID,
};

/// 单次桥接请求的等待上限。
const BRIDGE_TIMEOUT: Duration = Duration::from_secs(30);
/// `fileList` 单页上限。
const LIST_PAGE_SIZE: u32 = 1150;

const ERR_RESOLVER_POISONED: &str = "挂载接口协调器状态异常：内部锁已损坏";

/// 发往前端的挂载 API 请求事件。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct MountApiRequestEvent {
    request_id: String,
    #[serde(flatten)]
    request: MountApiRequest,
}

/// 需要前端代为执行的 115 接口调用。
#[derive(Debug, Clone, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum MountApiRequest {
    List {
        cid: String,
        offset: u64,
        limit: u32,
    },
    DownloadUrl {
        pick_code: String,
    },
    Mkdir {
        parent_cid: String,
        name: String,
    },
    Delete {
        ids: Vec<String>,
    },
    Move {
        ids: Vec<String>,
        to_cid: String,
    },
    Rename {
        id: String,
        name: String,
    },
    Copy {
        ids: Vec<String>,
        to_cid: String,
    },
    UploadInit {
        file_name: String,
        file_size: u64,
        sha1: String,
        pre_sha1: String,
        target_cid: String,
        pick_code: Option<String>,
        sign_key: Option<String>,
        sign_val: Option<String>,
    },
    UploadToken {},
}

impl MountApiRequest {
    fn kind(&self) -> &'static str {
        match self {
            Self::List { .. } => "list",
            Self::DownloadUrl { .. } => "downloadUrl",
            Self::Mkdir { .. } => "mkdir",
            Self::Delete { .. } => "delete",
            Self::Move { .. } => "move",
            Self::Rename { .. } => "rename",
            Self::Copy { .. } => "copy",
            Self::UploadInit { .. } => "uploadInit",
            Self::UploadToken {} => "uploadToken",
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListItem {
    id: String,
    name: String,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    is_dir: bool,
    #[serde(default)]
    pick_code: String,
    #[serde(default)]
    modified: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListResponse {
    items: Vec<ListItem>,
    #[serde(default)]
    total: u64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UrlResponse {
    url: String,
    /// 前端申请直链时使用的 `navigator.userAgent`，CDN 校验时要求一致。
    #[serde(default)]
    user_agent: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CidResponse {
    cid: String,
}

/// 前后端之间的挂载 API 协调器。
pub struct MountApiResolver {
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
}

impl Default for MountApiResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl MountApiResolver {
    pub fn new() -> Self {
        Self {
            pending: Mutex::new(HashMap::new()),
        }
    }

    fn pending_lock(
        &self,
    ) -> Result<
        std::sync::MutexGuard<'_, HashMap<String, oneshot::Sender<Result<Value, String>>>>,
        BackendError,
    > {
        self.pending
            .lock()
            .map_err(|_| BackendError::Message(ERR_RESOLVER_POISONED.into()))
    }

    pub(super) async fn request<T>(
        &self,
        app: &AppHandle,
        request: MountApiRequest,
    ) -> Result<T, BackendError>
    where
        T: DeserializeOwned,
    {
        let request_id = Uuid::new_v4().to_string();
        let kind = request.kind();
        let (tx, rx) = oneshot::channel();

        self.pending_lock()?.insert(request_id.clone(), tx);
        debug!("[挂载API] 发起{}请求 request_id={}", kind, request_id);

        if let Err(err) = app.emit(
            "mount-api-request",
            &MountApiRequestEvent {
                request_id: request_id.clone(),
                request,
            },
        ) {
            self.pending_lock()?.remove(&request_id);
            error!(
                "[挂载API] {}请求分发失败 request_id={}: {}",
                kind, request_id, err
            );
            return Err(BackendError::Message(format!(
                "挂载接口请求分发失败 kind={kind}: {err}"
            )));
        }

        match timeout(BRIDGE_TIMEOUT, rx).await {
            Ok(Ok(Ok(payload))) => serde_json::from_value(payload).map_err(|err| {
                error!(
                    "[挂载API] {}响应解析失败 request_id={}: {}",
                    kind, request_id, err
                );
                BackendError::Message(format!("挂载接口响应解析失败 kind={kind}: {err}"))
            }),
            Ok(Ok(Err(message))) => Err(BackendError::Message(message)),
            Ok(Err(_)) => Err(BackendError::Message(format!(
                "挂载接口响应通道提前关闭 kind={kind}"
            ))),
            Err(_) => {
                self.pending_lock()?.remove(&request_id);
                warn!("[挂载API] {}请求超时 request_id={}", kind, request_id);
                Err(BackendError::Message(format!(
                    "挂载接口请求超时 kind={kind}（{}s）",
                    BRIDGE_TIMEOUT.as_secs()
                )))
            }
        }
    }

    fn provide_response(&self, request_id: &str, payload: Value) -> Result<(), BackendError> {
        let sender = self.pending_lock()?.remove(request_id);
        match sender {
            Some(tx) => {
                let _ = tx.send(Ok(payload));
                Ok(())
            }
            None => Err(BackendError::Message(format!(
                "未找到 request_id={request_id} 对应的挂载接口请求"
            ))),
        }
    }

    fn provide_error(&self, request_id: &str, error_message: String) -> Result<(), BackendError> {
        let sender = self.pending_lock()?.remove(request_id);
        match sender {
            Some(tx) => {
                error!(
                    "[挂载API] 前端回报失败 request_id={}: {}",
                    request_id, error_message
                );
                let _ = tx.send(Err(error_message));
                Ok(())
            }
            None => Err(BackendError::Message(format!(
                "未找到 request_id={request_id} 对应的挂载接口请求"
            ))),
        }
    }
}

/// 生产环境的后端实现：所有云端操作都经由前端桥接。
pub struct BridgeBackend {
    app: AppHandle,
    resolver: Arc<MountApiResolver>,
}

impl BridgeBackend {
    pub fn new(app: AppHandle, resolver: Arc<MountApiResolver>) -> Self {
        Self { app, resolver }
    }
}

fn is_duplicate_message(message: &str) -> bool {
    let lowered = message.to_lowercase();
    lowered.contains("已存在")
        || lowered.contains("exist")
        || lowered.contains("duplicate")
        || message.contains("20004")
}

impl CloudBackend for BridgeBackend {
    fn list<'a>(&'a self, cid: &'a str) -> BackendFuture<'a, Vec<CloudItem>> {
        Box::pin(async move {
            let mut items: Vec<ListItem> = Vec::new();
            let mut offset: u64 = 0;
            loop {
                let response: ListResponse = self
                    .resolver
                    .request(
                        &self.app,
                        MountApiRequest::List {
                            cid: cid.to_string(),
                            offset,
                            limit: LIST_PAGE_SIZE,
                        },
                    )
                    .await
                    .map_err(|err| match err {
                        BackendError::Message(msg) if msg.contains("not found") => {
                            BackendError::NotFound(msg)
                        }
                        other => other,
                    })?;

                let received = response.items.len();
                let total = response.total;
                items.extend(response.items);

                offset += received as u64;
                // 115 的 fileList 单页上限 1150，需要按 offset 翻页直到取完。
                if received == 0 || (total > 0 && offset >= total) {
                    break;
                }
                if received < LIST_PAGE_SIZE as usize {
                    break;
                }
            }

            Ok(items
                .into_iter()
                .map(|item| CloudItem {
                    id: item.id,
                    name: item.name,
                    size: item.size,
                    is_dir: item.is_dir,
                    pick_code: item.pick_code,
                    modified: item.modified,
                })
                .collect())
        })
    }

    fn download_url<'a>(&'a self, pick_code: &'a str) -> BackendFuture<'a, DownloadTarget> {
        Box::pin(async move {
            let response: UrlResponse = self
                .resolver
                .request(
                    &self.app,
                    MountApiRequest::DownloadUrl {
                        pick_code: pick_code.to_string(),
                    },
                )
                .await?;
            if response.url.trim().is_empty() {
                return Err(BackendError::Message("下载直链为空".into()));
            }
            Ok(DownloadTarget {
                url: response.url,
                user_agent: response.user_agent,
            })
        })
    }

    fn mkdir<'a>(&'a self, parent_cid: &'a str, name: &'a str) -> BackendFuture<'a, String> {
        Box::pin(async move {
            let response: CidResponse = self
                .resolver
                .request(
                    &self.app,
                    MountApiRequest::Mkdir {
                        parent_cid: parent_cid.to_string(),
                        name: name.to_string(),
                    },
                )
                .await?;
            Ok(response.cid)
        })
    }

    fn delete<'a>(&'a self, ids: Vec<String>) -> BackendFuture<'a, ()> {
        Box::pin(async move {
            let _: Value = self
                .resolver
                .request(&self.app, MountApiRequest::Delete { ids })
                .await?;
            Ok(())
        })
    }

    fn rename<'a>(&'a self, id: &'a str, new_name: &'a str) -> BackendFuture<'a, ()> {
        Box::pin(async move {
            let _: Value = self
                .resolver
                .request(
                    &self.app,
                    MountApiRequest::Rename {
                        id: id.to_string(),
                        name: new_name.to_string(),
                    },
                )
                .await?;
            Ok(())
        })
    }

    fn move_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()> {
        Box::pin(async move {
            let _: Value = self
                .resolver
                .request(
                    &self.app,
                    MountApiRequest::Move {
                        ids,
                        to_cid: to_cid.to_string(),
                    },
                )
                .await?;
            Ok(())
        })
    }

    fn copy_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()> {
        Box::pin(async move {
            let _: Value = self
                .resolver
                .request(
                    &self.app,
                    MountApiRequest::Copy {
                        ids,
                        to_cid: to_cid.to_string(),
                    },
                )
                .await
                .map_err(|err| match err {
                    BackendError::Message(msg) if is_duplicate_message(&msg) => {
                        BackendError::Exists(msg)
                    }
                    other => other,
                })?;
            Ok(())
        })
    }

    fn upload_file<'a>(
        &'a self,
        local_path: &'a str,
        target_cid: &'a str,
        file_name: &'a str,
    ) -> BackendFuture<'a, ()> {
        Box::pin(async move {
            super::upload::upload_local_file(
                &self.app,
                &self.resolver,
                local_path,
                target_cid,
                file_name,
            )
            .await
        })
    }
}

/// 目录 id 归一化：前端列表里根目录可能是数字 0 或字符串 "0"。
pub fn normalize_cid(cid: &str) -> String {
    let trimmed = cid.trim();
    if trimmed.is_empty() {
        ROOT_CID.to_string()
    } else {
        trimmed.to_string()
    }
}

/// 前端把挂载接口的成功结果回填给 Rust。
#[tauri::command]
pub async fn mount_provide_api_response(
    request_id: String,
    payload: Value,
    resolver: tauri::State<'_, Arc<MountApiResolver>>,
) -> Result<(), String> {
    resolver
        .provide_response(&request_id, payload)
        .map_err(|err| err.to_string())
}

/// 前端把挂载接口的失败结果回填给 Rust。
#[tauri::command]
pub async fn mount_provide_api_error(
    request_id: String,
    error_message: String,
    resolver: tauri::State<'_, Arc<MountApiResolver>>,
) -> Result<(), String> {
    resolver
        .provide_error(&request_id, error_message)
        .map_err(|err| err.to_string())
}
