//! PUT：先把请求体落到本地临时文件，再把临时文件直传 115。
//!
//! 上传不经过上传队列（避免被暂停 / 并发限制卡住），而是复用上传模块里
//! 「OSS 直传 + 115 回调」的核心：[`crate::upload::oss::upload_to_oss_internal`]。
//! 与队列流程相比，这里没有数据库持久化、断点续传和分片进度钩子，其余步骤一致。

use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::{Buf, Bytes};
use dav_server::fs::{DavFile, FsError, FsFuture, FsResult};
use serde::Deserialize;
use tauri::AppHandle;

use super::backend::{BackendError, CloudBackend};
use super::bridge::{MountApiRequest, MountApiResolver};
use super::fs::{CloudMeta, Invalidator};
use crate::upload::local::{compute_file_hash_internal, compute_partial_sha1_internal};
use crate::upload::oss::{UploadHooks, upload_to_oss_internal};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadCallback {
    callback: String,
    callback_var: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadInitResponse {
    #[serde(default)]
    pick_code: String,
    status: u8,
    #[serde(default)]
    sign_key: Option<String>,
    #[serde(default)]
    sign_check: Option<String>,
    #[serde(default)]
    bucket: Option<String>,
    #[serde(default)]
    object: Option<String>,
    #[serde(default)]
    callback: Option<UploadCallback>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct UploadTokenResponse {
    endpoint: String,
    access_key_id: String,
    access_key_secret: String,
    security_token: String,
}

/// 把本地文件上传到指定 115 目录。
///
/// 完整流程：计算 sha1 / 前 128KB sha1 → 上传初始化（含二次认证）→ 取 OSS 临时凭证
/// → OSS 直传并触发 115 回调。
pub async fn upload_local_file(
    app: &AppHandle,
    resolver: &Arc<MountApiResolver>,
    local_path: &str,
    target_cid: &str,
    file_name: &str,
) -> Result<(), BackendError> {
    let file_size = tokio::fs::metadata(local_path)
        .await
        .map(|metadata| metadata.len())
        .map_err(|err| BackendError::Message(format!("读取待上传文件失败：{err}")))?;

    let hashes = compute_file_hash_internal(local_path.to_string())
        .await
        .map_err(|err| BackendError::Message(format!("计算文件哈希失败：{err}")))?;

    let mut pick_code: Option<String> = None;
    let mut sign_key: Option<String> = None;
    let mut sign_val: Option<String> = None;

    let plan = loop {
        let response: UploadInitResponse = resolver
            .request(
                app,
                MountApiRequest::UploadInit {
                    file_name: file_name.to_string(),
                    file_size,
                    sha1: hashes.sha1.clone(),
                    pre_sha1: hashes.pre_sha1.clone(),
                    target_cid: target_cid.to_string(),
                    pick_code: pick_code.clone(),
                    sign_key: sign_key.clone(),
                    sign_val: sign_val.clone(),
                },
            )
            .await?;

        // 二次认证：115 要求再补一段局部 sha1。
        if let (Some(next_sign_key), Some(sign_check)) =
            (response.sign_key.clone(), response.sign_check.clone())
        {
            let (start, end) = parse_sign_check(&sign_check)?;
            let partial = compute_partial_sha1_internal(local_path.to_string(), start, end)
                .await
                .map_err(|err| BackendError::Message(format!("计算局部哈希失败：{err}")))?;
            pick_code = non_empty(&response.pick_code);
            sign_key = Some(next_sign_key);
            sign_val = Some(partial);
            continue;
        }

        break response;
    };

    // status == 2：秒传成功，云端已经有该文件。
    if plan.status == 2 {
        log::info!("[挂载] 秒传成功 file={}", file_name);
        return Ok(());
    }
    if plan.status != 1 {
        return Err(BackendError::Message(format!(
            "上传初始化返回未支持状态：{}",
            plan.status
        )));
    }

    let bucket = plan
        .bucket
        .ok_or_else(|| BackendError::Message("上传初始化缺少 bucket".into()))?;
    let object = plan
        .object
        .ok_or_else(|| BackendError::Message("上传初始化缺少 object".into()))?;
    let callback = plan
        .callback
        .ok_or_else(|| BackendError::Message("上传初始化缺少 callback".into()))?;

    let token: UploadTokenResponse = resolver
        .request(app, MountApiRequest::UploadToken {})
        .await?;

    let upload_id = format!("mount-{}", uuid::Uuid::new_v4());
    upload_to_oss_internal(
        app.clone(),
        upload_id,
        local_path.to_string(),
        bucket,
        object,
        token.endpoint,
        token.access_key_id,
        token.access_key_secret,
        token.security_token,
        callback.callback,
        callback.callback_var,
        None,
        None,
        UploadHooks::default(),
    )
    .await
    .map_err(|err| BackendError::Message(format!("OSS 上传失败：{err}")))?;

    Ok(())
}

fn non_empty(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn parse_sign_check(raw: &str) -> Result<(u64, u64), BackendError> {
    let (start, end) = raw
        .split_once('-')
        .ok_or_else(|| BackendError::Message(format!("无效的 sign_check：{raw}")))?;
    let start = start
        .parse::<u64>()
        .map_err(|_| BackendError::Message(format!("无效的 sign_check：{raw}")))?;
    let end = end
        .parse::<u64>()
        .map_err(|_| BackendError::Message(format!("无效的 sign_check：{raw}")))?;
    Ok((start, end))
}

fn temp_dir() -> PathBuf {
    std::env::temp_dir().join("oof-plus-mount")
}

/// 可写文件句柄：请求体先写本地临时文件，`flush` 时整份上传到云端。
pub struct WriteFile {
    backend: Arc<dyn CloudBackend>,
    parent_cid: String,
    name: String,
    temp_path: PathBuf,
    file: Option<tokio::fs::File>,
    written: u64,
    /// 覆盖写时记录被替换的旧文件 id，上传成功后删除。
    existing_id: Option<String>,
    uploaded: bool,
    /// 上传成功后让父目录缓存失效，避免紧接着的 metadata 读到旧列表。
    invalidator: Option<Invalidator>,
}

impl std::fmt::Debug for WriteFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteFile")
            .field("name", &self.name)
            .field("written", &self.written)
            .finish()
    }
}

impl WriteFile {
    pub async fn create(
        backend: Arc<dyn CloudBackend>,
        parent_cid: String,
        name: String,
        existing_id: Option<String>,
        invalidator: Option<Invalidator>,
    ) -> FsResult<Self> {
        tokio::fs::create_dir_all(temp_dir())
            .await
            .map_err(|_| FsError::GeneralFailure)?;
        let temp_path = temp_dir().join(format!("put-{}", uuid::Uuid::new_v4()));
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)
            .await
            .map_err(|err| {
                log::warn!("[挂载] 创建临时文件失败：{}", err);
                FsError::GeneralFailure
            })?;

        Ok(Self {
            backend,
            parent_cid,
            name,
            temp_path,
            file: Some(file),
            written: 0,
            existing_id,
            uploaded: false,
            invalidator,
        })
    }

    async fn write_all(&mut self, data: &[u8]) -> FsResult<()> {
        let Some(file) = self.file.as_mut() else {
            return Err(FsError::Forbidden);
        };
        use tokio::io::AsyncWriteExt;
        file.write_all(data)
            .await
            .map_err(|_| FsError::GeneralFailure)?;
        self.written += data.len() as u64;
        Ok(())
    }

    async fn upload(&mut self) -> FsResult<()> {
        if self.uploaded {
            return Ok(());
        }
        // 先关闭文件句柄，确保内容全部落盘。
        if let Some(mut file) = self.file.take() {
            use tokio::io::AsyncWriteExt;
            file.flush().await.map_err(|_| FsError::GeneralFailure)?;
            drop(file);
        }

        let local_path = self.temp_path.to_string_lossy().to_string();
        self.backend
            .upload_file(&local_path, &self.parent_cid, &self.name)
            .await
            .map_err(super::download::map_backend_error)?;

        // 覆盖写：删掉旧版本，避免出现同名两份。
        if let Some(old_id) = self.existing_id.take() {
            let old_name = self.name.clone();
            let backend = self.backend.clone();
            let _ = backend.delete(vec![old_id]).await;
            log::debug!("[挂载] 覆盖写已删除旧版本 name={}", old_name);
        }

        if let Some(invalidate) = self.invalidator.as_ref() {
            invalidate(&self.parent_cid);
        }

        self.uploaded = true;
        let _ = tokio::fs::remove_file(&self.temp_path).await;
        Ok(())
    }
}

impl Drop for WriteFile {
    fn drop(&mut self) {
        if !self.uploaded {
            let path = self.temp_path.clone();
            std::thread::spawn(move || {
                let _ = std::fs::remove_file(path);
            });
        }
    }
}

impl DavFile for WriteFile {
    fn metadata(&'_ mut self) -> FsFuture<'_, Box<dyn dav_server::fs::DavMetaData>> {
        let meta = CloudMeta::new(self.written, false, 0);
        Box::pin(async move { Ok(Box::new(meta) as Box<dyn dav_server::fs::DavMetaData>) })
    }

    fn write_buf(&'_ mut self, mut buf: Box<dyn Buf + Send>) -> FsFuture<'_, ()> {
        let mut data = vec![0u8; buf.remaining()];
        buf.copy_to_slice(&mut data);
        Box::pin(async move { self.write_all(&data).await })
    }

    fn write_bytes(&'_ mut self, buf: Bytes) -> FsFuture<'_, ()> {
        Box::pin(async move { self.write_all(&buf).await })
    }

    fn read_bytes(&'_ mut self, _count: usize) -> FsFuture<'_, Bytes> {
        Box::pin(async { Err(FsError::Forbidden) })
    }

    fn seek(&'_ mut self, pos: SeekFrom) -> FsFuture<'_, u64> {
        Box::pin(async move {
            let target = match pos {
                SeekFrom::Start(offset) => offset,
                SeekFrom::End(offset) => self.written.saturating_add_signed(offset),
                SeekFrom::Current(offset) => self.written.saturating_add_signed(offset),
            };
            // 云端文件不支持随机写：只允许 seek 到当前位置（客户端常见的无意义 seek）。
            if target == self.written {
                return Ok(self.written);
            }
            Err(FsError::Forbidden)
        })
    }

    fn flush(&'_ mut self) -> FsFuture<'_, ()> {
        Box::pin(async move { self.upload().await })
    }
}
