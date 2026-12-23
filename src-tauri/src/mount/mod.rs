//! 挂载模块：把 115 网盘里的一个文件夹通过本地 WebDAV 服务挂载成系统文件夹。
//!
//! | 子模块 | 职责 |
//! |--------|------|
//! | `backend`  | 云端操作抽象 + 测试用内存实现 |
//! | `bridge`   | 前端桥接：事件 + oneshot 等待 + 超时 |
//! | `fs`       | `dav-server` 文件系统实现，路径 → cid 解析与缓存 |
//! | `download` | GET / HEAD：直链流式读取、Range、直链缓存 |
//! | `upload`   | PUT：临时文件 + 复用 OSS 直传 |
//! | `server`   | hyper 1 + DavHandler，Basic 认证与优雅启停 |
//! | `fuse`     | FUSE 适配器（Linux）：同一个 `CloudFs` 挂成真实本地目录 |
//! | `platform` | 各平台一键挂载 / 卸载、Windows 环境修复 |
//!
//! 应用启动时按设置自动启动：`init` 里读一次 pinia 的 `mountSetting`，并 watch
//! 后续变更（与日志等级同步同一套写法）。

pub mod backend;
pub mod bridge;
pub mod download;
pub mod fs;
pub mod fuse;
pub mod platform;
pub mod server;
pub mod upload;

use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tauri::{App, AppHandle, Manager};
use tauri_plugin_pinia::ManagerExt as PiniaManagerExt;

use backend::CloudBackend;
use bridge::{BridgeBackend, MountApiResolver};
use fs::CloudFs;
use fuse::FuseMount;
use server::{DavServerConfig, RunningServer};

/// 挂载根目录时展示的默认名称。
const ROOT_MOUNT_NAME: &str = "根目录";

/// 前端传入的挂载配置。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountConfig {
    /// 要挂载的 115 目录 cid。
    pub cid: String,
    #[serde(default)]
    pub name: String,
    /// 端口，0 或缺失时用默认 11500。
    #[serde(default)]
    pub port: u16,
    #[serde(default)]
    pub allow_lan: bool,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    /// 挂载方式：`fuse`（Linux 默认）或 `webdav`。
    #[serde(default)]
    pub mode: String,
    /// FUSE 挂载点，留空时根目录用 `~/115`，子文件夹用 `~/115/<名称>`。
    #[serde(default)]
    pub fuse_path: String,
}

/// 挂载方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MountMode {
    WebDav,
    Fuse,
}

impl MountMode {
    fn as_str(self) -> &'static str {
        match self {
            Self::WebDav => "webdav",
            Self::Fuse => "fuse",
        }
    }
}

impl MountConfig {
    fn normalized(mut self) -> Self {
        self.cid = bridge::normalize_cid(&self.cid);
        if self.port == 0 {
            self.port = server::DEFAULT_PORT;
        }
        if self.username.trim().is_empty() {
            self.username = "115plus".to_string();
        }
        if self.name.trim().is_empty() {
            // 根目录没有可读名字，用固定文案，避免挂载状态和挂载点变成 “0”。
            self.name = if self.cid == backend::ROOT_CID {
                ROOT_MOUNT_NAME.to_string()
            } else {
                self.cid.clone()
            };
        }
        self
    }

    /// 解析挂载方式：未指定时 Linux 默认 FUSE，其它平台 WebDAV。
    fn mode(&self) -> MountMode {
        match self.mode.as_str() {
            "fuse" => MountMode::Fuse,
            "webdav" => MountMode::WebDav,
            _ if cfg!(target_os = "linux") => MountMode::Fuse,
            _ => MountMode::WebDav,
        }
    }

    /// FUSE 挂载点：留空时根目录直接挂到 `~/115`，子文件夹挂到 `~/115/<名称>`。
    fn fuse_mount_point(&self) -> std::path::PathBuf {
        let configured = self.fuse_path.trim();
        if !configured.is_empty() {
            return std::path::PathBuf::from(expand_home(configured));
        }
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        self.fuse_mount_point_under(std::path::Path::new(&home))
    }

    fn fuse_mount_point_under(&self, home: &std::path::Path) -> std::path::PathBuf {
        let base = home.join("115");
        if self.cid == backend::ROOT_CID {
            return base;
        }
        let name = if self.name.trim().is_empty() {
            self.cid.as_str()
        } else {
            self.name.trim()
        };
        base.join(sanitize_name(name))
    }
}

fn expand_home(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        return format!("{home}/{rest}");
    }
    path.to_string()
}

/// 去掉不能出现在文件名里的字符。
fn sanitize_name(name: &str) -> String {
    name.chars()
        .map(|ch| match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            other => other,
        })
        .collect()
}

/// 挂载状态快照，前端据此展示按钮与地址。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MountStatus {
    pub running: bool,
    /// `fuse` 或 `webdav`。
    pub mode: String,
    /// WebDAV 地址（FUSE 模式下为空）。
    pub url: String,
    /// FUSE 挂载点（WebDAV 模式下为空）。
    pub path: String,
    pub port: u16,
    pub cid: String,
    pub name: String,
    pub allow_lan: bool,
    /// 允许局域网访问时，可以直接在其它设备上使用的地址。
    pub lan_url: Option<String>,
    /// 需要提示用户的情况（例如 FUSE 不可用时自动回退 WebDAV）。
    pub warning: Option<String>,
}

impl MountStatus {
    fn stopped() -> Self {
        Self {
            running: false,
            mode: String::new(),
            url: String::new(),
            path: String::new(),
            port: 0,
            cid: String::new(),
            name: String::new(),
            allow_lan: false,
            lan_url: None,
            warning: None,
        }
    }
}

struct MountRuntime {
    server: Option<RunningServer>,
    fuse: Option<FuseMount>,
    mode: MountMode,
    config: MountConfig,
    warning: Option<String>,
}

/// 挂载运行态。
pub struct MountState {
    runtime: Mutex<Option<MountRuntime>>,
}

impl Default for MountState {
    fn default() -> Self {
        Self::new()
    }
}

impl MountState {
    pub fn new() -> Self {
        Self {
            runtime: Mutex::new(None),
        }
    }

    fn status(&self) -> MountStatus {
        let guard = match self.runtime.lock() {
            Ok(guard) => guard,
            Err(_) => return MountStatus::stopped(),
        };
        match guard.as_ref() {
            Some(runtime) => MountStatus {
                running: true,
                mode: runtime.mode.as_str().to_string(),
                url: runtime
                    .server
                    .as_ref()
                    .map(|server| server.url().to_string())
                    .unwrap_or_default(),
                path: runtime
                    .fuse
                    .as_ref()
                    .map(|mount| mount.mount_point().display().to_string())
                    .unwrap_or_default(),
                port: runtime
                    .server
                    .as_ref()
                    .map(|server| server.port())
                    .unwrap_or(0),
                cid: runtime.config.cid.clone(),
                name: runtime.config.name.clone(),
                allow_lan: runtime.config.allow_lan,
                lan_url: runtime
                    .server
                    .as_ref()
                    .filter(|_| runtime.config.allow_lan)
                    .map(|server| server.url().to_string()),
                warning: runtime.warning.clone(),
            },
            None => MountStatus::stopped(),
        }
    }

    fn take(&self) -> Option<MountRuntime> {
        self.runtime.lock().ok().and_then(|mut guard| guard.take())
    }

    fn current_config(&self) -> Option<MountConfig> {
        self.runtime
            .lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(|runtime| runtime.config.clone()))
    }
}

fn same_config(a: &MountConfig, b: &MountConfig) -> bool {
    a.cid == b.cid
        && a.port == b.port
        && a.allow_lan == b.allow_lan
        && a.username == b.username
        && a.password == b.password
        && a.mode == b.mode
        && a.fuse_path == b.fuse_path
}

async fn stop_runtime(state: &MountState) {
    if let Some(runtime) = state.take() {
        if let Some(server) = runtime.server {
            log::info!("[挂载] 停止 WebDAV 服务 {}", server.url());
            server.shutdown().await;
        }
        if let Some(fuse) = runtime.fuse {
            log::info!("[挂载] 卸载 FUSE {}", fuse.mount_point().display());
            fuse.unmount();
        }
    }
}

async fn start_runtime(app: &AppHandle, config: MountConfig) -> Result<MountStatus, String> {
    let config = config.normalized();
    let resolver = app
        .try_state::<Arc<MountApiResolver>>()
        .map(|state| state.inner().clone())
        .ok_or_else(|| "挂载接口协调器尚未初始化".to_string())?;

    let backend: Arc<dyn CloudBackend> = Arc::new(BridgeBackend::new(app.clone(), resolver));
    let client = download::build_http_client(app);
    let fs = Arc::new(CloudFs::new(backend, config.cid.clone(), client));

    let mut warning = None;
    let mut mode = config.mode();

    // FUSE 不可用（没有 /dev/fuse、没装 fuse3、非 Linux）时自动回退 WebDAV。
    if mode == MountMode::Fuse
        && let Err(reason) = fuse::check_available()
    {
        log::warn!("[挂载] FUSE 不可用，回退 WebDAV：{}", reason);
        warning = Some(format!("FUSE 不可用（{reason}），已改为 WebDAV 方式"));
        mode = MountMode::WebDav;
    }

    let (server, fuse) = match mode {
        MountMode::Fuse => {
            let mount_point = config.fuse_mount_point();
            let mount = fuse::mount(fs, mount_point)?;
            (None, Some(mount))
        }
        MountMode::WebDav => {
            let server = server::start(
                (*fs).clone(),
                DavServerConfig {
                    port: config.port,
                    allow_lan: config.allow_lan,
                    username: config.username.clone(),
                    password: config.password.clone(),
                },
            )
            .await?;
            (Some(server), None)
        }
    };

    log::info!(
        "[挂载] 已就绪 cid={} 名称={} 方式={} 地址={}",
        config.cid,
        config.name,
        mode.as_str(),
        server
            .as_ref()
            .map(|server| server.url().to_string())
            .or_else(|| fuse
                .as_ref()
                .map(|mount| mount.mount_point().display().to_string()))
            .unwrap_or_default()
    );

    let status = MountStatus {
        running: true,
        mode: mode.as_str().to_string(),
        url: server
            .as_ref()
            .map(|server| server.url().to_string())
            .unwrap_or_default(),
        path: fuse
            .as_ref()
            .map(|mount| mount.mount_point().display().to_string())
            .unwrap_or_default(),
        port: server.as_ref().map(|server| server.port()).unwrap_or(0),
        cid: config.cid.clone(),
        name: config.name.clone(),
        allow_lan: config.allow_lan,
        lan_url: server
            .as_ref()
            .filter(|_| config.allow_lan)
            .map(|server| server.url().to_string()),
        warning: warning.clone(),
    };

    let state = app.state::<MountState>();
    if let Ok(mut guard) = state.runtime.lock() {
        *guard = Some(MountRuntime {
            server,
            fuse,
            mode,
            config,
            warning,
        });
    }

    Ok(status)
}

/// 启动挂载（已在运行时按新配置重启）。
#[tauri::command]
pub async fn mount_start(
    app: AppHandle,
    config: MountConfig,
    state: tauri::State<'_, MountState>,
) -> Result<MountStatus, String> {
    stop_runtime(&state).await;
    start_runtime(&app, config).await
}

/// 停止挂载。
#[tauri::command]
pub async fn mount_stop(state: tauri::State<'_, MountState>) -> Result<(), String> {
    stop_runtime(&state).await;
    Ok(())
}

/// 检查当前环境能否使用 FUSE 挂载。
#[tauri::command]
pub async fn mount_fuse_available() -> Result<(), String> {
    fuse::check_available()
}

/// 读取当前挂载状态。
#[tauri::command]
pub async fn mount_get_status(state: tauri::State<'_, MountState>) -> Result<MountStatus, String> {
    Ok(state.status())
}

/// pinia `setting` store 里 `mountSetting` 的投影。
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MountSettingState {
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    cid: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    port: u16,
    #[serde(default)]
    allow_lan: bool,
    #[serde(default)]
    username: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    mode: String,
    #[serde(default)]
    fuse_path: String,
}

impl Default for MountSettingState {
    fn default() -> Self {
        Self {
            enabled: false,
            cid: String::new(),
            name: String::new(),
            port: server::DEFAULT_PORT,
            allow_lan: false,
            username: String::new(),
            password: String::new(),
            mode: String::new(),
            fuse_path: String::new(),
        }
    }
}

impl MountSettingState {
    fn to_config(&self) -> MountConfig {
        MountConfig {
            cid: self.cid.clone(),
            name: self.name.clone(),
            port: self.port,
            allow_lan: self.allow_lan,
            username: self.username.clone(),
            password: self.password.clone(),
            mode: self.mode.clone(),
            fuse_path: self.fuse_path.clone(),
        }
        .normalized()
    }
}

/// 按设置让运行态收敛到目标状态：开启则启动，关闭则停止。
async fn reconcile(app: AppHandle, setting: MountSettingState) {
    let state = app.state::<MountState>();

    if !setting.enabled || setting.cid.trim().is_empty() {
        stop_runtime(&state).await;
        return;
    }

    let config = setting.to_config();
    if let Some(current) = state.current_config()
        && same_config(&current, &config)
    {
        return;
    }

    stop_runtime(&state).await;
    if let Err(err) = start_runtime(&app, config).await {
        log::error!("[挂载] 按设置自动启动失败：{}", err);
    }
}

fn reconcile_async(app: AppHandle, setting: MountSettingState) {
    tauri::async_runtime::spawn(async move {
        reconcile(app, setting).await;
    });
}

/// 读取设置并监听变更，实现「应用启动时自动挂载」。
fn bind_mount_to_setting_store(app: &App) -> tauri_plugin_pinia::Result<()> {
    let app = app.handle().clone();
    app.with_store("setting", |store| {
        let initial: MountSettingState = store.get_or("mountSetting", MountSettingState::default());
        reconcile_async(app.clone(), initial);

        store.watch(|app| {
            let setting: MountSettingState =
                app.pinia()
                    .get_or("setting", "mountSetting", MountSettingState::default());
            reconcile_async(app.clone(), setting);
            Ok(())
        });
    })?;

    Ok(())
}

/// 初始化挂载模块：注册状态与桥接协调器，并按设置自动启动。
pub fn init(app: &App) {
    app.manage(Arc::new(MountApiResolver::new()));
    app.manage(MountState::new());

    if let Err(err) = bind_mount_to_setting_store(app) {
        log::warn!("[挂载] 监听挂载设置失败：{}", err);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    fn config(cid: &str) -> MountConfig {
        MountConfig {
            cid: cid.to_string(),
            name: String::new(),
            port: 0,
            allow_lan: false,
            username: String::new(),
            password: String::new(),
            mode: String::new(),
            fuse_path: String::new(),
        }
    }

    #[test]
    fn root_without_name_uses_folder_label() {
        let config = config("0").normalized();
        assert_eq!(config.cid, "0");
        assert_eq!(config.name, ROOT_MOUNT_NAME);
    }

    #[test]
    fn root_mounts_under_home_115() {
        let config = config("0").normalized();
        assert_eq!(
            config.fuse_mount_point_under(Path::new("/home/tester")),
            Path::new("/home/tester/115")
        );
    }

    #[test]
    fn subfolder_without_name_falls_back_to_cid() {
        let config = config("123456").normalized();
        assert_eq!(config.name, "123456");
        assert_eq!(
            config.fuse_mount_point_under(Path::new("/home/tester")),
            Path::new("/home/tester/115/123456")
        );
    }

    #[test]
    fn configured_fuse_path_wins_over_default() {
        let mut config = config("0");
        config.fuse_path = "/mnt/115".to_string();
        assert_eq!(
            config.normalized().fuse_mount_point(),
            std::path::PathBuf::from("/mnt/115")
        );
    }
}
