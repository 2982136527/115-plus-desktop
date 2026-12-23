//! 一键挂载 / 卸载：把本地 WebDAV 地址交给各平台的系统能力。
//!
//! - Windows：`net use <盘符>: \\127.0.0.1@<端口>\DavWWWRoot`（失败回退 `http://` 形式）
//! - macOS：`osascript -e 'mount volume "http://127.0.0.1:<端口>/"'`
//! - Linux：`gio mount dav://127.0.0.1:<端口>/`
//!
//! 失败时返回给用户可读的原因与手动挂载提示，UI 直接展示。

use serde::Serialize;

/// 挂载 / 卸载结果，UI 据此展示成功、失败原因与手动挂载地址。
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MountResult {
    pub ok: bool,
    pub message: String,
    /// 挂载地址（`http://127.0.0.1:11500/`）。
    pub url: String,
    /// Windows 盘符或 macOS / Linux 的挂载位置，失败时为空。
    pub location: String,
}

impl MountResult {
    fn success(
        url: impl Into<String>,
        location: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            ok: true,
            message: message.into(),
            url: url.into(),
            location: location.into(),
        }
    }

    fn failure(url: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            ok: false,
            message: message.into(),
            url: url.into(),
            location: String::new(),
        }
    }
}

/// 执行外部命令并收集输出；非零退出码视为失败。
fn run(program: &str, args: &[&str]) -> Result<String, String> {
    log::info!("[挂载] 执行命令 {} {:?}", program, args);
    let mut command = std::process::Command::new(program);
    command.args(args);
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        // CREATE_NO_WINDOW：避免弹出控制台窗口。
        command.creation_flags(0x0800_0000);
    }

    let output = command
        .output()
        .map_err(|err| format!("无法执行 {program}：{err}"))?;
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();

    if output.status.success() {
        Ok(if stdout.is_empty() { stderr } else { stdout })
    } else {
        Err(if stderr.is_empty() { stdout } else { stderr })
    }
}

/// 从 `http://127.0.0.1:11500/` 解析出端口。
#[allow(dead_code)]
fn port_of(url: &str) -> Option<u16> {
    url.rsplit(':')
        .next()
        .and_then(|tail| tail.split('/').next())
        .and_then(|port| port.parse::<u16>().ok())
}

/// 把 http 地址换成各平台 WebDAV 客户端使用的 dav 形式。
fn dav_url(url: &str) -> String {
    url.replacen("http://", "dav://", 1)
}

#[tauri::command]
pub async fn mount_to_local(url: String, drive: Option<String>) -> MountResult {
    let url = url.trim().to_string();
    if url.is_empty() {
        return MountResult::failure("", "挂载地址为空，请先启动服务");
    }

    #[cfg(target_os = "windows")]
    {
        mount_windows(&url, drive)
    }
    #[cfg(target_os = "macos")]
    {
        let _ = drive;
        mount_macos(&url)
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = drive;
        mount_linux(&url)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = drive;
        MountResult::failure(
            url,
            "当前平台暂不支持一键挂载，请使用 WebDAV 客户端手动连接",
        )
    }
}

#[tauri::command]
pub async fn mount_unmount_local(url: String, drive: Option<String>) -> MountResult {
    let url = url.trim().to_string();

    #[cfg(target_os = "windows")]
    {
        unmount_windows(&url, drive)
    }
    #[cfg(target_os = "macos")]
    {
        let _ = drive;
        unmount_macos(&url)
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        let _ = drive;
        unmount_linux(&url)
    }
    #[cfg(not(any(windows, unix)))]
    {
        let _ = drive;
        MountResult::failure(url, "当前平台暂不支持一键卸载")
    }
}

#[cfg(target_os = "windows")]
fn used_drive_letters() -> Vec<char> {
    let Ok(output) = run("net", &["use"]) else {
        return Vec::new();
    };
    output
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim_start();
            let mut chars = trimmed.chars();
            let letter = chars.next()?;
            if letter.is_ascii_alphabetic() && trimmed[1..].starts_with(':') {
                Some(letter.to_ascii_uppercase())
            } else {
                None
            }
        })
        .collect()
}

#[cfg(target_os = "windows")]
fn pick_drive(preferred: Option<String>) -> Option<char> {
    if let Some(preferred) = preferred
        && let Some(letter) = preferred.trim().chars().next()
        && letter.is_ascii_alphabetic()
    {
        return Some(letter.to_ascii_uppercase());
    }
    let used = used_drive_letters();
    ('D'..='Z')
        .rev()
        .find(|letter| !used.contains(letter))
        .or(Some('Z'))
}

#[cfg(target_os = "windows")]
fn mount_windows(url: &str, drive: Option<String>) -> MountResult {
    let Some(letter) = pick_drive(drive) else {
        return MountResult::failure(url, "没有可用的盘符");
    };
    let Some(port) = port_of(url) else {
        return MountResult::failure(url, "无法从地址中解析端口");
    };
    let target = format!("{}:", letter);
    let unc = format!("\\\\127.0.0.1@{port}\\DavWWWRoot");

    // 先试 WebDAV 重定向器支持的 UNC 形式，失败再退回普通 http 地址。
    let mut last_error = String::new();
    for address in [unc.as_str(), url] {
        match run("net", &["use", &target, address, "/persistent:no"]) {
            Ok(_) => {
                return MountResult::success(
                    url,
                    format!("{letter}:\\"),
                    format!("已挂载到 {letter}: 盘"),
                );
            }
            Err(err) => {
                log::warn!("[挂载] net use {address} 失败：{}", err);
                last_error = err;
            }
        }
    }

    MountResult::failure(
        url,
        format!(
            "挂载失败：{last_error}\n可在资源管理器中「映射网络驱动器」手动添加地址 {url}；若提示 50MB 限制，请点「修复 Windows 挂载环境」。"
        ),
    )
}

#[cfg(target_os = "windows")]
fn unmount_windows(url: &str, drive: Option<String>) -> MountResult {
    let letter = drive
        .as_deref()
        .and_then(|value| value.trim().chars().next())
        .map(|letter| letter.to_ascii_uppercase());

    if let Some(letter) = letter {
        let target = format!("{letter}:");
        return match run("net", &["use", &target, "/delete", "/y"]) {
            Ok(_) => {
                MountResult::success(url, format!("{letter}:\\"), format!("已卸载 {letter}: 盘"))
            }
            Err(err) => MountResult::failure(url, format!("卸载失败：{err}")),
        };
    }

    // 未提供盘符时尝试从 `net use` 输出里找出指向本服务的连接。
    let Ok(output) = run("net", &["use"]) else {
        return MountResult::failure(url, "卸载失败：无法读取当前网络连接");
    };
    let port = port_of(url)
        .map(|port| port.to_string())
        .unwrap_or_default();
    let remote = output
        .lines()
        .find(|line| line.contains(&port) && line.contains("DavWWWRoot"))
        .and_then(|line| line.split_whitespace().next())
        .map(|token| token.trim_end_matches(':').to_string());

    match remote {
        Some(letter_or_remote) => {
            let target = format!("{letter_or_remote}:");
            match run("net", &["use", &target, "/delete", "/y"]) {
                Ok(_) => MountResult::success(url, format!("{letter_or_remote}:\\"), "已卸载"),
                Err(err) => MountResult::failure(url, format!("卸载失败：{err}")),
            }
        }
        None => MountResult::failure(url, "没有找到对应的网络驱动器"),
    }
}

#[cfg(target_os = "macos")]
fn mount_macos(url: &str) -> MountResult {
    let script = format!("mount volume \"{url}\"");
    match run("osascript", &["-e", &script]) {
        Ok(_) => MountResult::success(url, "/Volumes".to_string(), "已挂载到 Finder 位置"),
        Err(err) => MountResult::failure(
            url,
            format!("挂载失败：{err}\n可在 Finder 中「前往 → 连接服务器」输入 {url} 手动挂载。"),
        ),
    }
}

#[cfg(target_os = "macos")]
fn unmount_macos(url: &str) -> MountResult {
    // 找到该 WebDAV 挂载点后 diskutil unmount。
    let script = format!(
        "do shell script \"for m in /Volumes/*; do if mount | grep -q \\\"$m\\\".davmount 2>/dev/null; then diskutil unmount \\\"$m\\\"; fi; done\""
    );
    match run("osascript", &["-e", &script]) {
        Ok(_) => MountResult::success(url, String::new(), "已卸载"),
        Err(_) => match run("diskutil", &["unmount", url]) {
            Ok(_) => MountResult::success(url, String::new(), "已卸载"),
            Err(err) => MountResult::failure(
                url,
                format!("卸载失败：{err}\n可在 Finder 侧边栏右键挂载点选择「推出」手动卸载。"),
            ),
        },
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn mount_linux(url: &str) -> MountResult {
    let target = dav_url(url);
    match run("gio", &["mount", &target]) {
        Ok(_) => MountResult::success(
            url,
            target.clone(),
            format!("已挂载到文件管理器（{target}）"),
        ),
        Err(err) => MountResult::failure(
            url,
            format!(
                "挂载失败：{err}\n可手动执行 `gio mount {target}`；未装 gvfs 时可安装 davfs2 后 `sudo mount -t davfs {url} /mnt/115`。"
            ),
        ),
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn unmount_linux(url: &str) -> MountResult {
    let target = dav_url(url);
    match run("gio", &["mount", "-u", &target]) {
        Ok(_) => MountResult::success(url, target, "已卸载"),
        Err(err) => MountResult::failure(url, format!("卸载失败：{err}")),
    }
}

/// 修复 Windows 上 WebDAV 挂载的常见环境问题：
/// - `WebClient` 服务未运行
/// - `BasicAuthLevel` 不为 2（不允许 http 上的 Basic 认证）
/// - `FileSizeLimitInBytes` 仍是默认 50MB（大文件读取失败）
///
/// 写注册表需要管理员权限，用 `Start-Process -Verb RunAs` 弹 UAC。
#[tauri::command]
pub async fn mount_fix_windows_env() -> MountResult {
    #[cfg(target_os = "windows")]
    {
        fix_windows_env()
    }
    #[cfg(not(target_os = "windows"))]
    {
        MountResult::failure(
            "",
            "该修复只适用于 Windows；macOS / Linux 通过 Finder 或 gio 挂载，无需修改系统设置。",
        )
    }
}

#[cfg(target_os = "windows")]
fn fix_windows_env() -> MountResult {
    use winreg::RegKey;
    use winreg::enums::{HKEY_LOCAL_MACHINE, KEY_WRITE};

    const PARAMS: &str = r"SYSTEM\CurrentControlSet\Services\WebClient\Parameters";
    let script = format!(
        "$p='HKLM:\\{PARAMS}'; \
         Set-ItemProperty -Path $p -Name BasicAuthLevel -Value 2 -Type DWord -Force; \
         Set-ItemProperty -Path $p -Name FileSizeLimitInBytes -Value 0xFFFFFFFF -Type DWord -Force; \
         Start-Service WebClient -ErrorAction SilentlyContinue; \
         Restart-Service WebClient -Force -ErrorAction SilentlyContinue; \
         Write-Output 'ok'"
    );

    // 先尝试直接写注册表；没有权限时再弹 UAC。
    let direct = (|| -> std::io::Result<()> {
        let key = RegKey::predef(HKEY_LOCAL_MACHINE).open_subkey_with_flags(PARAMS, KEY_WRITE)?;
        key.set_value("BasicAuthLevel", &2u32)?;
        key.set_value("FileSizeLimitInBytes", &0xFFFF_FFFFu32)?;
        Ok(())
    })();

    match direct {
        Ok(()) => {
            let _ = run("sc", &["start", "WebClient"]);
            MountResult::success(
                "",
                "",
                "已修复 Windows 挂载环境（BasicAuthLevel=2、文件大小限制已解除），如仍无法访问请重启资源管理器或重新挂载。",
            )
        }
        Err(err) => {
            log::info!("[挂载] 直接写注册表失败（{}），尝试提权", err);
            match run(
                "powershell",
                &[
                    "-NoProfile",
                    "-Command",
                    &format!(
                        "Start-Process powershell -Verb RunAs -Wait -ArgumentList '-NoProfile','-Command',\"{script}\""
                    ),
                ],
            ) {
                Ok(_) => MountResult::success(
                    "",
                    "",
                    "已通过管理员权限修复 Windows 挂载环境。若本次挂载失败，请先卸载再重新挂载。",
                ),
                Err(err) => MountResult::failure(
                    "",
                    format!(
                        "修复失败：{err}\n可手动以管理员身份执行：\nreg add \"HKLM\\{PARAMS}\" /v BasicAuthLevel /t REG_DWORD /d 2 /f\nreg add \"HKLM\\{PARAMS}\" /v FileSizeLimitInBytes /t REG_DWORD /d 0xffffffff /f"
                    ),
                ),
            }
        }
    }
}
