//! 挂载后端抽象。
//!
//! WebDAV 文件系统只依赖 [`CloudBackend`] 这一层接口，生产实现走前端桥接
//! （见 `bridge.rs`），测试用内存实现 [`MemoryBackend`]，两者行为约定一致。

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

pub type BackendFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BackendError>> + Send + 'a>>;

/// 后端调用错误。WebDAV 层会把它映射为对应的 HTTP 状态码。
#[derive(Debug, Clone)]
pub enum BackendError {
    /// 云端明确返回“不存在”。
    NotFound(String),
    /// 云端明确返回“已存在 / 名称冲突”。
    Exists(String),
    /// 其它错误，消息直接透传给日志与 5xx 响应。
    Message(String),
}

impl std::fmt::Display for BackendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(msg) => write!(f, "未找到：{msg}"),
            Self::Exists(msg) => write!(f, "已存在：{msg}"),
            Self::Message(msg) => write!(f, "{msg}"),
        }
    }
}

/// 目录项 / 文件项的统一投影。
#[derive(Debug, Clone)]
pub struct CloudItem {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub is_dir: bool,
    /// 下载所需的 pick_code，仅文件有意义。
    pub pick_code: String,
    /// 修改时间（unix 秒），未知时为 0。
    pub modified: u64,
}

/// 下载直链及其绑定的 User-Agent。
///
/// 115 的直链与申请直链时使用的 User-Agent 绑定，CDN 会校验；用别的 UA 请求会被
/// 拒绝（403）。所以直链必须和它的 UA 一起传递，不能分开使用。
#[derive(Debug, Clone, Default)]
pub struct DownloadTarget {
    pub url: String,
    /// 申请直链时使用的 UA；为空时调用方回退到默认浏览器 UA。
    pub user_agent: String,
}

/// 内存后端的默认下载 UA（真实链路里由前端提供 `navigator.userAgent`）。
pub const MEMORY_USER_AGENT: &str = "MemoryBackend/1.0 (115-plus-desktop test)";

/// 挂载点背后的云端操作集合。
pub trait CloudBackend: Send + Sync {
    /// 列出目录下的全部条目（实现方负责分页拉全）。
    fn list<'a>(&'a self, cid: &'a str) -> BackendFuture<'a, Vec<CloudItem>>;

    /// 获取文件下载直链（含绑定的 UA）。
    fn download_url<'a>(&'a self, pick_code: &'a str) -> BackendFuture<'a, DownloadTarget>;

    /// 新建目录，返回新目录 id。
    fn mkdir<'a>(&'a self, parent_cid: &'a str, name: &'a str) -> BackendFuture<'a, String>;

    /// 删除文件或目录（删除文件夹时云端递归删除）。
    fn delete<'a>(&'a self, ids: Vec<String>) -> BackendFuture<'a, ()>;

    /// 重命名。
    fn rename<'a>(&'a self, id: &'a str, new_name: &'a str) -> BackendFuture<'a, ()>;

    /// 移动到目标目录（保持文件名）。
    fn move_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()>;

    /// 复制到目标目录（保持文件名）。
    fn copy_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()>;

    /// 把本地文件上传到指定目录。
    fn upload_file<'a>(
        &'a self,
        local_path: &'a str,
        target_cid: &'a str,
        file_name: &'a str,
    ) -> BackendFuture<'a, ()>;
}

fn ok<T: Send + 'static>(value: T) -> BackendFuture<'static, T> {
    Box::pin(async move { Ok(value) })
}

fn err<T: Send + 'static>(error: BackendError) -> BackendFuture<'static, T> {
    Box::pin(async move { Err(error) })
}

/// 根目录 id 约定：115 的根目录是 `"0"`。
pub const ROOT_CID: &str = "0";

#[derive(Debug, Clone)]
struct MemoryNode {
    id: String,
    parent: String,
    name: String,
    is_dir: bool,
    data: Vec<u8>,
    modified: u64,
}

#[derive(Debug, Default)]
struct MemoryState {
    nodes: HashMap<String, MemoryNode>,
    next_id: u64,
}

/// 纯内存实现：用于协议级集成测试，不依赖 115 账号。
pub struct MemoryBackend {
    state: Mutex<MemoryState>,
    /// 下载直链前缀。设置后 `download_url` 返回 `{prefix}{pick_code}`。
    download_base: Mutex<Option<String>>,
}

impl Default for MemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryBackend {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(MemoryState {
                nodes: HashMap::new(),
                next_id: 1,
            }),
            download_base: Mutex::new(None),
        }
    }

    /// 设置下载直链前缀，测试里指向本地 HTTP 服务。
    pub fn set_download_base(&self, base: Option<String>) {
        *self.download_base.lock().unwrap() = base;
    }

    /// 直接往内存文件系统里放一个目录（测试准备数据用）。
    pub fn insert_dir(&self, parent: &str, name: &str) -> String {
        self.insert(parent, name, true, Vec::new())
    }

    /// 直接往内存文件系统里放一个文件（测试准备数据用）。
    pub fn insert_file(&self, parent: &str, name: &str, data: Vec<u8>) -> String {
        self.insert(parent, name, false, data)
    }

    /// 读取内存文件内容（测试断言用）。
    pub fn read_file(&self, name: &str) -> Option<Vec<u8>> {
        let state = self.state.lock().unwrap();
        state
            .nodes
            .values()
            .find(|node| !node.is_dir && node.name == name)
            .map(|node| node.data.clone())
    }

    /// 按条目 id 读取内容（测试里的本地 CDN mock 用它出字节）。
    pub fn read_by_id(&self, id: &str) -> Option<Vec<u8>> {
        let state = self.state.lock().unwrap();
        state
            .nodes
            .get(id)
            .filter(|node| !node.is_dir)
            .map(|node| node.data.clone())
    }

    /// 目录下所有条目名称（测试断言用）。
    pub fn child_names(&self, cid: &str) -> Vec<String> {
        let state = self.state.lock().unwrap();
        let mut names: Vec<String> = state
            .nodes
            .values()
            .filter(|node| node.parent == cid)
            .map(|node| node.name.clone())
            .collect();
        names.sort();
        names
    }

    fn insert(&self, parent: &str, name: &str, is_dir: bool, data: Vec<u8>) -> String {
        let mut state = self.state.lock().unwrap();
        let id = format!("id{}", state.next_id);
        state.next_id += 1;
        state.nodes.insert(
            id.clone(),
            MemoryNode {
                id: id.clone(),
                parent: parent.to_string(),
                name: name.to_string(),
                is_dir,
                data,
                modified: 1_700_000_000,
            },
        );
        id
    }

    fn find_child<'a>(state: &'a MemoryState, parent: &str, name: &str) -> Option<&'a MemoryNode> {
        state
            .nodes
            .values()
            .find(|node| node.parent == parent && node.name == name)
    }

    fn remove_recursive(state: &mut MemoryState, id: &str) {
        let children: Vec<String> = state
            .nodes
            .values()
            .filter(|node| node.parent == id)
            .map(|node| node.id.clone())
            .collect();
        for child in children {
            Self::remove_recursive(state, &child);
        }
        state.nodes.remove(id);
    }

    fn copy_recursive(state: &mut MemoryState, id: &str, parent: &str, name: &str) -> String {
        let source = match state.nodes.get(id) {
            Some(node) => node.clone(),
            None => return String::new(),
        };
        let new_id = format!("id{}", state.next_id);
        state.next_id += 1;
        state.nodes.insert(
            new_id.clone(),
            MemoryNode {
                id: new_id.clone(),
                parent: parent.to_string(),
                name: name.to_string(),
                is_dir: source.is_dir,
                data: source.data.clone(),
                modified: source.modified,
            },
        );
        let children: Vec<(String, String)> = state
            .nodes
            .values()
            .filter(|node| node.parent == id)
            .map(|node| (node.id.clone(), node.name.clone()))
            .collect();
        for (child_id, child_name) in children {
            Self::copy_recursive(state, &child_id, &new_id, &child_name);
        }
        new_id
    }
}

impl CloudBackend for MemoryBackend {
    fn list<'a>(&'a self, cid: &'a str) -> BackendFuture<'a, Vec<CloudItem>> {
        let state = self.state.lock().unwrap();
        if cid != ROOT_CID && !state.nodes.contains_key(cid) {
            return err(BackendError::NotFound(format!("目录 {cid}")));
        }
        let mut items: Vec<CloudItem> = state
            .nodes
            .values()
            .filter(|node| node.parent == cid)
            .map(|node| CloudItem {
                id: node.id.clone(),
                name: node.name.clone(),
                size: node.data.len() as u64,
                is_dir: node.is_dir,
                pick_code: if node.is_dir {
                    String::new()
                } else {
                    node.id.clone()
                },
                modified: node.modified,
            })
            .collect();
        items.sort_by(|a, b| a.name.cmp(&b.name));
        ok(items)
    }

    fn download_url<'a>(&'a self, pick_code: &'a str) -> BackendFuture<'a, DownloadTarget> {
        let base = self.download_base.lock().unwrap().clone();
        match base {
            Some(base) => ok(DownloadTarget {
                url: format!("{}/{}", base.trim_end_matches('/'), pick_code),
                user_agent: MEMORY_USER_AGENT.to_string(),
            }),
            None => err(BackendError::Message("内存后端未配置下载服务".into())),
        }
    }

    fn mkdir<'a>(&'a self, parent_cid: &'a str, name: &'a str) -> BackendFuture<'a, String> {
        let mut state = self.state.lock().unwrap();
        if Self::find_child(&state, parent_cid, name).is_some() {
            return err(BackendError::Exists(name.to_string()));
        }
        let id = format!("id{}", state.next_id);
        state.next_id += 1;
        state.nodes.insert(
            id.clone(),
            MemoryNode {
                id: id.clone(),
                parent: parent_cid.to_string(),
                name: name.to_string(),
                is_dir: true,
                data: Vec::new(),
                modified: 1_700_000_000,
            },
        );
        ok(id)
    }

    fn delete<'a>(&'a self, ids: Vec<String>) -> BackendFuture<'a, ()> {
        let mut state = self.state.lock().unwrap();
        if let Some(missing) = ids.iter().find(|id| !state.nodes.contains_key(*id)) {
            return err(BackendError::NotFound(missing.clone()));
        }
        for id in ids {
            Self::remove_recursive(&mut state, &id);
        }
        ok(())
    }

    fn rename<'a>(&'a self, id: &'a str, new_name: &'a str) -> BackendFuture<'a, ()> {
        let mut state = self.state.lock().unwrap();
        let parent = match state.nodes.get(id) {
            Some(node) => node.parent.clone(),
            None => return err(BackendError::NotFound(id.to_string())),
        };
        if let Some(existing) = Self::find_child(&state, &parent, new_name)
            && existing.id != id
        {
            return err(BackendError::Exists(new_name.to_string()));
        }
        if let Some(node) = state.nodes.get_mut(id) {
            node.name = new_name.to_string();
        }
        ok(())
    }

    fn move_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()> {
        let mut state = self.state.lock().unwrap();
        for id in &ids {
            if !state.nodes.contains_key(id) {
                return err(BackendError::NotFound(id.clone()));
            }
        }
        for id in ids {
            if let Some(node) = state.nodes.get_mut(&id) {
                node.parent = to_cid.to_string();
            }
        }
        ok(())
    }

    fn copy_to<'a>(&'a self, ids: Vec<String>, to_cid: &'a str) -> BackendFuture<'a, ()> {
        let mut state = self.state.lock().unwrap();
        for id in &ids {
            let name = match state.nodes.get(id) {
                Some(node) => node.name.clone(),
                None => return err(BackendError::NotFound(id.clone())),
            };
            Self::copy_recursive(&mut state, id, to_cid, &name);
        }
        ok(())
    }

    fn upload_file<'a>(
        &'a self,
        local_path: &'a str,
        target_cid: &'a str,
        file_name: &'a str,
    ) -> BackendFuture<'a, ()> {
        let data = match std::fs::read(local_path) {
            Ok(data) => data,
            Err(io_err) => {
                return err(BackendError::Message(format!(
                    "读取本地文件失败 {local_path}: {io_err}"
                )));
            }
        };
        let mut state = self.state.lock().unwrap();
        let existing = Self::find_child(&state, target_cid, file_name).map(|node| node.id.clone());
        if let Some(id) = existing {
            state.nodes.remove(&id);
        }
        let id = format!("id{}", state.next_id);
        state.next_id += 1;
        state.nodes.insert(
            id.clone(),
            MemoryNode {
                id,
                parent: target_cid.to_string(),
                name: file_name.to_string(),
                is_dir: false,
                data,
                modified: 1_700_000_000,
            },
        );
        ok(())
    }
}

/// 供运行期共享的后端句柄。
pub type SharedBackend = Arc<dyn CloudBackend>;
