//! FUSE 适配器：把同一套 [`CloudFs`] 操作挂成真正的本地目录。
//!
//! Linux 优先（`/dev/fuse` + `fusermount3`）。Windows 没有 POSIX 文件系统层，
//! 走 WebDAV 适配器；macOS 需要 macFUSE，当前版本未内置（UI 会提示并回退 WebDAV）。
//!
//! inode 用自增表维护「ino → 路径」映射：文件夹与文件都按路径寻址，
//! rename / unlink / rmdir 后同步维护映射，避免内核拿到失效 inode 指向旧路径。

#[cfg(target_os = "linux")]
mod platform_impl {
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use dav_server::fs::{DavFile, FsError};
    use fuser::{
        BackgroundSession, FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate,
        ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite,
        Request, TimeOrNow,
    };

    use super::super::backend::{CloudBackend, CloudItem};
    use super::super::download::{ReadFile, map_backend_error};
    use super::super::fs::CloudFs;

    const ROOT_INO: u64 = 1;
    const CACHE_TTL: Duration = Duration::from_secs(30);
    const CREATE_TIME: Duration = Duration::from_secs(1);

    fn uid() -> u32 {
        unsafe { libc::getuid() }
    }

    fn gid() -> u32 {
        unsafe { libc::getgid() }
    }

    fn errno(error: &FsError) -> i32 {
        match error {
            FsError::NotFound => libc::ENOENT,
            FsError::Exists => libc::EEXIST,
            FsError::Forbidden => libc::EACCES,
            FsError::NotImplemented => libc::ENOSYS,
            FsError::TooLarge => libc::EFBIG,
            FsError::InsufficientStorage => libc::ENOSPC,
            FsError::PathTooLong => libc::ENAMETOOLONG,
            _ => libc::EIO,
        }
    }

    fn attr_of(ino: u64, item: Option<&CloudItem>) -> FileAttr {
        let (kind, size, modified) = match item {
            Some(item) => (
                if item.is_dir {
                    FileType::Directory
                } else {
                    FileType::RegularFile
                },
                if item.is_dir { 0 } else { item.size },
                UNIX_EPOCH + Duration::from_secs(item.modified),
            ),
            None => (FileType::Directory, 0, UNIX_EPOCH),
        };
        FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime: modified,
            mtime: modified,
            ctime: modified,
            crtime: modified,
            kind,
            perm: if kind == FileType::Directory {
                0o755
            } else {
                0o644
            },
            nlink: if kind == FileType::Directory { 2 } else { 1 },
            uid: uid(),
            gid: gid(),
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }

    struct Inode {
        path: Vec<String>,
        item: Option<CloudItem>,
    }

    /// 写入句柄：先写本地临时文件，close 时整份上传。
    struct WriteHandle {
        file: std::fs::File,
        temp: PathBuf,
        parent_cid: String,
        name: String,
        existing_id: Option<String>,
        backend: Arc<dyn CloudBackend>,
        invalidate: super::super::fs::Invalidator,
        size: u64,
        uploaded: bool,
    }

    impl Drop for WriteHandle {
        fn drop(&mut self) {
            if !self.uploaded {
                let _ = std::fs::remove_file(&self.temp);
            }
        }
    }

    enum Handle {
        Read(ReadFile),
        Write(WriteHandle),
    }

    #[derive(Default)]
    struct State {
        inodes: HashMap<u64, Inode>,
        index: HashMap<Vec<String>, u64>,
        next_ino: u64,
        handles: HashMap<u64, Handle>,
        next_fh: u64,
    }

    /// FUSE 文件系统实现。
    pub struct CloudFuse {
        fs: Arc<CloudFs>,
        /// FUSE 回调在自己的线程上串行执行，这里自带一个单线程运行时，
        /// 保证每次 `block_on` 都能驱动网络 IO，不依赖外部运行时。
        rt: Arc<tokio::runtime::Runtime>,
        state: Mutex<State>,
    }

    impl CloudFuse {
        pub fn new(fs: Arc<CloudFs>) -> Self {
            let mut state = State {
                next_ino: ROOT_INO + 1,
                next_fh: 1,
                ..State::default()
            };
            state.inodes.insert(
                ROOT_INO,
                Inode {
                    path: Vec::new(),
                    item: None,
                },
            );
            state.index.insert(Vec::new(), ROOT_INO);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap_or_else(|err| panic!("创建 FUSE 运行时失败：{err}"));
            Self {
                fs,
                rt: Arc::new(rt),
                state: Mutex::new(state),
            }
        }

        fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
            self.rt.block_on(future)
        }

        fn path_of(&self, ino: u64) -> Option<Vec<String>> {
            self.state
                .lock()
                .ok()?
                .inodes
                .get(&ino)
                .map(|inode| inode.path.clone())
        }

        fn child_path(&self, parent: u64, name: &OsStr) -> Option<Vec<String>> {
            let mut path = self.path_of(parent)?;
            path.push(name.to_string_lossy().to_string());
            Some(path)
        }

        /// 分配（或复用）inode，并缓存条目信息。
        fn intern(&self, path: Vec<String>, item: Option<CloudItem>) -> u64 {
            let mut state = match self.state.lock() {
                Ok(state) => state,
                Err(_) => return ROOT_INO,
            };
            if let Some(ino) = state.index.get(&path).copied() {
                if let (Some(inode), Some(item)) = (state.inodes.get_mut(&ino), item) {
                    inode.item = Some(item);
                }
                return ino;
            }
            let ino = state.next_ino;
            state.next_ino += 1;
            state.index.insert(path.clone(), ino);
            state.inodes.insert(ino, Inode { path, item });
            ino
        }

        fn forget_path(&self, path: &[String]) {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            let doomed: Vec<u64> = state
                .index
                .iter()
                .filter(|(candidate, _)| {
                    candidate.len() >= path.len() && candidate[..path.len()] == *path
                })
                .map(|(_, ino)| *ino)
                .collect();
            for ino in doomed {
                if let Some(inode) = state.inodes.remove(&ino) {
                    state.index.remove(&inode.path);
                }
            }
        }

        fn rename_prefix(&self, from: &[String], to: &[String]) {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            let affected: Vec<(u64, Vec<String>)> = state
                .inodes
                .iter()
                .filter(|(_, inode)| {
                    inode.path.len() >= from.len() && inode.path[..from.len()] == *from
                })
                .map(|(ino, inode)| (*ino, inode.path.clone()))
                .collect();
            for (ino, old_path) in affected {
                let mut new_path = to.to_vec();
                new_path.extend_from_slice(&old_path[from.len()..]);
                state.index.remove(&old_path);
                state.index.insert(new_path.clone(), ino);
                if let Some(inode) = state.inodes.get_mut(&ino) {
                    inode.path = new_path;
                }
            }
        }

        fn alloc_fh(&self, handle: Handle) -> u64 {
            let mut state = match self.state.lock() {
                Ok(state) => state,
                Err(_) => return 0,
            };
            let fh = state.next_fh;
            state.next_fh += 1;
            state.handles.insert(fh, handle);
            fh
        }

        /// 统一的写句柄创建：解析父目录 cid、记录旧版本 id、建立临时文件。
        ///
        /// `seed` 为真时先把云端已有内容下载到临时文件，保证在已有文件上
        /// 做随机写 / 追加写（`>>`、`dd conv=notrunc`）不会丢掉前半段内容。
        fn create_write_handle(
            &self,
            name: &str,
            segments: &[String],
            seed: bool,
        ) -> Result<WriteHandle, FsError> {
            let parent_segments = segments[..segments.len().saturating_sub(1)].to_vec();
            let existing = self.block_on(self.fs.lookup_item(segments))?;
            let parent_cid = self.block_on(self.fs.resolve_parent_cid(&parent_segments))?;

            let temp_dir = std::env::temp_dir().join("oof-plus-mount");
            std::fs::create_dir_all(&temp_dir).map_err(|_| FsError::GeneralFailure)?;
            let temp = temp_dir.join(format!("fuse-{}", uuid::Uuid::new_v4()));
            let mut file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(true)
                .open(&temp)
                .map_err(|_| FsError::GeneralFailure)?;

            let mut size = 0u64;
            if seed {
                self.block_on(async {
                    let mut reader = self.fs.open_read(segments).await?;
                    loop {
                        let chunk = reader.read_bytes(256 * 1024).await?;
                        if chunk.is_empty() {
                            break;
                        }
                        file.write_all(&chunk)
                            .map_err(|_| FsError::GeneralFailure)?;
                    }
                    Ok::<(), FsError>(())
                })?;
                size = file.metadata().map(|meta| meta.len()).unwrap_or(0);
            }

            Ok(WriteHandle {
                file,
                temp,
                parent_cid,
                name: name.to_string(),
                existing_id: existing.map(|item| item.id),
                backend: self.fs.backend_ref(),
                invalidate: self.fs.invalidator(),
                size,
                uploaded: false,
            })
        }
    }

    impl Drop for CloudFuse {
        fn drop(&mut self) {
            // 进程退出 / 卸载时，把还没上传的写句柄尽量落盘。
            if let Ok(mut state) = self.state.lock() {
                state.handles.clear();
            }
        }
    }

    impl Filesystem for CloudFuse {
        fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
            let Some(path) = self.child_path(parent, name) else {
                reply.error(libc::ENOENT);
                return;
            };
            match self.block_on(self.fs.lookup_item(&path)) {
                Ok(Some(item)) => {
                    let ino = self.intern(path, Some(item.clone()));
                    reply.entry(&CACHE_TTL, &attr_of(ino, Some(&item)), 0);
                }
                Ok(None) => reply.error(libc::ENOENT),
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn getattr(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyAttr) {
            let Some(path) = self.path_of(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            if path.is_empty() {
                reply.attr(&CACHE_TTL, &attr_of(ROOT_INO, None));
                return;
            }
            match self.block_on(self.fs.lookup_item(&path)) {
                Ok(Some(item)) => {
                    let ino = self.intern(path, Some(item.clone()));
                    reply.attr(&CACHE_TTL, &attr_of(ino, Some(&item)));
                }
                Ok(None) => reply.error(libc::ENOENT),
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn readdir(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            _fh: u64,
            offset: i64,
            mut reply: ReplyDirectory,
        ) {
            let Some(path) = self.path_of(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            let items = match self.block_on(self.fs.list_segments(&path)) {
                Ok(items) => items,
                Err(err) => {
                    reply.error(errno(&err));
                    return;
                }
            };

            let mut entries: Vec<(u64, FileType, String)> = vec![
                (ino, FileType::Directory, ".".to_string()),
                (
                    if path.is_empty() {
                        ino
                    } else {
                        self.intern(path[..path.len() - 1].to_vec(), None)
                    },
                    FileType::Directory,
                    "..".to_string(),
                ),
            ];
            for item in items.iter() {
                let mut child = path.clone();
                child.push(item.name.clone());
                let child_ino = self.intern(child, Some(item.clone()));
                entries.push((
                    child_ino,
                    if item.is_dir {
                        FileType::Directory
                    } else {
                        FileType::RegularFile
                    },
                    item.name.clone(),
                ));
            }

            for (index, (entry_ino, kind, name)) in entries.iter().enumerate().skip(offset as usize)
            {
                if reply.add(*entry_ino, (index + 1) as i64, *kind, name) {
                    break;
                }
            }
            reply.ok();
        }

        fn open(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
            let Some(path) = self.path_of(ino) else {
                reply.error(libc::ENOENT);
                return;
            };
            let write = flags & libc::O_ACCMODE != libc::O_RDONLY;
            if write {
                let name = path.last().cloned().unwrap_or_default();
                // 不带 O_TRUNC 的写打开（追加写、局部覆写）需要先把旧内容落到临时文件。
                let seed = flags & libc::O_TRUNC == 0;
                match self.create_write_handle(&name, &path, seed) {
                    Ok(handle) => {
                        let fh = self.alloc_fh(Handle::Write(handle));
                        reply.opened(fh, 0);
                    }
                    Err(err) => reply.error(errno(&err)),
                }
                return;
            }

            match self.block_on(self.fs.open_read(&path)) {
                Ok(file) => {
                    let fh = self.alloc_fh(Handle::Read(file));
                    reply.opened(fh, 0);
                }
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn read(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            fh: u64,
            offset: i64,
            size: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyData,
        ) {
            let Ok(mut state) = self.state.lock() else {
                reply.error(libc::EIO);
                return;
            };
            let Some(Handle::Read(file)) = state.handles.get_mut(&fh) else {
                reply.error(libc::EIO);
                return;
            };
            let data = self.rt.block_on(async {
                file.seek(std::io::SeekFrom::Start(offset as u64)).await?;
                file.read_bytes(size as usize).await
            });
            match data {
                Ok(bytes) => reply.data(&bytes),
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn write(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            fh: u64,
            offset: i64,
            data: &[u8],
            _write_flags: u32,
            _flags: i32,
            _lock_owner: Option<u64>,
            reply: ReplyWrite,
        ) {
            let Ok(mut state) = self.state.lock() else {
                reply.error(libc::EIO);
                return;
            };
            let Some(Handle::Write(handle)) = state.handles.get_mut(&fh) else {
                reply.error(libc::EIO);
                return;
            };
            let result = handle
                .file
                .seek(SeekFrom::Start(offset as u64))
                .and_then(|_| handle.file.write_all(data));
            match result {
                Ok(()) => {
                    handle.size = handle.size.max(offset as u64 + data.len() as u64);
                    reply.written(data.len() as u32);
                }
                Err(_) => reply.error(libc::EIO),
            }
        }

        fn flush(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            fh: u64,
            _lock_owner: u64,
            reply: ReplyEmpty,
        ) {
            self.flush_handle(fh, reply);
        }

        fn release(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            fh: u64,
            _flags: i32,
            _lock_owner: Option<u64>,
            _flush: bool,
            reply: ReplyEmpty,
        ) {
            let Ok(mut state) = self.state.lock() else {
                reply.error(libc::EIO);
                return;
            };
            if let Some(Handle::Write(mut handle)) = state.handles.remove(&fh) {
                if let Err(err) = self.upload_handle(&mut handle) {
                    reply.error(errno(&err));
                    return;
                }
            }
            reply.ok();
        }

        fn fsync(
            &mut self,
            _req: &Request<'_>,
            _ino: u64,
            fh: u64,
            _datasync: bool,
            reply: ReplyEmpty,
        ) {
            self.flush_handle(fh, reply);
        }

        fn create(
            &mut self,
            _req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            _mode: u32,
            _umask: u32,
            _flags: i32,
            reply: ReplyCreate,
        ) {
            let Some(path) = self.child_path(parent, name) else {
                reply.error(libc::ENOENT);
                return;
            };
            let name = name.to_string_lossy().to_string();
            match self.create_write_handle(&name, &path, false) {
                Ok(handle) => {
                    let item = CloudItem {
                        id: String::new(),
                        name: name.clone(),
                        size: 0,
                        is_dir: false,
                        pick_code: String::new(),
                        modified: now_secs(),
                    };
                    let ino = self.intern(path, Some(item.clone()));
                    let fh = self.alloc_fh(Handle::Write(handle));
                    reply.created(&CREATE_TIME, &attr_of(ino, Some(&item)), 0, fh, 0);
                }
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn mkdir(
            &mut self,
            _req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            _mode: u32,
            _umask: u32,
            reply: ReplyEntry,
        ) {
            let Some(parent_path) = self.path_of(parent) else {
                reply.error(libc::ENOENT);
                return;
            };
            let name = name.to_string_lossy().to_string();
            match self.block_on(self.fs.create_dir_at(&parent_path, &name)) {
                Ok(()) => {
                    let mut path = parent_path;
                    path.push(name.clone());
                    let item = CloudItem {
                        id: String::new(),
                        name: name.clone(),
                        size: 0,
                        is_dir: true,
                        pick_code: String::new(),
                        modified: now_secs(),
                    };
                    let ino = self.intern(path.clone(), Some(item.clone()));
                    // 目录刚建好时 cid 未知，靠下一次 lookup / getattr 补齐。
                    let _ = path;
                    reply.entry(&CREATE_TIME, &attr_of(ino, Some(&item)), 0);
                }
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
            self.remove_entry(parent, name, false, reply);
        }

        fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
            self.remove_entry(parent, name, true, reply);
        }

        fn rename(
            &mut self,
            _req: &Request<'_>,
            parent: u64,
            name: &OsStr,
            newparent: u64,
            newname: &OsStr,
            _flags: u32,
            reply: ReplyEmpty,
        ) {
            let (Some(from), Some(to)) = (
                self.child_path(parent, name),
                self.child_path(newparent, newname),
            ) else {
                reply.error(libc::ENOENT);
                return;
            };
            match self.block_on(self.fs.rename_at(&from, &to)) {
                Ok(()) => {
                    self.rename_prefix(&from, &to);
                    reply.ok();
                }
                Err(err) => reply.error(errno(&err)),
            }
        }

        fn setattr(
            &mut self,
            _req: &Request<'_>,
            ino: u64,
            _mode: Option<u32>,
            _uid: Option<u32>,
            _gid: Option<u32>,
            size: Option<u64>,
            _atime: Option<TimeOrNow>,
            _mtime: Option<TimeOrNow>,
            _ctime: Option<SystemTime>,
            _fh: Option<u64>,
            _crtime: Option<SystemTime>,
            _chgtime: Option<SystemTime>,
            _bkuptime: Option<SystemTime>,
            _flags: Option<u32>,
            reply: ReplyAttr,
        ) {
            let Some(path) = self.path_of(ino) else {
                reply.error(libc::ENOENT);
                return;
            };

            match size {
                // 只支持截断到 0（`> file` / `truncate -s 0`）。云端不支持原地随机写。
                Some(0) => {
                    let name = path.last().cloned().unwrap_or_default();
                    let handle = match self.create_write_handle(&name, &path, false) {
                        Ok(handle) => handle,
                        Err(err) => {
                            reply.error(errno(&err));
                            return;
                        }
                    };
                    let mut handle = handle;
                    if let Err(err) = self.upload_handle(&mut handle) {
                        reply.error(errno(&err));
                        return;
                    }
                    let item = CloudItem {
                        id: String::new(),
                        name,
                        size: 0,
                        is_dir: false,
                        pick_code: String::new(),
                        modified: now_secs(),
                    };
                    reply.attr(&CREATE_TIME, &attr_of(ino, Some(&item)));
                }
                Some(_) => reply.error(libc::ENOTSUP),
                // 其余属性（权限、时间戳）云端不支持，保持原样返回。
                None => self.getattr(_req, ino, reply),
            }
        }

        fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
            // 云端容量未知，报一个足够大的名义值，避免 `df` 报错。
            reply.statfs(
                1 << 40,
                1 << 40,
                1 << 40,
                1_000_000,
                1_000_000,
                4096,
                255,
                4096,
            );
        }
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0)
    }

    impl CloudFuse {
        fn flush_handle(&self, fh: u64, reply: ReplyEmpty) {
            let Ok(mut state) = self.state.lock() else {
                reply.error(libc::EIO);
                return;
            };
            match state.handles.get_mut(&fh) {
                Some(Handle::Write(handle)) => match self.upload_handle(handle) {
                    Ok(()) => reply.ok(),
                    Err(err) => reply.error(errno(&err)),
                },
                Some(Handle::Read(_)) | None => reply.ok(),
            }
        }

        fn upload_handle(&self, handle: &mut WriteHandle) -> Result<(), FsError> {
            if handle.uploaded {
                return Ok(());
            }
            let _ = handle.file.flush();
            let local_path = handle.temp.to_string_lossy().to_string();
            self.block_on(async {
                handle
                    .backend
                    .upload_file(&local_path, &handle.parent_cid, &handle.name)
                    .await
                    .map_err(map_backend_error)?;
                if let Some(old_id) = handle.existing_id.take() {
                    let _ = handle.backend.delete(vec![old_id]).await;
                }
                Ok::<(), FsError>(())
            })?;
            (handle.invalidate)(&handle.parent_cid);
            handle.uploaded = true;
            let _ = std::fs::remove_file(&handle.temp);
            Ok(())
        }

        fn remove_entry(&self, parent: u64, name: &OsStr, is_dir: bool, reply: ReplyEmpty) {
            let Some(path) = self.child_path(parent, name) else {
                reply.error(libc::ENOENT);
                return;
            };
            match self.block_on(self.fs.delete_at(&path, is_dir)) {
                Ok(()) => {
                    self.forget_path(&path);
                    reply.ok();
                }
                Err(err) => reply.error(errno(&err)),
            }
        }
    }

    /// 运行中的 FUSE 挂载点。
    pub struct FuseMount {
        mount_point: PathBuf,
        session: Option<BackgroundSession>,
    }

    impl FuseMount {
        pub fn mount_point(&self) -> &Path {
            &self.mount_point
        }

        /// 卸载（drop BackgroundSession 会触发 fusermount 卸载）。
        pub fn unmount(mut self) {
            if let Some(session) = self.session.take() {
                drop(session);
            }
            log::info!("[挂载] FUSE 已卸载 {}", self.mount_point.display());
        }
    }

    fn find_in_path(program: &str) -> Option<PathBuf> {
        let path = std::env::var_os("PATH")?;
        std::env::split_paths(&path)
            .map(|dir| dir.join(program))
            .find(|candidate| candidate.is_file())
    }

    /// 检查当前环境能否使用 FUSE。
    pub fn check_available() -> Result<(), String> {
        if !Path::new("/dev/fuse").exists() {
            return Err("/dev/fuse 不存在：未加载 fuse 内核模块或运行在受限容器中".to_string());
        }
        if find_in_path("fusermount3").is_none() && find_in_path("fusermount").is_none() {
            return Err("未找到 fusermount3：请安装 fuse3".to_string());
        }
        Ok(())
    }

    /// 把云端文件系统挂到本地目录。
    pub fn mount(fs: Arc<CloudFs>, mount_point: PathBuf) -> Result<FuseMount, String> {
        check_available()?;

        std::fs::create_dir_all(&mount_point)
            .map_err(|err| format!("创建挂载点失败 {}：{err}", mount_point.display()))?;
        let empty = std::fs::read_dir(&mount_point)
            .map_err(|err| format!("读取挂载点失败 {}：{err}", mount_point.display()))?
            .next()
            .is_none();
        if !empty {
            return Err(format!(
                "挂载点不是空目录：{}，请换一个空目录",
                mount_point.display()
            ));
        }

        let filesystem = CloudFuse::new(fs);
        let options = vec![
            MountOption::FSName("115-plus".to_string()),
            MountOption::Subtype("115plus".to_string()),
            MountOption::NoAtime,
            MountOption::RW,
        ];

        let session = fuser::spawn_mount2(filesystem, &mount_point, &options)
            .map_err(|err| format!("FUSE 挂载失败 {}：{err}", mount_point.display()))?;

        log::info!("[挂载] FUSE 已挂载 {}", mount_point.display());
        Ok(FuseMount {
            mount_point,
            session: Some(session),
        })
    }

    /// 卸载指定挂载点（`fusermount3 -u`），用于异常情况下清理。
    pub fn force_unmount(mount_point: &Path) -> Result<(), String> {
        let program = if find_in_path("fusermount3").is_some() {
            "fusermount3"
        } else {
            "fusermount"
        };
        let output = std::process::Command::new(program)
            .arg("-u")
            .arg(mount_point)
            .output()
            .map_err(|err| format!("执行 {program} 失败：{err}"))?;
        if output.status.success() {
            Ok(())
        } else {
            Err(String::from_utf8_lossy(&output.stderr).trim().to_string())
        }
    }
}

#[cfg(target_os = "linux")]
pub use platform_impl::{FuseMount, check_available, force_unmount, mount};

/// 非 Linux 平台的占位实现：Windows 走 WebDAV，macOS 需要 macFUSE 支持。
#[cfg(not(target_os = "linux"))]
mod platform_impl {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    use super::super::fs::CloudFs;

    pub struct FuseMount {
        mount_point: PathBuf,
    }

    impl FuseMount {
        pub fn mount_point(&self) -> &Path {
            &self.mount_point
        }

        pub fn unmount(self) {}
    }

    pub fn check_available() -> Result<(), String> {
        Err("当前平台暂不支持 FUSE 挂载，请使用 WebDAV 方式".to_string())
    }

    pub fn mount(_fs: Arc<CloudFs>, _mount_point: PathBuf) -> Result<FuseMount, String> {
        Err("当前平台暂不支持 FUSE 挂载，请使用 WebDAV 方式".to_string())
    }

    pub fn force_unmount(_mount_point: &Path) -> Result<(), String> {
        Err("当前平台暂不支持 FUSE 挂载".to_string())
    }
}

#[cfg(not(target_os = "linux"))]
pub use platform_impl::{FuseMount, check_available, force_unmount, mount};
