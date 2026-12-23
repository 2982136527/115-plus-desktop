import { invoke } from '@tauri-apps/api/core';
import { listen, type UnlistenFn } from '@tauri-apps/api/event';
import {
  addFolder,
  copyFile,
  deleteFile,
  fileDownloadUrl,
  fileList,
  moveFile,
  updateFile,
} from '@/api/file';
import { uploadGetToken, uploadInit } from '@/api/upload';
import { useSettingStore } from '@/store/setting';

// 挂载功能的前端桥接层。
//
// 仓库铁律：Rust 不直接调用 115 HTTP 接口。Rust 发 `mount-api-request` 事件，
// 这里用现有 alova 实例执行（自动复用登录态、token 刷新、限速、代理），再把结果
// 回填给 Rust 的 oneshot 等待方。
//
// 必须全局注册（App.vue 挂载时），只在挂载页面挂会因切页丢失监听。

export interface MountStatus {
  running: boolean;
  mode: string;
  url: string;
  path: string;
  port: number;
  cid: string;
  name: string;
  allowLan: boolean;
  lanUrl?: string | null;
  warning?: string | null;
}

export interface MountStartConfig {
  cid: string;
  name?: string;
  mode?: 'fuse' | 'webdav';
  fusePath?: string;
  port?: number;
  allowLan?: boolean;
  username?: string;
  password?: string;
}

export interface MountCommandResult {
  ok: boolean;
  message: string;
  url: string;
  location: string;
}

interface MountApiRequest {
  kind: string;
  requestId?: string;
  request_id?: string;
  [key: string]: unknown;
}

const FIELD_PAGE_LIMIT = 1150;

const asString = (value: unknown, fallback = '') => (typeof value === 'string' ? value : fallback);

const asNumber = (value: unknown, fallback = 0) =>
  typeof value === 'number' && Number.isFinite(value) ? value : fallback;

/**
 * 执行一条挂载请求，返回要回填给 Rust 的 payload。
 */
const executeRequest = async (payload: MountApiRequest): Promise<unknown> => {
  switch (payload.kind) {
    case 'list': {
      const cid = asString(payload.cid, '0') || '0';
      const offset = asNumber(payload.offset, 0);
      const limit = asNumber(payload.limit, FIELD_PAGE_LIMIT);
      const res = await fileList({ cid, offset, limit, show_dir: 1 });
      const items = (res.data ?? []).map((file) => ({
        id: file.fid,
        name: file.fn,
        size: Number(file.fs) || 0,
        isDir: file.fc === '0',
        pickCode: file.pc ?? '',
        modified: Number(file.uet) || 0,
      }));
      return { items, total: Number(res.count) || items.length };
    }
    case 'downloadUrl': {
      const pickCode = asString(payload.pickCode);
      const res = await fileDownloadUrl({ pick_code: pickCode });
      const first = Object.values(res.data ?? {})[0];
      // 直链与申请时的 UA 绑定，CDN 校验不一致会 403，必须把 UA 一并回填。
      return { url: first?.url?.url ?? '', userAgent: navigator.userAgent };
    }
    case 'mkdir': {
      const res = await addFolder({
        file_name: asString(payload.name),
        pid: asString(payload.parentCid, '0'),
      });
      return { cid: res.data?.file_id ?? '' };
    }
    case 'delete': {
      const ids = Array.isArray(payload.ids) ? (payload.ids as string[]) : [];
      await deleteFile({ file_ids: ids.join(',') });
      return {};
    }
    case 'move': {
      const ids = Array.isArray(payload.ids) ? (payload.ids as string[]) : [];
      await moveFile({ file_ids: ids.join(','), to_cid: asString(payload.toCid, '0') });
      return {};
    }
    case 'rename': {
      await updateFile({ file_id: asString(payload.id), file_name: asString(payload.name) });
      return {};
    }
    case 'copy': {
      const ids = Array.isArray(payload.ids) ? (payload.ids as string[]) : [];
      await copyFile({ file_id: ids.join(','), pid: asString(payload.toCid, '0') });
      return {};
    }
    case 'uploadInit': {
      const res = await uploadInit({
        file_name: asString(payload.fileName),
        file_size: asNumber(payload.fileSize),
        target: `U_1_${asString(payload.targetCid, '0') || '0'}`,
        fileid: asString(payload.sha1),
        preid: asString(payload.preSha1) || undefined,
        pick_code: asString(payload.pickCode) || undefined,
        sign_key: asString(payload.signKey) || undefined,
        sign_val: asString(payload.signVal) || undefined,
      });
      const data = res.data;
      return {
        pickCode: data.pick_code,
        status: data.status,
        signKey: data.sign_key,
        signCheck: data.sign_check,
        bucket: data.bucket,
        object: data.object,
        callback: data.callback
          ? { callback: data.callback.callback, callbackVar: data.callback.callback_var }
          : null,
      };
    }
    case 'uploadToken': {
      const res = await uploadGetToken();
      const data = res.data;
      return {
        endpoint: data.endpoint,
        accessKeyId: data.AccessKeyId,
        accessKeySecret: data.AccessKeySecret,
        securityToken: data.SecurityToken,
      };
    }
    default:
      throw new Error(`未知的挂载请求类型：${payload.kind}`);
  }
};

const getErrorMessage = (error: unknown) => {
  if (error instanceof Error) return error.message;
  if (typeof error === 'string') return error;
  return JSON.stringify(error);
};

export const useMountBridge = createSharedComposable(() => {
  const settingStore = useSettingStore();

  let listenerPromise: Promise<UnlistenFn[]> | null = null;

  const respond = async (payload: MountApiRequest) => {
    const requestId = asString(payload.requestId ?? payload.request_id);
    try {
      const result = await executeRequest(payload);
      await invoke('mount_provide_api_response', { requestId, payload: result });
    } catch (error) {
      const message = getErrorMessage(error);
      console.error(`[挂载] ${payload.kind} 请求失败:`, message);
      try {
        await invoke('mount_provide_api_error', { requestId, errorMessage: message });
      } catch (invokeError) {
        console.error('[挂载] 回填错误失败:', invokeError);
      }
    }
  };

  // ---------- 对外快捷方法 ----------

  const startMount = (config: MountStartConfig) => invoke<MountStatus>('mount_start', { config });

  const stopMount = () => invoke<void>('mount_stop');

  const getStatus = () => invoke<MountStatus>('mount_get_status');

  const fuseAvailable = () =>
    invoke<void>('mount_fuse_available').then(
      () => true,
      () => false,
    );

  const mountToLocal = (url: string, drive?: string) =>
    invoke<MountCommandResult>('mount_to_local', { url, drive });

  const unmountLocal = (url: string, drive?: string) =>
    invoke<MountCommandResult>('mount_unmount_local', { url, drive });

  const fixWindowsEnv = () => invoke<MountCommandResult>('mount_fix_windows_env');

  /** 按设置收敛运行态：开启且配置完整但未运行时启动。 */
  const syncFromSetting = async () => {
    const setting = settingStore.mountSetting;
    if (!setting.enabled || !setting.cid) return;

    try {
      const status = await getStatus();
      if (status.running) return;
      await startMount({
        cid: setting.cid,
        name: setting.name,
        mode: setting.mode,
        fusePath: setting.fusePath,
        port: setting.port,
        allowLan: setting.allowLan,
        username: setting.username,
        password: setting.password,
      });
    } catch (error) {
      console.error('[挂载] 按设置自动启动失败:', error);
    }
  };

  const init = async () => {
    if (!listenerPromise) {
      listenerPromise = listen<MountApiRequest>('mount-api-request', (event) => {
        void respond(event.payload);
      }).then((unlisten) => [unlisten]);
    }

    await listenerPromise;
    await syncFromSetting();
  };

  return {
    init,
    startMount,
    stopMount,
    getStatus,
    fuseAvailable,
    mountToLocal,
    unmountLocal,
    fixWindowsEnv,
    syncFromSetting,
  };
});
