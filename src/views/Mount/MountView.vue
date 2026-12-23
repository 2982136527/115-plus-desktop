<template>
  <div class="p-4 flex flex-col gap-4 overflow-auto h-full">
    <NCard title="挂载 115 文件夹" size="small">
      <div class="flex flex-col gap-4">
        <div class="flex items-center gap-3 flex-wrap">
          <NButton @click="folderModalShow = true">
            <template #icon>
              <NIcon><FolderOpenOutlined /></NIcon>
            </template>
            选择文件夹
          </NButton>
          <NText v-if="setting.cid" depth="2"> 已选择：{{ setting.name || setting.cid }} </NText>
          <NText v-else depth="3">还没有选择文件夹，挂载前需要先选一个 115 文件夹</NText>
        </div>

        <div class="flex items-center gap-3 flex-wrap">
          <NText>挂载方式</NText>
          <NRadioGroup v-model:value="setting.mode" :disabled="status.running">
            <NRadioButton value="fuse" :disabled="!fuseReady"> FUSE（真实本地目录） </NRadioButton>
            <NRadioButton value="webdav">WebDAV（网络位置）</NRadioButton>
          </NRadioGroup>
          <NTag v-if="!fuseReady" size="small" type="warning">
            当前环境不支持 FUSE，将自动使用 WebDAV
          </NTag>
        </div>

        <div v-if="setting.mode === 'fuse'" class="flex items-center gap-3 flex-wrap">
          <NText>挂载点</NText>
          <NInput
            v-model:value="setting.fusePath"
            :disabled="status.running"
            placeholder="留空使用 ~/115/<文件夹名>"
            class="max-w-120!"
          />
          <NText depth="3">必须是空目录</NText>
        </div>

        <div v-else class="flex items-center gap-3 flex-wrap">
          <NText>端口</NText>
          <NInputNumber
            v-model:value="setting.port"
            :min="1024"
            :max="65535"
            :disabled="status.running"
            class="w-32"
          />
          <NText>允许局域网访问</NText>
          <NSwitch v-model:value="setting.allowLan" :disabled="status.running" />
          <template v-if="setting.allowLan">
            <NInput
              v-model:value="setting.username"
              :disabled="status.running"
              placeholder="用户名"
              class="w-40!"
            />
            <NInput
              v-model:value="setting.password"
              :disabled="status.running"
              type="password"
              show-password-on="click"
              placeholder="密码"
              class="w-40!"
            />
          </template>
        </div>

        <div class="flex items-center gap-3 flex-wrap">
          <NText>应用启动时自动挂载</NText>
          <NSwitch v-model:value="setting.enabled" />
          <NText depth="3">开启后下次启动应用会自动恢复挂载</NText>
        </div>

        <NSpace>
          <NButton type="primary" :loading="busy" :disabled="!setting.cid" @click="handleStart">
            启动挂载
          </NButton>
          <NButton :disabled="!status.running" @click="handleStop">停止挂载</NButton>
        </NSpace>
      </div>
    </NCard>

    <NCard title="挂载状态" size="small">
      <div class="flex flex-col gap-3">
        <div class="flex items-center gap-3">
          <NTag :type="status.running ? 'success' : 'default'" size="small" round>
            {{ status.running ? '已挂载' : '未挂载' }}
          </NTag>
          <NTag v-if="status.running" size="small" round>{{ modeLabel }}</NTag>
          <NText v-if="status.name" depth="2">{{ status.name }}</NText>
        </div>

        <NAlert v-if="status.warning" type="warning" :bordered="false">
          {{ status.warning }}
        </NAlert>

        <div v-if="status.running && status.mode === 'fuse'" class="flex items-center gap-3">
          <NText depth="3">本地路径</NText>
          <NText code>{{ status.path }}</NText>
          <NButton size="small" @click="openLocalPath">打开文件夹</NButton>
        </div>

        <div v-if="status.running && status.mode === 'webdav'" class="flex flex-col gap-2">
          <div class="flex items-center gap-2 flex-wrap">
            <NText depth="3">挂载地址</NText>
            <NText code>{{ status.url }}</NText>
            <NButton size="small" @click="copyText(status.url)">复制</NButton>
            <NButton size="small" :loading="mounting" @click="handleMountLocal">
              挂载到本地
            </NButton>
            <NButton size="small" :disabled="!mountedLocation" @click="handleUnmountLocal">
              卸载本地挂载
            </NButton>
          </div>
          <div v-if="status.allowLan && status.lanUrl" class="flex items-center gap-2 flex-wrap">
            <NText depth="3">局域网地址</NText>
            <NText code>{{ status.lanUrl }}</NText>
            <NButton size="small" @click="copyText(status.lanUrl)">复制</NButton>
            <NText depth="3">
              用户名 {{ setting.username }}，密码{{ setting.password ? '见设置' : '未设置' }}
            </NText>
          </div>
          <NTag v-if="mountedLocation" size="small" type="success">
            已挂载到 {{ mountedLocation }}
          </NTag>
          <NButton
            v-if="platform === 'windows'"
            size="small"
            secondary
            :loading="fixing"
            @click="handleFixWindows"
          >
            修复 Windows 挂载环境（取消 50MB 限制）
          </NButton>
        </div>
      </div>
    </NCard>

    <NCard title="手动挂载" size="small">
      <div class="flex flex-col gap-2">
        <NText depth="2">一键挂载失败时，可以用下面的方式把地址手动加成本地文件夹：</NText>
        <NText depth="3"
          >Windows：资源管理器 →「映射网络驱动器」→ 填
          {{ status.url || 'http://127.0.0.1:11500/' }}，首次会提示账号密码。</NText
        >
        <NText depth="3"
          >macOS：Finder →「前往」→「连接服务器」→ 填
          {{ status.url || 'http://127.0.0.1:11500/' }}。</NText
        >
        <NText depth="3"
          >Linux：`gio mount dav://127.0.0.1:{{ status.port || 11500 }}/`；或安装 davfs2 后 `sudo
          mount -t davfs {{ status.url || 'http://127.0.0.1:11500/' }} /mnt/115`。</NText
        >
        <NText depth="3"
          >其它客户端：Cyberduck / RaiDrive / Mountain Duck 等 WebDAV
          客户端同样可以填写上面的地址。</NText
        >
      </div>
    </NCard>

    <FolderModal v-model:show="folderModalShow" type="save" @select="handleSelectFolder" />
  </div>
</template>

<script setup lang="ts">
  import { openPath } from '@tauri-apps/plugin-opener';
  import { FolderOpenOutlined } from '@vicons/antd';
  import { fileDetail } from '@/api/file';
  import FolderModal from '@/components/FolderModal/FolderModal.vue';
  import { useMountBridge, type MountStatus } from '@/composables/useMountBridge';
  import { useSettingStore } from '@/store/setting';

  const message = useMessage();
  const settingStore = useSettingStore();
  const setting = settingStore.mountSetting;
  const {
    startMount,
    stopMount,
    getStatus,
    fuseAvailable,
    mountToLocal,
    unmountLocal,
    fixWindowsEnv,
  } = useMountBridge();

  // 根目录在挂载设置里的展示名：115 没有根目录的详情可查。
  const ROOT_FOLDER_NAME = '我的文件';

  const folderModalShow = ref(false);
  const busy = ref(false);
  const mounting = ref(false);
  const fixing = ref(false);
  const mountedLocation = ref('');
  const fuseReady = ref(false);

  const platform = computed(() => {
    const ua = navigator.userAgent;
    if (ua.includes('Windows')) return 'windows';
    if (ua.includes('Mac OS')) return 'macos';
    return 'linux';
  });

  const modeLabel = computed(() =>
    status.value.mode === 'fuse' ? 'FUSE 本地目录' : 'WebDAV 网络位置',
  );

  const status = ref<MountStatus>({
    running: false,
    mode: '',
    url: '',
    path: '',
    port: 0,
    cid: '',
    name: '',
    allowLan: false,
  });

  const refreshStatus = async () => {
    try {
      status.value = await getStatus();
      if (status.value.running) {
        setting.mode = (status.value.mode as 'fuse' | 'webdav') || setting.mode;
        setting.cid = status.value.cid || setting.cid;
        setting.name = status.value.name || setting.name;
      }
    } catch (error) {
      console.error('[挂载] 读取状态失败:', error);
    }
  };

  const handleSelectFolder = async (cid: string) => {
    setting.cid = cid;
    // 115 的 folder/get_info 不接受根目录 id 0，会直接返回“参数错误”，根目录用固定展示名。
    if (!cid || cid === '0') {
      setting.name = ROOT_FOLDER_NAME;
      return;
    }
    try {
      const res = await fileDetail({ file_id: cid });
      setting.name = res.data?.file_name ?? '';
    } catch (error) {
      console.error('[挂载] 读取文件夹信息失败:', error);
      setting.name = '';
    }
  };

  const handleStart = async () => {
    if (!setting.cid) {
      message.warning('请先选择要挂载的文件夹');
      return;
    }
    if (setting.mode === 'webdav' && setting.allowLan && !setting.password) {
      setting.password = Math.random().toString(36).slice(2, 10);
      message.info(`已生成局域网访问密码：${setting.password}`);
    }

    busy.value = true;
    try {
      status.value = await startMount({
        cid: setting.cid,
        name: setting.name,
        mode: setting.mode,
        fusePath: setting.fusePath,
        port: setting.port,
        allowLan: setting.allowLan,
        username: setting.username,
        password: setting.password,
      });
      if (status.value.warning) {
        message.warning(status.value.warning);
      } else {
        message.success('挂载已启动');
      }
      mountedLocation.value = '';
    } catch (error) {
      message.error(`启动挂载失败：${error instanceof Error ? error.message : String(error)}`);
    } finally {
      busy.value = false;
    }
  };

  const handleStop = async () => {
    busy.value = true;
    try {
      await stopMount();
      mountedLocation.value = '';
      await refreshStatus();
      message.success('已停止挂载');
    } catch (error) {
      message.error(`停止挂载失败：${String(error)}`);
    } finally {
      busy.value = false;
    }
  };

  const handleMountLocal = async () => {
    if (!status.value.url) return;
    mounting.value = true;
    try {
      const result = await mountToLocal(status.value.url);
      if (result.ok) {
        mountedLocation.value = result.location;
        message.success(result.message);
      } else {
        message.error(result.message);
      }
    } catch (error) {
      message.error(`挂载失败：${String(error)}`);
    } finally {
      mounting.value = false;
    }
  };

  const handleUnmountLocal = async () => {
    if (!status.value.url) return;
    try {
      const result = await unmountLocal(status.value.url, mountedLocation.value);
      if (result.ok) {
        message.success(result.message);
        mountedLocation.value = '';
      } else {
        message.error(result.message);
      }
    } catch (error) {
      message.error(`卸载失败：${String(error)}`);
    }
  };

  const handleFixWindows = async () => {
    fixing.value = true;
    try {
      const result = await fixWindowsEnv();
      if (result.ok) {
        message.success(result.message);
      } else {
        message.error(result.message);
      }
    } finally {
      fixing.value = false;
    }
  };

  const openLocalPath = async () => {
    if (!status.value.path) return;
    try {
      await openPath(status.value.path);
    } catch (error) {
      message.error(`打开文件夹失败：${String(error)}`);
    }
  };

  const copyText = async (text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      message.success('已复制');
    } catch (error) {
      message.error(`复制失败：${String(error)}`);
    }
  };

  onMounted(async () => {
    fuseReady.value = await fuseAvailable();
    // 旧版本选根目录时名称取不到（当时会弹参数错误），这里补齐，避免挂载点变成 ~/115/0。
    if (setting.cid === '0' && !setting.name) {
      setting.name = ROOT_FOLDER_NAME;
    }
    if (fuseReady.value && settingStore.mountSetting.mode === 'webdav' && !status.value.running) {
      // 第一次进入页面时，Linux 上默认推荐 FUSE。
      if (!settingStore.mountSetting.cid) {
        settingStore.mountSetting.mode = 'fuse';
      }
    }
    await refreshStatus();
  });
</script>

<style scoped></style>
