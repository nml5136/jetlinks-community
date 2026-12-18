<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { message } from 'ant-design-vue'
import zhCN from 'ant-design-vue/es/locale/zh_CN'
import {
  ApiOutlined, AppstoreOutlined, CameraOutlined, DownloadOutlined, DownOutlined, HddOutlined,
  PlayCircleOutlined, PlusOutlined, ReloadOutlined, SearchOutlined, VideoCameraOutlined,
} from '@ant-design/icons-vue'
import * as api from './api'
import { cameraGroups, managed, models, stateOf, states, type Binding, type Camera, type Model } from './model'
import BindingEditor from './BindingEditor.vue'
import GatewayPanel from './GatewayPanel.vue'
import Preview from './Preview.vue'

const cameras = ref<Camera[]>([])
const rights = ref({
  bindings: new Set<string>(), gateways: new Set<string>(), instances: new Set<string>(), products: new Set<string>(),
})
const has = (actions: Set<string>, action: string) => actions.has('*') || actions.has(action)
const allowed = (action: string) => has(rights.value.bindings, action)
const gatewayPanel = ref(false)
const groups = computed(() => cameraGroups(cameras.value))
const group = ref<string | null>() // undefined selects all cameras, null selects direct cameras
const search = ref('')
const lostOnly = ref(false)
const selected = computed(() => cameras.value.filter(item => group.value === undefined || group.value === item.parentId))
const lost = computed(() => selected.value.filter(item => stateOf(item) === 'lost'))
const visible = computed(() => {
  const text = search.value.trim().toLowerCase()
  const scope = lostOnly.value ? lost.value : selected.value
  return text ? scope.filter(row => [row.deviceId, row.channelId, row.sourceId, row.parentId]
    .some(value => value?.toLowerCase().includes(text))) : scope
})
const refreshed = ref('')
const loading = ref(false)
const error = ref('')
const saving = ref(false)
const editor = ref<{ item?: Binding }>()
const preview = ref<Camera>()
const taking = ref(false)
const downloading = ref(false)
const lifecycle = new AbortController()
let read: AbortController | undefined
let timer: number

const reason = (e: unknown) => e instanceof Error ? e.message : '操作失败，请重试'
const time = (ms: number) => ms ? new Date(ms).toLocaleString('zh-CN', { hour12: false }) : '尚未检测'

function select(id?: string | null) {
  group.value = id
  lostOnly.value = false
  search.value = ''
}

watch(groups, items => {
  if (group.value !== undefined && !items.some(item => item.id === group.value)) select()
})

function cancelRead() {
  read?.abort()
  read = undefined
  loading.value = false
}

async function refresh(auto = false) {
  if (read || saving.value || (auto && (document.hidden || !allowed('query')))) return
  loading.value = !auto
  read = new AbortController()
  const { signal } = read
  try {
    if (!auto) {
      const actions = await api.permissions(signal)
      if (signal.aborted) return
      rights.value = actions
      if (!allowed('query')) throw new Error('没有查询视频绑定的权限')
    }
    const data = await api.list(signal)
    if (signal.aborted) return
    cameras.value = data
    const active = preview.value
    if (active && (!allowed('play') || !data.some(row => row.deviceId === active.deviceId &&
        row.version === active.version && stateOf(row) === 'healthy'))) {
      preview.value = undefined
      message.warning('视频状态或权限已变更，预览已关闭')
    }
    refreshed.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
    error.value = ''
  } catch (e) {
    if (!signal.aborted) {
      error.value = reason(e)
      preview.value = undefined
    }
  } finally {
    if (!signal.aborted) {
      loading.value = false
      read = undefined
    }
  }
}

onMounted(() => {
  void refresh()
  timer = window.setInterval(() => refresh(true), 5000)
})
onBeforeUnmount(() => {
  window.clearInterval(timer)
  cancelRead()
  lifecycle.abort()
})

// Cancel stale polls before a write. The editor retains the version it opened with.
async function change(item: Binding, operation: 'create' | 'update' | 'remove') {
  if (saving.value) return
  cancelRead()
  saving.value = true
  try {
    if (operation === 'remove') {
      await api.remove(item, lifecycle.signal)
      cameras.value = cameras.value.filter(row => row.deviceId !== item.deviceId)
      message.success({ key: 'binding', content: '已解除视频绑定' })
    } else {
      const saved = await api.save(item, operation === 'create', lifecycle.signal)
      cameras.value = cameras.value.filter(row => row.deviceId !== saved.deviceId).concat(saved)
        .sort((a, b) => a.deviceId.localeCompare(b.deviceId))
      if (editor.value) {
        select(saved.parentId)
        editor.value = undefined
      }
      message.success({ key: 'binding', content: saved.enabled ? '已保存，正在检测视频源' : '已保存，拉流已停用' })
    }
  } catch (e) {
    if (!lifecycle.signal.aborted) message.error(reason(e))
  } finally {
    saving.value = false
  }
}

async function template(kind: Model) {
  if (downloading.value) return
  downloading.value = true
  try { await api.model(kind, lifecycle.signal) }
  catch (e) { if (!lifecycle.signal.aborted) message.error(reason(e)) }
  finally { downloading.value = false }
}

async function snapshot(item: Camera) {
  if (!allowed('snapshot') || taking.value) return
  taking.value = true
  try { await api.snapshot(item.deviceId, lifecycle.signal) }
  catch (e) { if (!lifecycle.signal.aborted) message.error(reason(e)) }
  finally { taking.value = false }
}
</script>

<template>
  <a-config-provider :locale="zhCN">
    <div class="media-layout">
      <header class="toolbar">
        <h1><VideoCameraOutlined /> 视频接入</h1>
        <div class="tools">
          <span v-if="refreshed && !error" class="muted refresh-time">{{ refreshed }} 更新</span>
          <a-button title="刷新绑定和权限" aria-label="刷新绑定和权限" :loading="loading" :disabled="saving" @click="refresh()">
            <template #icon><ReloadOutlined /></template>
          </a-button>
          <a-button v-if="has(rights.gateways, 'query')" aria-label="站端网关" @click="gatewayPanel = true">
            <template #icon><ApiOutlined /></template>站端网关
          </a-button>
          <a-dropdown v-if="allowed('query')" :trigger="['click']">
            <a-button :loading="downloading" aria-label="物模型模板"><DownloadOutlined />物模型模板 <DownOutlined /></a-button>
            <template #overlay>
              <a-menu>
                <a-menu-item v-for="(name, kind) in models" :key="kind" @click="template(kind)">{{ name }}</a-menu-item>
              </a-menu>
            </template>
          </a-dropdown>
          <a-button v-if="allowed('save')" type="primary" aria-label="绑定摄像机" :disabled="saving || loading || !!error" @click="editor = {}">
            <template #icon><PlusOutlined /></template>绑定摄像机
          </a-button>
        </div>
      </header>

      <a-alert v-if="error" type="error" show-icon :message="error">
        <template #action><a-button size="small" @click="refresh()">重试</a-button></template>
      </a-alert>
      <div v-else-if="!refreshed" class="center"><a-spin tip="正在加载摄像机" /></div>
      <div v-else-if="!cameras.length" class="center">
        <a-empty description="暂无视频绑定">
          <div v-if="has(rights.gateways, 'query') && has(rights.gateways, 'save')" class="muted">
            打开「站端网关」可接入国标或 ONVIF 设备并同步通道。
          </div>
          <div v-if="allowed('save')" class="muted">已有 RTSP 视频源时，可直接绑定已激活的摄像机。</div>
        </a-empty>
      </div>
      <div v-else class="workspace">
        <nav aria-label="接入分组">
          <h2>接入分组</h2>
          <a-button type="text" class="group" :aria-current="group === undefined" @click="select()">
            <AppstoreOutlined /><span>全部摄像机</span><small>{{ cameras.length }}</small>
          </a-button>
          <a-button v-for="item in groups" :key="item.id || ''" type="text" class="group"
                    :aria-current="group === item.id" @click="select(item.id)">
            <HddOutlined v-if="item.id" /><VideoCameraOutlined v-else />
            <span>{{ item.id ? 'NVR · ' + item.id : '直连摄像机' }}</span><small>{{ item.count }}</small>
          </a-button>
        </nav>
        <main>
          <div class="filters">
            <div class="filter-search">
              <a-input v-model:value="search" allow-clear placeholder="搜索设备、通道或视频源" aria-label="搜索设备、通道或视频源">
                <template #prefix><SearchOutlined /></template>
              </a-input>
            </div>
            <a-button v-if="lost.length || lostOnly" :type="lostOnly ? 'primary' : 'default'" :danger="!lostOnly"
                      :aria-pressed="lostOnly" @click="lostOnly = !lostOnly">
              {{ lostOnly ? '显示全部' : '仅看失联' }}<span v-if="!lostOnly">（{{ lost.length }}）</span>
            </a-button>
          </div>
          <div class="rows" :aria-busy="loading">
            <a-empty v-if="!visible.length" description="没有匹配的摄像机">
              <a-button @click="select(group)">清空筛选</a-button>
            </a-empty>
            <article v-for="row in visible" :key="row.deviceId + ':' + row.version" :aria-label="row.deviceId">
              <div class="camera">
                <span class="camera-icon"><VideoCameraOutlined /></span>
                <div>
                  <h3>{{ row.deviceId }}</h3>
                  <span class="muted">{{ row.parentId ? 'NVR · ' + row.parentId + '　通道 ' + row.channelId : '直连摄像机' }}</span>
                </div>
              </div>
              <div class="source">
                <span class="muted">{{ managed(row) ? '网关自动同步' : 'RTSP 视频源' }}</span>
                <div>{{ row.sourceId }}</div>
              </div>
              <div class="status">
                <a-badge :status="states[stateOf(row)].status" :text="states[stateOf(row)].label" />
                <span v-if="row.enabled" class="muted">{{ time(row.checkedAt) }}</span>
                <small v-if="row.enabled && row.detail" :class="{ warning: row.state === 'lost' }">{{ row.detail }}</small>
              </div>
              <div class="actions">
                <a-button v-if="allowed('play')" aria-label="预览" :disabled="stateOf(row) !== 'healthy' || saving" @click="preview = row">
                  <template #icon><PlayCircleOutlined /></template>预览
                </a-button>
                <a-button v-if="allowed('snapshot')" title="下载截图" aria-label="下载截图" :disabled="stateOf(row) !== 'healthy' || taking || saving"
                          @click="snapshot(row)"><template #icon><CameraOutlined /></template></a-button>
                <a-button v-if="allowed('save') && !managed(row)" type="link" :disabled="saving" @click="editor = { item: row }">编辑</a-button>
                <a-popconfirm v-if="allowed('save')" :title="row.enabled ? '停用该摄像机的持续拉流？' : '启用该摄像机的持续拉流？'"
                              @confirm="change({ ...row, enabled: !row.enabled }, 'update')">
                  <a-button type="link" :disabled="saving">{{ row.enabled ? '停用' : '启用' }}</a-button>
                </a-popconfirm>
                <a-popconfirm v-if="allowed('delete')" :title="managed(row) ? '解绑后，网关下次同步可能恢复此绑定。继续解绑？' : '解除视频绑定？平台设备将保留。'" @confirm="change(row, 'remove')">
                  <a-button type="link" danger :disabled="saving">解绑</a-button>
                </a-popconfirm>
              </div>
            </article>
          </div>
        </main>
      </div>
    </div>
    <GatewayPanel v-if="gatewayPanel && has(rights.gateways, 'query')" :can-save="has(rights.gateways, 'save')"
                  :can-delete="has(rights.gateways, 'delete')" :query-devices="has(rights.instances, 'query')"
                  :query-products="has(rights.products, 'query')" @close="gatewayPanel = false" @changed="refresh(true)" />
    <BindingEditor v-if="editor" :item="editor.item" :parent-id="group" :saving="saving" @close="editor = undefined"
                   @save="change($event, editor?.item ? 'update' : 'create')" />
    <Preview v-if="preview" :item="preview" :can-snapshot="allowed('snapshot')" :downloading="taking" @close="preview = undefined" @snapshot="snapshot(preview)" />
  </a-config-provider>
</template>
