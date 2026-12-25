<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { PlusOutlined, ReloadOutlined, SearchOutlined, SyncOutlined } from '@ant-design/icons-vue'
import { message } from 'ant-design-vue'
import { gatewayStatus, protocolNames, type Gateway } from './model'
import { type GatewayConfig } from './gatewayConfig'
import GatewayEditor from './GatewayEditor.vue'
import * as api from './api'

const props = defineProps<{ canSave: boolean; canDelete: boolean; queryDevices: boolean; queryProducts: boolean }>()
const emit = defineEmits<{ (e: 'close'): void; (e: 'changed'): void }>()
type Operation = 'config' | 'save' | 'delete' | 'start' | 'stop' | 'sync' | 'discover'
const gateways = ref<Gateway[]>([])
const selected = ref('')
const current = computed(() => gateways.value.find(item => selected.value === item.id))
const status = computed(() => current.value && gatewayStatus(current.value))
const options = computed(() => gateways.value.map(item => ({
  label: protocolNames[item.provider] + ' · ' + item.name, value: item.id,
})))
const pending = ref<Operation>()
const addresses = ref<string[]>()
const error = ref('')
const loading = ref(false)
const busy = computed(() => !!pending.value || loading.value)
const editing = ref<{ config: GatewayConfig; addDevice: boolean; address?: string }>()
const editor = ref<InstanceType<typeof GatewayEditor>>()
const editError = ref('')
const title = computed(() => editing.value ? '编辑网关 · ' + editing.value.config.name : '站端网关')
const lifecycle = new AbortController()
const { signal } = lifecycle
let read: AbortController | undefined
let timer: number

function cancelRead() {
  read?.abort()
  read = undefined
  loading.value = false
}

async function reload(auto = false) {
  if (read || editing.value || pending.value || signal.aborted || (auto && document.hidden)) return
  loading.value = !auto
  read = new AbortController()
  const active = read.signal
  try {
    const items = await api.gateways(active)
    if (active.aborted) return
    gateways.value = items
    if (!current.value) {
      selected.value = items[0]?.id ?? ''
      addresses.value = undefined
    }
    error.value = ''
  } catch (e) {
    if (!active.aborted) error.value = e instanceof Error ? e.message : '网关加载失败'
  } finally {
    if (!active.aborted) {
      read = undefined
      loading.value = false
    }
  }
}

async function edit(item: Gateway, addDevice = false, address?: string) {
  if (!props.canSave || busy.value) return
  cancelRead()
  editError.value = ''
  pending.value = 'config'
  try {
    const config = await api.gatewayConfig(item.id, signal)
    if (!signal.aborted) editing.value = { config, addDevice, address }
  } catch (e) {
    if (!signal.aborted) message.error(e instanceof Error ? e.message : '获取网关配置失败')
  } finally {
    pending.value = undefined
  }
}

function close() {
  if (pending.value === 'save') return
  if (!editing.value) emit('close')
  else {
    editing.value = undefined
    editError.value = ''
    void reload()
  }
}

async function save(config: GatewayConfig) {
  if (!editing.value || !props.canSave || busy.value) return
  pending.value = 'save'
  editError.value = ''
  try {
    const saved = await api.saveGateway(config, false, signal)
    if (signal.aborted) return
    selected.value = saved.id
    addresses.value = undefined
    editing.value = undefined
    message.success({ key: 'gateway', content: '已保存网关配置' })
    emit('changed')
  } catch (e) {
    if (!signal.aborted) editError.value = e instanceof Error ? e.message : '保存网关失败'
  } finally {
    pending.value = undefined
    if (!editing.value) void reload()
  }
}

async function run(item: Gateway, action: Exclude<Operation, 'config' | 'save'>) {
  if (item.id !== current.value?.id || editing.value || busy.value) return
  if (action === 'delete' ? !props.canDelete || status.value?.enabled : !props.canSave) return
  if ((action === 'start' || action === 'discover') && !status.value?.configured) return
  cancelRead()
  pending.value = action
  try {
    let notice = ''
    if (action === 'discover') {
      addresses.value = undefined
      addresses.value = await api.discover(item.id, signal)
      return
    }
    if (action === 'delete') {
      await api.removeGateway(item.id, signal)
      notice = '网关已删除，平台设备已保留'
    } else if (action === 'sync') {
      await api.sync(item.id, signal)
      notice = item.provider === 'onvif' ? '同步结束，请核对设备和通道状态' : '已请求国标目录，等待设备上报'
    } else {
      await api.startOrStop(item.id, action === 'start', signal)
      notice = action === 'start' ? '已启动网关' : '已停止网关'
    }
    if (!signal.aborted) message.success({ key: 'gateway', content: notice })
  } catch (e) {
    if (!signal.aborted) message.error(e instanceof Error ? e.message : '网关操作失败')
  } finally {
    pending.value = undefined
    if (!signal.aborted && action !== 'discover') {
      emit('changed')
      void reload()
    }
  }
}

onMounted(() => {
  void reload()
  timer = window.setInterval(() => reload(true), 5000)
})
onBeforeUnmount(() => {
  window.clearInterval(timer)
  cancelRead()
  lifecycle.abort()
})
</script>

<template>
  <a-modal visible centered :title="title" width="min(920px, 96vw)" :mask-closable="false" :closable="pending !== 'save'"
           :body-style="{ maxHeight: 'calc(100dvh - 168px)', overflowY: 'auto' }" @cancel="close">
    <GatewayEditor v-if="editing" ref="editor" :source="editing.config" :add-device="editing.addDevice"
                   :address="editing.address" :query-devices="queryDevices" :query-products="queryProducts"
                   :saving="pending === 'save'" @submit="save" @error="editError = $event" />
    <section v-else class="gateways">
      <div class="chooser">
        <a-select :value="selected || undefined" placeholder="选择站端网关" :options="options" :disabled="!!pending || !gateways.length"
                  :loading="loading" aria-label="选择站端网关" @update:value="selected = $event; addresses = undefined" />
        <a-button aria-label="刷新网关" title="刷新网关" :loading="loading" :disabled="!!pending" @click="reload()">
          <template #icon><ReloadOutlined /></template>
        </a-button>
        <a-button v-if="canSave" type="primary" href="/#/iot/link/accessConfig/detail/:id?view=false" target="_top" :disabled="busy">
          <template #icon><PlusOutlined /></template>前往设备接入网关新增
        </a-button>
      </div>
      <a-alert v-if="error" type="error" show-icon :message="error" />
      <a-empty v-else-if="!current && !loading" description="暂无国标或 ONVIF 网关" />
      <template v-else-if="current && status">
        <div class="operations" :key="current.id">
          <span class="identity">网关 ID　{{ current.id }}</span>
          <a-badge :status="current.running ? 'success' : status.enabled || !status.configured ? 'warning' : 'default'"
                   :text="status.label" />
          <div class="controls">
            <template v-if="canSave">
              <a-button :disabled="busy" :loading="pending === 'config'" @click="edit(current)">编辑网关</a-button>
              <a-button v-if="status.configured && !status.enabled"
                        :disabled="busy" :loading="pending === 'start'" @click="run(current, 'start')">启动网关</a-button>
              <template v-if="status.enabled">
                <a-popconfirm title="停止网关会中断该网关的设备接入，确认停止？" @confirm="run(current, 'stop')">
                  <a-button :disabled="busy" :loading="pending === 'stop'">停止网关</a-button>
                </a-popconfirm>
                <a-popconfirm v-if="current.running" title="同步目录将按照网关配置创建或关联子设备，确认同步？" @confirm="run(current, 'sync')">
                  <a-button aria-label="同步目录" :disabled="busy" :loading="pending === 'sync'">
                    <template #icon><SyncOutlined /></template>同步目录
                  </a-button>
                </a-popconfirm>
              </template>
              <a-button v-if="status.configured && current.provider === 'onvif'" aria-label="发现设备" :disabled="busy"
                        :loading="pending === 'discover'" @click="run(current, 'discover')">
                <template #icon><SearchOutlined /></template>发现设备
              </a-button>
            </template>
            <a-popconfirm v-if="canDelete && !status.enabled" title="删除此网关？已关联的平台设备不会删除。" @confirm="run(current, 'delete')">
              <a-button danger :disabled="busy" :loading="pending === 'delete'">删除网关</a-button>
            </a-popconfirm>
          </div>
        </div>
        <a-alert v-if="!status.configured" type="warning" show-icon message="请先编辑网关，补充接入参数后再启动。" />
        <div v-if="addresses && status.configured" class="discovered">
          <strong>{{ addresses.length ? '发现的设备服务地址' : '本次未发现设备' }}</strong>
          <div v-for="address in addresses" :key="address" class="address">
            <span>{{ address }}</span>
            <a-button v-if="canSave" type="link" :disabled="busy" @click="edit(current, true, address)">接入此设备</a-button>
          </div>
        </div>
        <div class="summary devices">
          <strong>接入设备（{{ current.devices.length }}）</strong>
          <a-button v-if="canSave && status.configured" :disabled="busy" aria-label="添加设备" @click="edit(current, true)">
            <template #icon><PlusOutlined /></template>添加设备
          </a-button>
        </div>
        <small v-if="!current.devices.length">在设备管理中将产品关联到本网关，激活录像机或直连摄像机后，再添加设备。</small>
        <section v-for="device in current.devices" :key="device.deviceId" class="device">
          <div class="summary">
            <strong>{{ device.nvr ? 'NVR' : '直连摄像机' }} · {{ device.deviceId }}</strong>
            <span>{{ device.status }}</span>
            <small v-if="device.updatedAt">{{ new Date(device.updatedAt).toLocaleString('zh-CN', { hour12: false }) }} 更新</small>
          </div>
          <div v-for="channel in device.channels" :key="channel.channelId" class="channel">
            <div>{{ channel.name || channel.channelId }}<small>通道 ID　{{ channel.channelId }}</small></div>
            <div><small>关联设备 ID</small>{{ channel.deviceId || '未绑定' }}</div>
            <div>
              <span v-if="current.provider === 'onvif'">{{ channel.online ? '已获取配置' : '未获取取流地址' }}</span>
              <a-badge v-else :status="channel.online ? 'success' : 'default'" :text="channel.online ? '在线' : '离线'" />
              <small>{{ channel.status }}</small>
            </div>
          </div>
          <small v-if="!device.channels.length">暂无通道记录</small>
        </section>
      </template>
    </section>
    <template #footer>
      <template v-if="editing">
        <a-alert v-if="editError" show-icon type="error" :message="editError" class="error" closable @close="editError = ''" />
        <a-button :disabled="!!pending" @click="close">取消</a-button>
        <a-popconfirm v-if="status?.enabled" title="保存后将重载已启用的网关，可能短暂中断视频接入。确认保存？"
                      @confirm="editor?.submit()">
          <a-button type="primary" :loading="!!pending">保存并重载</a-button>
        </a-popconfirm>
        <a-button v-else type="primary" :loading="!!pending" @click="editor?.submit()">保存网关</a-button>
      </template>
      <a-button v-else aria-label="关闭网关面板" @click="close">关闭</a-button>
    </template>
  </a-modal>
</template>

<style scoped>
.gateways { overflow-wrap: anywhere; }
.chooser { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 16px; }
.chooser .ant-select { flex: 1 1 200px; min-width: 0; }
.operations, .controls, .summary, .address { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }
.controls { margin-left: auto; }
.operations + .ant-alert { margin-top: 12px; }
.identity, .summary strong { font-weight: 600; }
.device, .devices { border-top: 1px solid #f0f0f0; margin-top: 16px; padding-top: 16px; }
.summary { margin-bottom: 10px; }
.address, .summary.devices { justify-content: space-between; }
.summary small { margin-left: auto; }
.channel { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 10px; align-items: center; padding: 10px 0; }
.channel + .channel { border-top: 1px solid #f0f0f0; }
.discovered { background: var(--ant-primary-1); margin-top: 12px; padding: 12px; max-height: 24vh; overflow: auto; }
.gateways small { display: block; color: rgba(0, 0, 0, .58); font-size: 13px; }
.error { text-align: left; margin-bottom: 8px; }
@media (max-width: 640px) {
  .controls, .summary small { margin-left: 0; }
  .channel { grid-template-columns: 1fr 1fr; }
  .channel > :last-child { grid-column: 1 / -1; }
}
</style>
