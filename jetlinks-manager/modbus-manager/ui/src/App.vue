<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { message } from 'ant-design-vue'
import zhCN from 'ant-design-vue/es/locale/zh_CN'
import { PlusOutlined, ReloadOutlined } from '@ant-design/icons-vue'
import * as api from './api'
import { describe, type Driver } from './drivers'
import { intervalText, type Channel, type Collector } from './model'
import EndpointEditor from './EndpointEditor.vue'
import Points from './Points.vue'

const providers = ref<Driver[]>([])
const driverFor = (item: Channel) => providers.value.find(d => d.id === item.provider)
const channels = ref<Channel[]>([])
const actions = ref(new Set<string>())
const allowed = (action: string) => actions.value.has('*') || actions.value.has(action)
const selected = ref('')
const unit = ref('')
const channel = computed(() => channels.value.find(c => c.id === selected.value))
const driver = computed(() => channel.value && driverFor(channel.value))
const collector = computed(() => channel.value?.collectors.find(c => c.id === unit.value))
const collectors = computed(() => channel.value?.collectors.map(c => ({
  label: [c.name, describe(driver.value?.collector ?? [], c)].filter(Boolean).join(' · '), value: c.id,
})))
const editor = ref<'channel' | 'collector'>()
const adding = ref(false)
const busy = ref(false)
const loadError = ref('')
const saving = ref(false)

function select(item?: Channel, collectorId?: string) {
  selected.value = item?.id ?? ''
  unit.value = item?.collectors.find(c => c.id === collectorId)?.id ?? item?.collectors[0]?.id ?? ''
}

async function load() {
  if (busy.value || saving.value) return
  busy.value = true
  loadError.value = ''
  try {
    const [data, rights, installed] = await Promise.all([api.list(), api.permissions(), api.providers()])
    providers.value = installed
    actions.value = rights
    channels.value = data
    select(channel.value ?? data[0], unit.value)
  } catch (e) {
    loadError.value = e instanceof Error ? e.message : '加载通道失败'
  } finally {
    busy.value = false
  }
}
onMounted(load)

function edit(kind: 'channel' | 'collector', create = false) {
  adding.value = create
  editor.value = kind
}

// The server replaces a complete channel at its expected version. Only update
// the local baseline from the returned version after a successful commit.
async function save(draft: Channel, collectorId = unit.value) {
  if (saving.value || busy.value) return false
  saving.value = true
  try {
    const saved = await api.save(draft, !channels.value.some(c => c.id === draft.id))
    channels.value = channels.value.some(c => c.id === saved.id)
      ? channels.value.map(c => c.id === saved.id ? saved : c)
      : [...channels.value, saved]
    select(saved, collectorId)
    editor.value = undefined
    message.success({ key: 'saved', content: '配置已保存' })
    return true
  } catch (e) {
    message.error(e instanceof Error ? e.message : '保存失败')
    return false
  } finally {
    saving.value = false
  }
}

async function removeChannel(item: Channel) {
  if (saving.value || busy.value) return
  saving.value = true
  try {
    await api.remove(item)
    channels.value = channels.value.filter(c => c.id !== item.id)
    select(channels.value[0])
    message.success('通道已删除')
  } catch (e) {
    message.error(e instanceof Error ? e.message : '删除失败')
  } finally {
    saving.value = false
  }
}
function removeCollector(item: Channel, id: string) {
  return save({ ...item, collectors: item.collectors.filter(c => c.id !== id) })
}
</script>

<template>
  <a-config-provider :locale="zhCN">
    <div class="layout">
      <aside>
        <div class="bar">
          <h2>采集通道</h2>
          <a-space>
            <a-button type="text" aria-label="刷新通道" title="刷新通道" :loading="busy" :disabled="saving" @click="load">
              <template #icon><ReloadOutlined /></template>
            </a-button>
            <a-button v-if="allowed('save') && channels.length && providers.length" aria-label="新增通道" title="新增通道" type="primary"
                      :disabled="busy || saving" @click="edit('channel', true)">
              <template #icon><PlusOutlined /></template>
            </a-button>
          </a-space>
        </div>
        <a-alert v-if="loadError" type="error" show-icon :message="loadError" />
        <a-spin v-if="busy" />
        <nav v-else-if="channels.length" aria-label="选择通道">
          <a-button v-for="item in channels" :key="item.id" block type="text" class="channel"
                    :aria-current="selected === item.id" :disabled="saving" @click="select(item)">
            <strong><a-badge :status="item.enabled ? 'processing' : 'default'" /> {{ item.name }}</strong>
            <span>{{ driverFor(item)?.name ?? item.provider }} · {{ item.collectors.length }} 个采集器</span>
          </a-button>
        </nav>

      </aside>
      <main v-if="channel && !loadError" :inert="busy || saving ? '' : undefined">
        <div class="bar">
          <h2>{{ channel.name }} <a-tag>{{ driver?.name ?? channel.provider }}</a-tag><a-tag v-if="driver" :color="channel.enabled ? 'blue' : undefined">{{ channel.enabled ? '轮询已启用' : '轮询已停用' }}</a-tag></h2>
          <a-space wrap>
            <a-button v-if="driver && allowed('save')" @click="edit('channel')">编辑通道</a-button>
            <a-popconfirm v-if="driver && allowed('save')" :title="channel.enabled ? '停用该通道的全部轮询？' : '按已保存的点表开始轮询？'"
                          @confirm="save({ ...channel, enabled: !channel.enabled })">
              <a-button>{{ channel.enabled ? '停用轮询' : '启用轮询' }}</a-button>
            </a-popconfirm>
            <a-popconfirm v-if="allowed('delete')" title="删除通道及其全部采集器和点位？" @confirm="removeChannel(channel)">
              <a-button danger>删除通道</a-button>
            </a-popconfirm>
          </a-space>
        </div>
        <a-alert v-if="!driver" type="warning" show-icon
                 :message="'未安装驱动 ' + channel.provider + '。配置已保留，请恢复驱动并重启服务后再操作。'" />
        <template v-else>
          <a-typography-text type="secondary">
            {{ describe(driver.channel, channel) }}　超时 {{ channel.requestTimeout }} ms
          </a-typography-text>
          <div class="bar units">
            <a-space wrap>
              <h3>采集器</h3>
              <a-select v-if="collector" v-model:value="unit" aria-label="选择采集器" show-search option-filter-prop="label"
                        :options="collectors" class="units-select" />
            </a-space>
            <a-space v-if="allowed('save')" wrap>
              <a-button @click="edit('collector', true)">新增采集器</a-button>
              <a-button v-if="collector" @click="edit('collector')">编辑采集器</a-button>
              <a-popconfirm v-if="collector" title="删除此采集器及其全部点位？" @confirm="removeCollector(channel, unit)">
                <a-button danger>删除采集器</a-button>
              </a-popconfirm>
            </a-space>
          </div>
          <template v-if="collector">
            <a-typography-text type="secondary">
              设备 {{ collector.deviceId || '未绑定' }}　默认周期 {{ intervalText(collector.interval) }}
            </a-typography-text>
            <Points :driver="driver" :key="channel.id + ':' + collector.id" :collector="collector" :channel="channel" :save="save"
                    :saving="saving" :can-save="allowed('save')" :can-read="allowed('read')" />
          </template>
          <a-empty v-else description="新增采集器，配置采集参数和设备映射" />
        </template>
      </main>
      <main v-else-if="!busy && !loadError" class="placeholder">
        <a-empty :description="providers.length ? '暂无通道' : '未安装采集驱动'">
          <a-button v-if="allowed('save') && providers.length" type="primary" @click="edit('channel', true)">创建第一个通道</a-button>
        </a-empty>
      </main>
    </div>
    <EndpointEditor v-if="editor" :providers="providers" :kind="editor" :adding="adding" :channel="channel" :collector="collector"
                    :saving="saving" @save="save" @close="editor = undefined" />
  </a-config-provider>
</template>
