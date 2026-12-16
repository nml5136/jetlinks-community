<script setup lang="ts">
import { computed, onUnmounted, ref, watch } from 'vue'
import { message } from 'ant-design-vue'
import { ReloadOutlined } from '@ant-design/icons-vue'
import * as api from './api'
import { location, modbus, type Driver } from './drivers'
import { checkMapping, intervalText, qualities,
  type Channel, type Collector, type Diagnostic, type SamplePoint as Point, type Property, type Reading } from './model'
import { download } from './sheet'
import PointEditor from './PointEditor.vue'
import BatchEditor from './BatchEditor.vue'

const props = defineProps<{
  driver: Driver
  channel: Channel
  collector: Collector
  canSave: boolean
  canRead: boolean
  saving: boolean
  save: (channel: Channel) => Promise<boolean>
}>()
const filter = ref('')
const selected = ref<string[]>([])
const editor = ref<'point' | 'mapping' | 'import'>()
const editing = ref<Point>()
const properties = ref<Property[]>([])
const propertyError = ref('')
const statusError = ref('')
const status = ref(new Map<string, Diagnostic>())
const trial = ref(new Map<string, Reading>())
const reading = ref(false)
const checking = ref(false)
const visible = computed(() => props.collector.points.filter(p =>
  [p.name, p.propertyId, ...location(props.driver, p)].some(v => v?.toLowerCase().includes(filter.value.toLowerCase()))))
const columns = computed(() => [
  { title: '点位 / 属性', key: 'name', width: 130 },
  { title: modbus(props.driver) ? '功能区 / 地址' : '点位参数', key: 'location', width: 140 },
  { title: '周期', key: 'period', width: 88 },
  { title: '轮询值 / 原始数据', key: 'value', width: 145 },
  { title: '质量 / 采集时间', key: 'quality', width: 152 },
  { title: '上次有效时间', key: 'lastGood', width: 120 },
  ...(props.canSave ? [{ title: '操作', key: 'actions', width: 106, fixed: 'right' }] : []),
])
const rows = computed(() => visible.value.map(p => ({
  point: p, id: p.id, location: location(props.driver, p), data: status.value.get(p.id),
})))
const trialRows = computed(() => props.collector.points.filter(p => trial.value.has(p.id))
  .map(p => ({ id: p.id, name: p.name, unit: p.unit, data: trial.value.get(p.id) })))
const trialColumns = [
  { title: '点位', dataIndex: 'name', width: 124 },
  { title: '试读值 / 原始数据', key: 'value', width: 168 },
  { title: '质量 / 时间', key: 'quality', width: 168 },
  { title: '异常信息', dataIndex: ['data', 'error'], width: 188 },
]
const formatTime = (ts?: number) => ts == null ? '—' : new Date(ts).toLocaleString('zh-CN', { hour12: false })
const quality = (v: Reading) => qualities[v.quality] ?? [v.quality, 'default']

watch(() => props.collector.deviceId, async (id, _, cleanup) => {
  properties.value = []
  propertyError.value = ''
  if (!id || !props.canSave) return
  const controller = new AbortController()
  cleanup(() => controller.abort())
  try {
    const data = await api.properties(id, controller.signal)
    if (!controller.signal.aborted) properties.value = data
  } catch (e) {
    if (!controller.signal.aborted) propertyError.value = '获取物模型失败：' + (e instanceof Error ? e.message : String(e))
  }
}, { immediate: true })

// Poll sequentially. Switching the collector or replacing the channel version
// cancels outstanding requests and clears samples from the previous point table.
let check: AbortController | undefined
let testRead: AbortController | undefined
let timer: number | undefined
function stop() {
  clearTimeout(timer)
  check?.abort()
  testRead?.abort()
  reading.value = false
  checking.value = false
}
async function refresh() {
  if (checking.value || !props.collector.points.length) return
  clearTimeout(timer)
  const controller = check = new AbortController()
  checking.value = true
  try {
    const data = await api.diagnostics(props.channel.id, controller.signal)
    if (controller.signal.aborted) return
    status.value = new Map(data.filter(d => d.collectorId === props.collector.id).map(d => [d.pointId, d]))
    statusError.value = ''
  } catch (e) {
    if (!controller.signal.aborted) {
      statusError.value = '轮询诊断更新失败：' + (e instanceof Error ? e.message : String(e))
      status.value.clear()
    }
  } finally {
    if (!controller.signal.aborted) {
      checking.value = false
      if (props.channel.enabled) timer = window.setTimeout(refresh, 5000)
    }
  }
}
watch(() => props.channel, () => {
  stop()
  selected.value = []
  trial.value.clear()
  status.value.clear()
  statusError.value = ''
  refresh()
}, { immediate: true })
onUnmounted(stop)

async function read() {
  if (reading.value) return
  const controller = testRead = new AbortController()
  reading.value = true
  try {
    const ids = selected.value.length ? selected.value : visible.value.map(p => p.id)
    const data = await api.read(props.channel.id, props.collector.id, ids, controller.signal)
    if (!controller.signal.aborted) trial.value = new Map(data.map(d => [d.pointId, d]))
  } catch (e) {
    if (!controller.signal.aborted) message.error(e instanceof Error ? e.message : '试读失败')
  } finally {
    if (!controller.signal.aborted) reading.value = false
  }
}

function edit(p?: Point) {
  editing.value = p
  editor.value = 'point'
}

async function savePoints(points: Point[]) {
  const error = checkMapping(points, props.collector.deviceId, properties.value.length ? properties.value : undefined)
  if (error) return message.error(error)
  const collectors = props.channel.collectors.map(c => c.id === props.collector.id ? { ...c, points } : c)
  if (await props.save({ ...props.channel, collectors })) editor.value = undefined
}
function remove(id: string) {
  return savePoints(props.collector.points.filter(p => p.id !== id))
}
function onSelection(keys: string[]) {
  selected.value = keys
}
</script>

<template>
  <div class="bar points">
    <a-space wrap>
      <h3>点表 ({{ collector.points.length }})</h3>
      <a-input v-model:value="filter" :placeholder="modbus(driver) ? '点位名称、属性或地址' : '点位名称、属性或参数'" aria-label="筛选点位" allow-clear @change="selected = []" />
    </a-space>
    <a-space wrap>
      <a-button aria-label="刷新轮询诊断" title="刷新轮询诊断" :loading="checking" @click="refresh">
        <template #icon><ReloadOutlined /></template>
      </a-button>
      <a-button v-if="canSave" type="primary" @click="edit()">新增点位</a-button>
      <a-button v-if="canSave" @click="editor = 'import'">导入点表</a-button>
      <a-button v-if="canSave && collector.deviceId" :disabled="!properties.length || !collector.points.length"
                @click="editor = 'mapping'">批量映射</a-button>
      <a-button v-if="canRead" :disabled="!visible.length" :loading="reading" @click="read">
        {{ selected.length ? '试读所选 (' + selected.length + ')' : filter ? '试读筛选结果' : '全部试读' }}
      </a-button>
      <a-button :disabled="!collector.points.length" @click="download(collector.points, 'csv', collector.name, driver)">导出 CSV</a-button>
      <a-button :disabled="!collector.points.length" @click="download(collector.points, 'json', collector.name, driver)">导出 JSON</a-button>
    </a-space>
  </div>
  <a-alert v-if="propertyError" type="warning" :message="propertyError" show-icon />
  <a-alert v-if="statusError" type="error" :message="statusError" show-icon />
  <a-table row-key="id" :columns="columns" :data-source="rows" size="middle" :scroll="{ x: 900 }"
           :pagination="{ defaultPageSize: 20, hideOnSinglePage: true }"
           :row-selection="canRead ? { selectedRowKeys: selected, onChange: onSelection } : undefined">
    <template #bodyCell="{ column, record }">
      <template v-if="column.key === 'name'">
        <strong>{{ record.point.name }}</strong>
        <small>{{ record.point.propertyId || '未映射' }}</small>
      </template>
      <template v-else-if="column.key === 'location'">
        {{ record.location[0] }}
        <small v-if="record.location[1]">{{ record.location[1] }}</small>
      </template>
      <template v-else-if="column.key === 'period'">{{ intervalText(record.point.interval ?? collector.interval) }}</template>
      <template v-else-if="column.key === 'value'">
        {{ record.data?.value ?? '—' }} {{ record.data?.value != null ? record.point.unit : '' }}
        <small>{{ record.data?.raw }}</small>
      </template>
      <template v-else-if="column.key === 'quality'">
        <template v-if="record.data">
          <a-tag :color="quality(record.data)[1]">{{ quality(record.data)[0] }}</a-tag>
          <small>{{ formatTime(record.data.timestamp) }}</small>
          <small v-if="record.data.error">{{ record.data.error }}</small>
        </template>
        <template v-else>暂无样本</template>
      </template>
      <template v-else-if="column.key === 'lastGood'">{{ formatTime(record.data?.lastGoodTime) }}</template>
      <template v-else-if="column.key === 'actions'">
        <a-button type="link" size="small" @click="edit(record.point)">编辑</a-button>
        <a-popconfirm title="确认删除点位？" @confirm="remove(record.id)">
          <a-button type="link" size="small" danger>删除</a-button>
        </a-popconfirm>
      </template>
    </template>
  </a-table>
  <PointEditor :driver="driver" v-if="editor === 'point'" :point="editing" :collector="collector" :properties="properties"
               :saving="saving" @close="editor = undefined" @save="savePoints" />
  <BatchEditor :driver="driver" v-else-if="editor" :mapping="editor === 'mapping'" :collector="collector" :properties="properties"
               :saving="saving" @close="editor = undefined" @save="savePoints" />
  <a-modal centered :body-style="{ maxHeight: 'calc(100dvh - 150px)', overflowY: 'auto' }"
           v-if="trial.size" visible title="试读结果" :width="780" :footer="null" @cancel="trial.clear()">
    <p>试读不会上报设备属性，也不会更新轮询诊断。</p>
    <a-table row-key="id" size="small" :columns="trialColumns" :data-source="trialRows"
             :pagination="{ pageSize: 10, hideOnSinglePage: true }" :scroll="{ x: 648 }">
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'value'">
          {{ record.data.value ?? '—' }} {{ record.data.value != null ? record.unit : '' }}
          <small>{{ record.data.raw }}</small>
        </template>
        <template v-if="column.key === 'quality'">
          <a-tag :color="quality(record.data)[1]">{{ quality(record.data)[0] }}</a-tag>
          <small>{{ formatTime(record.data.timestamp) }}</small>
        </template>
      </template>
    </a-table>
  </a-modal>
</template>
