<script setup lang="ts">
import { computed, ref } from 'vue'
import { createPoint, location, modbus, type Driver } from './drivers'
import { matchProperties, propertyOptions, type SamplePoint as Point, type Collector, type Property } from './model'
import { download, preview, type Format } from './sheet'

const props = defineProps<{
  driver: Driver
  mapping: boolean
  collector: Collector
  properties: Property[]
  saving: boolean
}>()
const emit = defineEmits<{
  (e: 'save', points: Point[]): void
  (e: 'close'): void
}>()
const points = ref<Point[]>(props.mapping ? props.collector.points.map(p => ({ ...p })) : [])
const imported = ref<Point[]>([])
const added = ref(0)
const pro = ref(false)
const busy = ref(false)
const error = ref('')
const options = computed(() => propertyOptions(props.properties))
const example = { ...createPoint(props.driver), id: '', name: '温度', unit: '℃',
  ...(modbus(props.driver) ? { scaleFactor: 0.1, scale: 1 } : {}),
  ...(props.driver.id === 'OPC_UA' ? { nodeId: 'ns=2;s=Temperature' } : {}) }
const columns = [
  { title: '点位', dataIndex: 'name', width: 120 },
  { title: modbus(props.driver) ? '功能区 / 零基地址' : '点位参数', key: 'address', width: 160 },
  ...(modbus(props.driver) ? [{ title: '类型 × 倍率', key: 'type', width: 125 }] : []),
  { title: '单位', dataIndex: 'unit', width: 60 },
  { title: '设备属性', key: 'property', width: 235 },
]
function template(format: Format) {
  download([example], format, props.driver.name + '点表模板', props.driver)
}
async function choose(event: Event) {
  const input = event.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  error.value = ''
  points.value = []
  imported.value = []
  pro.value = false
  busy.value = true
  try {
    const ext = file.name.toLowerCase().split('.').pop()
    if (ext !== 'json' && ext !== 'csv') throw new Error('请选择 CSV 或 JSON 文件')
    const result = preview(await file.text(), ext, props.collector, props.driver)
    added.value = result.added
    pro.value = result.pro
    imported.value = result.imported
    points.value = result.points
  } catch (e) {
    error.value = e instanceof Error ? e.message : '读取点表失败'
  } finally {
    busy.value = false
    input.value = ''
  }
}
</script>

<template>
  <a-modal centered :body-style="{ maxHeight: 'calc(100dvh - 150px)', overflowY: 'auto' }"
           visible :title="mapping ? '批量映射' : '导入点表'" :width="840" :mask-closable="false"
           :confirm-loading="saving" :ok-button-props="{ disabled: !points.length || busy }"
           ok-text="确认保存" @cancel="!saving && emit('close')" @ok="emit('save', points)">
    <template v-if="mapping">
      <a-space wrap>
        <a-button @click="points = matchProperties(points, properties)">按名称匹配</a-button>
        <a-typography-text type="secondary">仅匹配名称或属性 ID 唯一对应的未映射点位</a-typography-text>
      </a-space>
    </template>
    <template v-else>
      <a-space wrap>
        <a-button @click="template('csv')">CSV 模板</a-button>
        <a-button @click="template('json')">JSON 模板</a-button>
        <input type="file" aria-label="选择点表" accept=".csv,.json" :disabled="busy || saving" @change="choose" />
      </a-space>
      <p v-if="modbus(driver)">地址从 0 开始。按点位 ID 更新整行，ID 留空时匹配功能区和零基地址。未匹配则新增，表外点位保持不变。</p>
      <p v-else>按点位 ID 更新整行，ID 留空则新增。表外点位保持不变。</p>
      <a-alert v-if="error" type="error" show-icon :message="error" />
      <a-alert v-if="pro" type="warning" show-icon
               message="Pro 只读点表不含端序和属性映射。导入按 BIG/BIG 覆盖整行，请先停用轮询，核对端序并重新映射。" />
      <a-alert v-if="imported.length" type="info" show-icon :message="'新增 ' + added + ' 个点位，更新 ' + (imported.length - added) + ' 个点位'" />
    </template>
    <a-table v-if="points.length" class="batch" row-key="id" size="small" :columns="columns" :scroll="{ x: 700 }"
             :data-source="mapping ? points : imported" :pagination="{ pageSize: 10, showSizeChanger: false }">
      <template #bodyCell="{ column, record }">
        <template v-if="column.key === 'address'">{{ location(driver, record)[0] }}
          <small v-if="!modbus(driver)">{{ location(driver, record)[1] }}</small></template>
        <template v-if="column.key === 'type'">{{ record.type }} × {{ record.scaleFactor }}</template>
        <template v-if="column.key === 'property'">
          <a-select v-if="mapping" v-model:value="record.propertyId" show-search option-filter-prop="label"
                    :aria-label="record.name + '的设备属性'" :options="options" allow-clear placeholder="不映射" style="width: 100%" />
          <template v-else>{{ record.propertyId || '—' }}</template>
        </template>
      </template>
    </a-table>
  </a-modal>
</template>
