<script setup lang="ts">
import { computed, ref } from 'vue'
import { checkPoint, intervalText, propertyOptions, type Collector, type SamplePoint, type Point, type Property } from './model'
import { activeFields, createPoint, checkGenericPoint, location, modbus, type Driver } from './drivers'
import DriverFields from './DriverFields.vue'
import ModbusFields from './ModbusFields.vue'

const props = defineProps<{
  driver: Driver
  collector: Collector
  point?: SamplePoint
  properties: Property[]
  saving: boolean
}>()
const emit = defineEmits<{
  (e: 'save', points: SamplePoint[]): void
  (e: 'close'): void
}>()
const p = ref<SamplePoint>(props.point ? { ...props.point } : createPoint(props.driver))
const error = ref('')
const options = computed(() => propertyOptions(props.properties))

function suggestUnit() {
  const point = p.value
  if (!point.unit) point.unit = props.properties.find(v => v.id === point.propertyId)?.unit
}

function submit() {
  const point = activeFields(props.driver.point, p.value)
  point.name = point.name.trim()
  point.unit = point.unit?.trim() || undefined
  const points = props.collector.points
  if (modbus(props.driver)) {
    const draft = point as Point
    error.value = checkPoint(draft) ?? ''
    if (!error.value && (points as Point[]).some(v =>
      v.id !== draft.id && v.function === draft.function && v.address === draft.address)) {
      error.value = '本采集器在此功能区已有相同起始地址'
    }
  } else {
    error.value = checkGenericPoint(props.driver, point) ?? ''
  }
  if (error.value) return
  emit('save', props.point ? points.map(v => v.id === point.id ? point : v) : [...points, point])
}
</script>

<template>
  <a-modal centered :body-style="{ maxHeight: 'calc(100dvh - 150px)', overflowY: 'auto' }"
           visible :width="720" :title="point ? '编辑点位' : '新增点位'" ok-text="保存" :confirm-loading="saving"
           :mask-closable="false" @cancel="!saving && emit('close')" @ok="submit">
    <a-form layout="vertical" class="fields" :model="p">
      <a-form-item label="点位名称" name="name" required><a-input v-model:value.trim="p.name" placeholder="请输入点位名称" /></a-form-item>
      <ModbusFields v-if="modbus(driver)" :draft="p" />
      <DriverFields v-else :fields="driver.point" :draft="p" />
      <a-form-item v-if="driver.id === 'S7'" class="full" label="读取地址">
        <a-typography-text code>{{ location(driver, p).join(' · ') }}</a-typography-text>
      </a-form-item>
      <a-form-item label="采集周期 (ms)" name="interval" extra="填 0 仅手动试读">
        <a-input-number v-model:value="p.interval" :min="0" :max="86400000" :precision="0"
                        :placeholder="'继承采集器 · ' + intervalText(collector.interval)" />
      </a-form-item>
      <a-form-item label="单位" name="unit"><a-input v-model:value.trim="p.unit" :maxlength="64" /></a-form-item>
      <a-form-item v-if="collector.deviceId" label="设备属性" name="propertyId">
        <a-select v-model:value="p.propertyId" :options="options" show-search option-filter-prop="label" allow-clear
                  placeholder="不映射" @change="suggestUnit" />
      </a-form-item>
    </a-form>
    <a-alert v-if="error" type="error" show-icon :message="error" />
  </a-modal>
</template>
