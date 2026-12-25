<script setup lang="ts">
import { computed } from 'vue'
import { areas, isBits, supportsUnsigned, widths, type Point, type SamplePoint } from './model'

const props = defineProps<{ draft: SamplePoint }>()
const p = computed(() => props.draft as Point)
const functions = Object.entries(areas).map(([value, { label }]) => ({ value, label }))
const types = Object.keys(widths).filter(t => t !== 'bits').map(value => ({ label: value, value }))
const orders = [{ value: 'BIG', label: '大端 BIG' }, { value: 'LITTLE', label: '小端 LITTLE' }]
const bits = computed(() => isBits(p.value.function))
const width = computed(() => widths[p.value.type])
const layout = computed(() => p.value.endian === 'BIG'
  ? p.value.endianIn === 'BIG' ? 'ABCD' : 'BADC'
  : p.value.endianIn === 'BIG' ? 'CDAB' : 'DCBA')

function changeArea() {
  if (bits.value !== (p.value.type === 'bits')) changeType()
}

function changeType() {
  const point = p.value
  if (bits.value) point.type = 'bits'
  else if (point.type === 'bits') point.type = 'int16'
  if (!supportsUnsigned(point.type)) point.unsigned = false
  point.readIndex = undefined
  if (!width.value) {
    point.scaleFactor = 1
    point.min = point.max = point.scale = undefined
  }
  point.quantity = Math.max(1, Math.ceil(width.value / 2))
}
</script>

<template>
  <a-form-item label="功能区" name="function" required>
    <a-select v-model:value="p.function" :options="functions" @change="changeArea" />
  </a-form-item>
  <a-form-item label="零基地址" name="address" required
               :extra="p.address != null && p.address < 9999 ? '常用 PLC 地址 ' + (areas[p.function].base + p.address) : ''">
    <a-input-number v-model:value="p.address" :min="0" :max="65535" :precision="0" />
  </a-form-item>
  <a-form-item :label="bits ? '位数量' : '寄存器数量'" name="quantity" required>
    <a-input-number v-model:value="p.quantity" :min="1" :max="bits ? 2000 : 125" :precision="0" />
  </a-form-item>
  <a-form-item v-if="!bits" label="数据类型" name="type" required>
    <a-select v-model:value="p.type" :options="types" @change="changeType" />
  </a-form-item>
  <a-form-item v-if="supportsUnsigned(p.type)" label="整数格式" name="unsigned">
    <a-switch v-model:checked="p.unsigned" checked-children="无符号" un-checked-children="有符号" />
  </a-form-item>
  <template v-if="width">
    <a-form-item v-if="width > 1" :label="width === 4 ? '字序' : '字节序'" name="endian">
      <a-select v-model:value="p.endian" :options="orders" />
    </a-form-item>
    <a-form-item v-if="width === 4" label="字内字节序" name="endianIn" :extra="'内存布局 ' + layout">
      <a-select v-model:value="p.endianIn" :options="orders" />
    </a-form-item>
    <a-form-item label="字节偏移" name="readIndex">
      <a-input-number v-model:value="p.readIndex" :min="0" :precision="0" :placeholder="width === 1 ? '默认 1，首个寄存器低字节' : '默认 0'" />
    </a-form-item>
    <a-form-item label="缩放因子" name="scaleFactor" required><a-input-number v-model:value="p.scaleFactor" /></a-form-item>
    <a-form-item label="保留小数位数" name="scale"><a-input-number v-model:value="p.scale" :min="0" :max="16" :precision="0" placeholder="不限" /></a-form-item>
    <a-form-item label="量程下限" name="min"><a-input-number v-model:value="p.min" placeholder="不限" /></a-form-item>
    <a-form-item label="量程上限" name="max"><a-input-number v-model:value="p.max" placeholder="不限" /></a-form-item>
  </template>
</template>
