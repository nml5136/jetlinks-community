<script setup lang="ts">
import { computed, watch } from 'vue'
import { visible, type Field } from './drivers'

// The caller passes a local draft. The saved channel is never mutated by a form.
const props = defineProps<{ fields: Field[]; draft: object }>()
const values = computed(() => props.draft as Record<string, string | number | boolean | undefined>)
const shown = computed(() => props.fields.filter(field => visible(field, props.draft)))
watch(shown, fields => {
  for (const field of fields) {
    if (values.value[field.key] == null && field.initial != null && field.required)
      values.value[field.key] = field.initial
  }
})
</script>

<template>
  <a-form-item v-for="field in shown" :key="field.key" :class="{ full: field.type === 'TEXT' }"
               :extra="field.hint" :label="field.label" :name="field.key" :required="field.required">
    <a-switch v-if="field.type === 'BOOLEAN'" :checked="Boolean(values[field.key])"
              @update:checked="values[field.key] = $event" />
    <a-select v-else-if="field.type === 'SELECT'" :value="values[field.key] as string" :allow-clear="!field.required"
              :options="field.options.map(value => ({ label: value, value }))"
              @update:value="values[field.key] = $event as string" />
    <a-input v-else-if="field.type === 'TEXT'" :value="values[field.key] as string" :placeholder="'请输入' + field.label"
             @update:value="values[field.key] = $event" />
    <a-input-number v-else :value="values[field.key] as number" :min="field.min ?? undefined" :max="field.max ?? undefined"
                    :precision="field.type === 'INTEGER' ? 0 : undefined"
                    @update:value="values[field.key] = $event ?? undefined" />
  </a-form-item>
</template>
