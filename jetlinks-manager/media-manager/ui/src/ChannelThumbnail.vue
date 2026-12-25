<script setup lang="ts">
import { ref } from 'vue'
import { PictureOutlined, PlayCircleOutlined, ReloadOutlined } from '@ant-design/icons-vue'
import type { Thumbnail } from './thumbnails'

defineProps<{
  image?: Thumbnail | null; name: string; available: boolean; loading: boolean; canSnapshot: boolean; canPlay: boolean
}>()
const emit = defineEmits<{ (e: 'preview'): void; (e: 'capture'): void }>()
const brokenUrl = ref('')
</script>

<template>
  <div class="thumbnail">
    <template v-if="canSnapshot && image && image.url !== brokenUrl">
      <img :src="image.url" :alt="name + ' 通道截图'" loading="lazy" @error="brokenUrl = image.url" />
      <span class="stamp">截图获取于 {{ image.loadedAt }}</span>
      <button v-if="canPlay && available" class="open-preview" type="button" :aria-label="'预览 ' + name" @click="emit('preview')">
        <PlayCircleOutlined />
      </button>
      <a-button v-if="available" class="refresh" size="small" title="刷新截图" :aria-label="'刷新截图 ' + name"
                :loading="loading" @click="emit('capture')">
        <template #icon><ReloadOutlined /></template>
      </a-button>
    </template>
    <a-spin v-else-if="available && canSnapshot && loading" />
    <div v-else class="placeholder">
      <PictureOutlined />
      <span v-if="!canSnapshot || !available">{{ !canSnapshot ? '无截图权限' : '暂无画面' }}</span>
      <a-button v-else ghost size="small" title="临时取流，截图后自动释放" @click="emit('capture')">
        {{ image === undefined ? '获取截图' : '重新获取截图' }}
      </a-button>
    </div>
  </div>
</template>

<style scoped>
.thumbnail {
  position: relative;
  display: grid;
  place-items: center;
  width: 100%;
  aspect-ratio: 16 / 9;
  background: #121e2c;
  color: white;
}
img, .open-preview { position: absolute; inset: 0; width: 100%; height: 100%; }
img { object-fit: cover; }
.placeholder { display: grid; justify-items: center; gap: 6px; color: #b5c4d6; }
.placeholder .anticon { font-size: 28px; }
.refresh.ant-btn { position: absolute; top: 8px; right: 10px; }
.stamp {
  position: absolute;
  bottom: 8px;
  right: 10px;
  padding: 1px 6px;
  border-radius: 3px;
  font-size: 12px;
  font-variant-numeric: tabular-nums;
  background: rgba(0, 0, 0, .62);
}
.open-preview {
  display: grid;
  place-items: center;
  border: 0;
  font-size: 36px;
  color: white;
  background: rgba(0, 0, 0, .32);
  cursor: pointer;
  opacity: 0;
}
.open-preview:hover, .open-preview:focus-visible { opacity: 1; outline-offset: -3px; }
</style>
