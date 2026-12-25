<script setup lang="ts">
import { ref, computed, onMounted, onBeforeUnmount } from 'vue'
import { message } from 'ant-design-vue'
import zhCN from 'ant-design-vue/es/locale/zh_CN'
import { ReloadOutlined, PlayCircleOutlined, VideoCameraOutlined, DashboardOutlined, TeamOutlined } from '@ant-design/icons-vue'
import { algorithms, initial, phaseNames, readingText, type Algorithm } from './analytics'
import { headings, samples, sampleConfig, trialCamera, navigate, type Catalog, type Task, type Health, type RecordItem, type Input } from './workbench'
import { json, list, permissions } from './api'
import { canRequestStream, states, stateOf, type Camera } from './model'
import AnalyticsPanel from './AnalyticsPanel.vue'

const props = defineProps<{ section: string }>()
const meter = props.section === 'meters'
const studio = meter || props.section === 'live'
const params = new URLSearchParams(location.search)
const requested = params.get('device') || ''
const selected = ref(requested)
const desired = params.get('algorithm') as Algorithm
const algorithm = ref<Algorithm>(Object.hasOwn(algorithms, desired) ? desired : meter ? 'read-analog' : 'v01-zone-intrusion')
const cameras = ref<Camera[]>([])
const preset = ref<string>()
const kind = ref<'device' | 'rtsp'>('device')
const rtsp = ref('')
const profile = ref<Catalog>({ algorithms: [], models: [], presets: [], rtsp: false })
const tasks = ref<Task[]>([])
const events = ref<RecordItem[]>([])
const health = ref<Health>()
const active = ref<{ input: Input; item: Camera }>()
const filterDevice = ref('')
const filterPhase = ref('')
const filterAlgorithm = ref('')
const test = ref(false)
const error = ref('')
const loading = ref(false)
const busy = ref(false)
const allowed = ref(new Set<string>())
const canSave = computed(() => allowed.value.has('save') || allowed.value.has('*'))
const disabledIds = computed(() => profile.value.algorithms.filter(a => !a.ready || !a.enabled).map(a => a.id))
const camera = computed(() => cameras.value.find(c => c.deviceId === selected.value))
const presets = computed(() => profile.value.presets.filter(p => !meter || p.config.algorithm.startsWith('read-')))
const modes = computed(() => Object.entries(algorithms).filter(([k]) => !meter || k.startsWith('read-'))
  .map(([value, label]) => ({ value, label, disabled: disabledIds.value.includes(value as Algorithm) })))
const local = new AbortController()
let timer: number
const api = <T,>(path: string, method = 'GET', body?: object) => json<T>('/video-ai/' + path, local.signal, method, body)
const stamp = (v: number) => new Date(v).toLocaleString('zh-CN', { hour12: false })
const tab = (section: string, suffix = '') => navigate('video-analytics/' + section + suffix)
const reason = (e: unknown) => (e as Error).message || '操作失败'
const taskStatus: Record<string, string> = { ACCEPTED: '已受理', STARTING: '启动中', RUNNING: '运行中', STOPPED: '暂停', FAILED: '失败' }
const delivery: Record<string, string> = { LOCAL: '本地测试', DELIVERED: '平台已受理', PENDING: '待确认', CANCELLED: '已取消' }

async function load(auto = false) {
  if (loading.value || active.value || local.signal.aborted || (auto && document.hidden)) return
  loading.value = true
  try {
    if (!auto) allowed.value = (await permissions(local.signal)).bindings
    if (props.section === 'tasks') tasks.value = await api<Task[]>('tasks')
    else if (props.section === 'events') {
      const query = new URLSearchParams({ test: String(test.value), device: filterDevice.value.trim(),
        algorithm: filterAlgorithm.value, phase: filterPhase.value })
      events.value = await api<RecordItem[]>('events?' + query)
    } else if (props.section === 'monitor') health.value = await api<Health>('health')
    else {
      profile.value = await api<Catalog>('catalog')
      if (studio) {
        cameras.value = await list(local.signal)
        if (!camera.value) {
          selected.value = requested ? '' : cameras.value.find(canRequestStream)?.deviceId || ''
          if (requested) message.warning('当前设备没有可用的视频绑定，请核对后手动选择摄像机')
        }
        if (!cameras.value.length && profile.value.rtsp && canSave.value) kind.value = 'rtsp'
      }
    }
    error.value = ''
  } catch (e) { error.value = reason(e) }
  finally { loading.value = false }
}

async function operate(action: () => Promise<unknown>, notice: string) {
  if (busy.value) return
  busy.value = true
  try {
    await action()
    message.success(notice)
    await load()
  } catch (e) { error.value = reason(e) }
  finally { busy.value = false }
}

function toggle(key: string, enabled: boolean) {
  void operate(() => api('catalog/' + encodeURIComponent(key), 'PUT', { enabled }), enabled ? '已启用' : '已停用')
}
function stop(task: Task) {
  const url = '/media/analytics/' + encodeURIComponent(task.deviceId) + '/plan/' + task.id + '?version=' + task.version
  void operate(() => task.test ? api('inputs/' + task.ref, 'DELETE') : json(url, local.signal, 'DELETE'), '已停止')
}
async function open(sample?: typeof samples[number]) {
  if (busy.value) return
  const type = sample ? 'sample' : kind.value
  const item = sample ? trialCamera('样本 · ' + sample.name) : type === 'rtsp' ? trialCamera('临时 RTSP 视频流') : camera.value
  if (!item) return
  const cfg = sample ? sampleConfig(sample.id, sample.algorithm) :
    JSON.parse(JSON.stringify(presets.value.find(p => p.name === preset.value)?.config || initial(algorithm.value)))
  if (disabledIds.value.includes(cfg.algorithm)) { message.warning('该算法或依赖模型未启用'); return }
  busy.value = true
  try {
    const source = sample ? { kind: type, deviceId: sample.id } : type === 'rtsp' ?
      { kind: type, uri: rtsp.value.trim() } : { kind: type, deviceId: item.deviceId, version: item.version }
    const data = await api<{ ref: string }>('inputs', 'POST', source)
    active.value = { item, input: { ref: data.ref, kind: type, config: cfg, start: !!sample } }
    error.value = ''
    if (type === 'rtsp') rtsp.value = ''
  } catch (e) { error.value = reason(e) }
  finally { busy.value = false }
}
function choosePreset(name?: string) {
  const cfg = presets.value.find(p => p.name === name)?.config
  if (cfg) algorithm.value = cfg.algorithm
}
function close() {
  active.value = undefined
  void load()
}
onMounted(() => {
  void load()
  if (['tasks', 'monitor'].includes(props.section)) timer = window.setInterval(() => load(true), 5000)
})
onBeforeUnmount(() => { clearInterval(timer); local.abort(); rtsp.value = '' })
</script>

<template>
  <a-config-provider :locale="zhCN">
    <main class="bench">
      <header>
        <h1>{{ headings[section] }}</h1>
        <a-button v-if="section === 'events'" @click="navigate('iot/rule-engine/scene')">场景联动</a-button>
        <a-button v-if="section === 'events'" @click="navigate('iot/Alarm/Configuration')">告警配置</a-button>
        <a-button v-if="section === 'events'" @click="navigate('iot/Alarm/Log')">告警记录</a-button>
        <a-button v-if="studio" @click="tab('resources')">视频资源</a-button>
        <a-button v-else type="primary" @click="tab('live')">新建测试</a-button>
        <a-button :loading="loading" @click="load()"><ReloadOutlined />刷新</a-button>
      </header>
      <a-alert v-if="error" type="error" show-icon :message="error" />
      <template v-if="studio">
        <section>
          <h2><VideoCameraOutlined /> 现场视频</h2>
          <div class="line">
            <a-radio-group v-model:value="kind" button-style="solid">
              <a-radio-button value="device">已接入摄像机</a-radio-button>
              <a-radio-button v-if="canSave && profile.rtsp" value="rtsp">临时 RTSP 拉流</a-radio-button>
            </a-radio-group>
            <a-button type="link" @click="navigate('iot/device/Instance')">设备管理 ↗</a-button>
          </div>
          <div class="form">
            <label v-if="kind === 'rtsp'">视频地址
              <a-input v-model:value="rtsp" type="password" autocomplete="new-password" placeholder="rtsp://用户名:密码@摄像机IP:554/流路径" />
            </label>
            <label v-else>摄像机 / 通道
              <a-select v-model:value="selected" show-search option-filter-prop="label" :placeholder="cameras.length ? '请选择摄像机' : '暂无已绑定摄像机'"
                :options="cameras.map(c => ({ value: c.deviceId, label: [c.deviceName, c.deviceId, c.channelId, states[stateOf(c)].label].filter(Boolean).join(' · '), disabled: !canRequestStream(c) }))" />
            </label>
            <label>业务算法<a-select v-model:value="algorithm" :options="modes" @change="preset = undefined" /></label>
            <label>已有配置<a-select v-model:value="preset" allow-clear placeholder="新建配置" :options="presets.map(p => ({ value: p.name, label: p.name }))" @change="choosePreset" /></label>
            <a-button type="primary" :loading="busy" :disabled="kind === 'rtsp' ? !rtsp.trim() : !camera || !canRequestStream(camera)" @click="open()">
              <PlayCircleOutlined />拉流调试
            </a-button>
          </div>
          <p v-if="kind === 'rtsp'">临时地址仅在本次调试期间使用。仅限站端允许的摄像机网段和端口，含密码的地址请在可信网络或 HTTPS 下使用。正式联动请先绑定设备。</p>
          <p v-else-if="!cameras.length">当前没有摄像机绑定。可在视频资源中接入设备，或先用下方样本验证分析效果。</p>
          <p v-else>先确认实时画面，再画区并开始测试。确认标定无误后，可为已绑定的设备启用联动。</p>
        </section>
        <section>
          <h2><PlayCircleOutlined /> 样本试运行</h2>
          <div class="samples">
            <button v-for="s in samples.filter(s => !meter || s.id !== 'people')" :key="s.id"
                    :disabled="busy || disabledIds.includes(s.algorithm)" @click="open(s)">
              <TeamOutlined v-if="s.id === 'people'" /><DashboardOutlined v-else-if="s.id === 'dial'" /><span v-else class="digits">0.00</span>
              <b>{{ s.name }}</b><small>{{ s.detail }}</small>
              <span class="go">{{ disabledIds.includes(s.algorithm) ? '未启用' : '开始测试 →' }}</span>
            </button>
          </div>
          <p>使用本地样本循环推流和预设标定参数，调用真实推理服务。样本事件不会写入设备或告警管理。</p>
        </section>
        <section v-if="presets.length">
          <h2>{{ meter ? '仪表标定配置' : '已保存配置' }}</h2>
          <div v-for="p in presets" :key="p.name" class="row">
            <b>{{ p.name }}</b><span>{{ algorithms[p.config.algorithm] }}</span>
            <span>{{ p.config.algorithm.startsWith('read-') ? p.config.pointId + ' · ' + p.config.unit : p.config.points.length + ' 个标记点' }}</span>
            <span>{{ stamp(p.updated) }}</span>
            <a-button type="link" @click="preset = p.name; choosePreset(p.name)">使用</a-button>
            <a-popconfirm v-if="canSave" title="删除此配置？不影响已启用的任务。" @confirm="operate(() => api('presets/' + encodeURIComponent(p.name), 'DELETE'), '已删除')">
              <a-button type="link" danger>删除</a-button>
            </a-popconfirm>
          </div>
        </section>
      </template>

      <section v-if="section === 'algorithms'">
        <h2>业务算法与模型依赖</h2>
        <div class="scroll"><table><thead><tr><th>名称 / 版本</th><th>基础模型</th><th>行为算法</th><th>可调参数</th><th>状态</th><th>操作</th></tr></thead>
          <tbody><tr v-for="a in profile.algorithms" :key="a.id">
            <td><b>{{ algorithms[a.id] }}</b><small>{{ a.id }} · {{ a.version }}</small></td>
            <td>{{ a.models.join(', ') || (a.id === 'read-digital' ? 'RapidOCR' : '图像处理') }}</td>
            <td>{{ a.behavior }}</td><td class="params">{{ a.params.join(' · ') }}</td>
            <td><a-badge :status="!a.enabled ? 'default' : a.ready ? 'success' : 'error'" :text="!a.enabled ? '未启用' : a.ready ? '就绪' : '检查模型'" /></td>
            <td><a-button type="link" :disabled="!a.ready || !a.enabled" @click="tab(a.id.startsWith('read-') ? 'meters' : 'live', '?algorithm=' + a.id)">调试</a-button>
              <a-popconfirm v-if="canSave" title="变更本站算法可用状态？" @confirm="toggle(a.id, !a.enabled)">
                <a-button type="link">{{ a.enabled ? '停用' : '启用' }}</a-button>
              </a-popconfirm></td>
          </tr></tbody>
        </table></div>
      </section>

      <section v-if="section === 'models'">
        <div class="line"><h2>站端已注册模型</h2>
          <a-button v-if="canSave" :loading="busy" @click="operate(() => api('verify', 'POST'), '已重新校验模型文件')">校验文件</a-button>
        </div>
        <div v-for="m in profile.models" :key="m.id" class="model-info">
          <div class="line"><b>{{ m.id }} · {{ m.version }}</b>
            <a-badge :status="m.valid ? 'success' : 'error'" :text="m.valid ? '文件校验通过' : '文件缺失或校验失败'" />
            <span>{{ m.enabled ? '已启用' : '未启用' }}</span>
            <a-popconfirm v-if="canSave" title="将影响依赖该模型的算法，确认变更？" @confirm="toggle(m.id, !m.enabled)">
              <a-button type="link">{{ m.enabled ? '停用' : '启用' }}</a-button>
            </a-popconfirm>
          </div>
          <p>{{ m.file }} · {{ (m.size/1048576).toFixed(2) }} MiB · {{ m.impl }} · {{ m.shape?.join(' × ') }} · {{ m.license }}</p>
          <p>SHA-256　{{ m.digest || '文件不存在' }}</p>
          <p>关联算法　{{ profile.algorithms.filter(a => a.models.includes(m.id)).map(a => algorithms[a.id]).join('、') }}</p>
        </div>
        <p>指针表使用图像几何识别，数字表使用运行环境内置的 RapidOCR。此页管理注册表中的基础模型。</p>
      </section>

      <section v-if="section === 'tasks'">
        <h2>后台联动与本次登录的试运行任务</h2>
        <div class="scroll"><table><thead><tr><th>视频源</th><th>业务算法</th><th>类型</th><th>状态</th><th>帧数 / FPS</th><th>待确认</th><th>操作</th></tr></thead>
          <tbody><tr v-for="t in tasks" :key="t.id">
            <td>{{ t.deviceId }}</td><td>{{ algorithms[t.algorithm] }}</td><td>{{ t.test ? '测试' : '正式' }}</td>
            <td>{{ taskStatus[t.status] || t.status }}</td><td>{{ t.stats?.framesProcessed || 0 }} / {{ t.stats?.actualFps || 0 }}</td>
            <td>{{ t.pending || 0 }}</td><td>
              <a-button v-if="!t.test" type="link" @click="tab('live', '?device=' + encodeURIComponent(t.deviceId) + '&algorithm=' + t.algorithm)">调试</a-button>
              <a-popconfirm v-if="t.test || canSave" title="停止该任务？正式任务的未送达消息将取消。" @confirm="stop(t)">
                <a-button type="link" danger>停止</a-button>
              </a-popconfirm></td>
          </tr></tbody>
        </table></div>
        <a-empty v-if="!loading && !tasks.length" description="暂无分析任务" />
      </section>

      <section v-if="section === 'events'">
        <div class="line filters">
          <a-radio-group v-model:value="test" @change="load()"><a-radio-button :value="false">正式联动</a-radio-button><a-radio-button :value="true">试运行</a-radio-button></a-radio-group>
          <a-input v-model:value="filterDevice" placeholder="设备 ID" allow-clear @press-enter="load()" />
          <a-select v-model:value="filterAlgorithm" :options="[{ value: '', label: '全部算法' }, ...modes.map(m => ({ ...m, disabled: false }))]" />
          <a-select v-model:value="filterPhase" :options="[{ value: '', label: '全部类型' }, ...Object.entries(phaseNames).map(([value, label]) => ({ value, label }))]" />
          <a-button type="primary" @click="load()">查询</a-button>
        </div>
        <p>站端最近一小时的事件，最多展示 100 条。正式告警及处置历史请查看告警记录。</p>
        <div class="scroll"><table><thead><tr><th>时间</th><th>视频源</th><th>算法</th><th>事件</th><th>结果</th><th>上报状态</th></tr></thead>
          <tbody><tr v-for="e in events" :key="e.eventId">
            <td>{{ stamp(e.occurredAt) }}</td><td>{{ e.deviceId }}</td><td>{{ algorithms[e.algorithm] }}</td>
            <td>{{ phaseNames[e.phase] || e.phase }}</td>
            <td>{{ e.phase === 'reading' ? (e.pointId || '') + ' · ' + readingText(e) : e.activeCount == null ? '—' : '未恢复目标 ' + e.activeCount }}</td>
            <td>{{ delivery[e.delivery] || e.delivery }}</td>
          </tr></tbody>
        </table></div>
        <a-empty v-if="!loading && !events.length" description="没有符合条件的事件" />
      </section>
      <section v-if="section === 'monitor' && health">
        <h2><a-badge status="success" /> {{ health.node }} · 服务在线</h2>
        <div class="samples metrics">
          <div><small>运行任务 / 上限</small><b>{{ health.active }} / {{ health.limit }}</b></div>
          <div><small>合计处理速率</small><b>{{ health.fps }} FPS</b></div>
          <div><small>平台待确认消息</small><b>{{ health.pending }}</b></div>
        </div>
        <p>启动时间　{{ stamp(health.started) }}</p>
        <p>配置设备　{{ health.device }}　当前执行提供程序　{{ health.providers.join('、') || '暂无活动推理' }}</p>
        <div v-for="(gpu, index) in health.gpu" :key="index" class="row">
          <b>{{ gpu.split(',')[0] }}</b><span>利用率 {{ gpu.split(',')[1] }}%</span>
          <span>显存 {{ gpu.split(',')[2] }} / {{ gpu.split(',')[3] }} MiB</span>
        </div>
      </section>
      <AnalyticsPanel v-if="active" :key="active.input.ref" :item="active.item" :input="active.input" :cameras="[]"
                      :can-save="canSave && active.input.kind === 'device'" :can-edit="canSave" :disabled-ids="disabledIds" @close="close" />
    </main>
  </a-config-provider>
</template>

<style scoped>
.bench { background: #f5f7fa; min-height: 100%; color: #23334d; padding: 16px; display: flex; flex-direction: column; gap: 16px; }
header, .line, .row { display: flex; align-items: center; flex-wrap: wrap; gap: 12px; }
h1, h2 { font-weight: 600; margin: 0; }
h1 { font-size: 19px; flex: 1; }
h2 { font-size: 16px; }
h2 .anticon, .go { color: var(--ant-primary-color); }
section { background: white; padding: 20px 24px; border-radius: 6px; border: 1px solid #e8ecf1; display: grid; gap: 18px; grid-template-columns: minmax(0,1fr); }
p, small { margin: 0; color: #63728b; font-size: 13px; overflow-wrap: anywhere; }
small { display: block; }
.form { display: grid; grid-template-columns: 2fr 1fr 1fr auto; align-items: end; gap: 16px; }
.form > label { display: grid; gap: 6px; min-width: 0; }
.form > label :deep(.ant-select) { width: 100%; }
.samples { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(220px,100%),1fr)); gap: 16px; }
.samples button, .metrics > div { display: grid; gap: 8px; padding: 18px; border: 1px solid #dfe6ef; background: #fafcff; border-radius: 6px; text-align: left; }
.samples button { cursor: pointer; }
.samples button:disabled { opacity: .55; cursor: not-allowed; }
.samples button:not(:disabled):hover { border-color: var(--ant-primary-color); background: #f0f7ff; }
.samples b { font-size: 16px; }
.samples .anticon, .digits, .metrics b { font-size: 24px; text-align: left; color: var(--ant-primary-color); line-height: 28px; }
.digits { font: bold 21px/28px monospace; }
.scroll { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; text-align: left; }
th, td { padding: 12px; border-bottom: 1px solid #eef0f4; white-space: nowrap; }
th { background: #f7f9fc; font-weight: 500; }
.params { min-width: 180px; max-width: 320px; white-space: normal; font-size: 13px; color: #63728b; overflow-wrap: anywhere; }
.row { border-top: 1px solid #edf0f4; padding-top: 12px; }
.row b { flex: 1; overflow-wrap: anywhere; }
.model-info { display: grid; gap: 12px; }
.filters :deep(.ant-input-affix-wrapper), .filters :deep(.ant-select) { width: 165px; }
@media(max-width: 960px) { .form { grid-template-columns: 1fr 1fr; } }
@media(max-width: 580px) { .form { grid-template-columns: 1fr; } section { padding: 12px; } }
</style>
