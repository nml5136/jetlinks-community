import { createApp } from 'vue'
import {
  Alert, Badge, Button, ConfigProvider, Empty, Form, Input, InputNumber, Modal,
  Popconfirm, Select, Space, Spin, Switch, Table, Tag, Typography,
} from 'ant-design-vue'
import 'ant-design-vue/dist/antd.variable.min.css'
import App from './App.vue'
import './style.css'

const app = createApp(App)
for (const component of [Alert, Badge, Button, ConfigProvider, Empty, Form, Input, InputNumber, Modal,
  Popconfirm, Select, Space, Spin, Switch, Table, Tag, Typography]) {
  app.use(component)
}
app.mount('#modbus-app')
// The Community menu mounts this page below its header in a micro-app container.
const root = document.getElementById('modbus-app')
if (root && '__MICRO_APP_ENVIRONMENT__' in window) root.style.height = 'calc(100dvh - 48px)'
window.addEventListener('unmount', () => app.unmount(), { once: true })
