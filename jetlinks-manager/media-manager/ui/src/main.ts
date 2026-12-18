import { createApp } from 'vue'
import {
  Alert, AutoComplete, Badge, Button, ConfigProvider, Dropdown, Empty, Form, Input, InputNumber, Menu, Modal,
  Popconfirm, Radio, Select, Spin, Switch,
} from 'ant-design-vue'
import 'ant-design-vue/dist/antd.variable.min.css'
import App from './App.vue'
import GatewayPage from './GatewayPage.vue'
import './style.css'

const params = new URLSearchParams(window.location.search)
const app = params.has('gatewayProvider') ? createApp(GatewayPage, {
  provider: params.get('gatewayProvider'),
  id: params.get('gatewayId') || undefined,
  enabled: params.get('enabled') === 'true',
}) : createApp(App)
for (const component of [Alert, AutoComplete, Badge, Button, ConfigProvider, Dropdown, Empty, Form, Input, InputNumber,
  Menu, Modal, Popconfirm, Radio, Select, Spin, Switch]) {
  app.use(component)
}
app.mount('#media-app')
const root = document.getElementById('media-app')
if (root && '__MICRO_APP_ENVIRONMENT__' in window) root.style.height = 'calc(100dvh - 48px)'
window.addEventListener('unmount', () => app.unmount(), { once: true })
