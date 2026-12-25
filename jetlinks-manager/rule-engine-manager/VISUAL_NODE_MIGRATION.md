# Community 可视化规则节点迁移与验收

2026-12-21 · Community 2.11 单站版

本轮的 [42 种 Pro 类型和 9 种 Community 类型逐项对照](VISUAL_NODE_PARITY.md) 包含实际功能范围、可导入的脚本和 SQL 样例、验证结果与未覆盖项。

开启编排后，左侧默认显示 **48 个可拖拽节点**，其中 47 个可以产生运行任务，另一个是注释。单站调度、WebSocket 客户端和监听器属于 **3 种配置节点**，在关联节点内编辑。配置节点没有输入输出端口。空站、无设备或未开启业务动作时，节点清单仍然完整。

## 先试一次

1. 按[构建和开关说明](VISUAL_RULES.md)使用带主界面和编辑器的独立包。浏览器访问原 Community 站点端口。仅编辑、预检和模拟时开启 `enabled` 即可。执行样例 E 还需要 `runtime-enabled`，样例 D 需要再打开 `actions-enabled`。保留站点原来使用的其他参数。
2. 进入 **物联网 → 规则引擎 → 规则编排 → 导入流程**。粘贴[样例 E](examples/sample-e-local.json)，检查兼容性，导入停用草稿。提交后用另一账号审核，再发布、启用。进入“版本管理 → 运行诊断”，在“注入 20 ℃”这一行点“注入”并确认。调试和完成记录都应显示 **68**。测试后停用。
3. 有设备的站点可导入[样例 D](examples/sample-d-live-resources.json)。首次检查会提示重选资源。在 `sensor` 选择产品、已激活设备和摄氏温度属性，`hot` 与 `cool` 选择同一启用且未被其他规则占用的设备告警，`send` 选择通知配置及其适配的模板。再次检查后导入。温度连续两次达到 80 ℃ 触发，连续两次降到 75 ℃ 及以下解除，相邻采样间隔不超过 5 秒。先模拟，再用测试接收端运行。
4. 新建流程时直接双击节点即可选择。资源支持搜索、翻页、刷新及回显。更换上级时下级会清空。失效的旧选择会提示重选，保存和发布不会自动把它换成列表第一项。资源不存在时先在 Community 对应业务模块创建。可复用的外部连接也可从支持的节点面板新建。

## 与 Pro 的比对口径

对当前工作区的 Pro 源码分别检查 `@EditorResource`、`DebugRuleNode` 与 `ScheduleRuleNode`，并扫描各模块 `src/main/resources/rule-engine/editor/**/*.html` 和管理模块 `static/rule-editor/nodes/**/*.html` 中的 `RED.nodes.registerType`。按类型去重，排除编辑器的 `unknown` 占位符及 `tab` 画布本身。

| 来源 | 数量 | Community 对应类型 |
| --- | ---: | --- |
| Pro 服务端编辑器声明 | 22 | `comment`、`debug`、`catch`、`complete`、`timer`、`schedule-rule`、`delay`、`function`、`switch`、`reactor-ql`、`device-message-sender`、`point-collect`、`notify`、`http in`、`http request`、`http response`、`mqtt in`、`mqtt out`、`kafka-consumer`、`kafka-producer`、`rdb-operation`、`plugin` |
| Pro 模块有额外编辑面板 | 11 | `inject`、`status`、`link in`、`link out`、`change`、`range`、`template`、`trigger`、`device-gateway`、`rabbitmq-consumer`、`rabbitmq-producer` |
| Pro 静态目录额外提供的类型 | 9 | `tcp in`、`tcp out`、`tcp request`、`udp in`、`udp out`、`websocket in`、`websocket out`、`websocket-client`、`websocket-listener` |
| 保留的 Community 类型 | 9 | `device-property`、`device-event`、`device-state`、`device-info`、`alarm-state`、`alarm`、`data-mapping`、`threshold-window`、`visual-trace` |

两处 Pro 面板合计 42 种业务或配置类型。加上 Community 的 9 种，共 51 种。可复核[类型与执行器](../../jetlinks-components/rule-engine-component/src/main/java/org/jetlinks/community/rule/engine/visual/VisualNode.java)、[面板和帮助](src/main/resources/rule-engine/visual-api/panels)及[清单测试](../../jetlinks-components/rule-engine-component/src/test/java/org/jetlinks/community/rule/engine/visual/VisualNodeCatalogTest.java)。

旧版 `static/rule-editor/nodes.json` 还列有 `exec`、`tls-config`、`mqtt-broker`、`csv`、`html`、`json`、`xml`、`yaml`、`split`、`join`、`sort`、`batch`、`file`、`file in` 和 `watch`。在上述 Pro 目录未找到这些类型的对应编辑面板，服务端也未将其作为业务节点提供。本次未安装通用 Node-RED 节点包或命令执行器。MQTT 和 TLS 由站点连接管理。

## 各组能力与边界

| 分组 | 可用操作 | 使用条件与差异 |
| --- | --- | --- |
| 设备与采集 | 设备属性、事件、上下线、信息、设备消息、点位采集、设备网关 | 产品 → 设备 → 标量属性、事件字段或功能。消息支持读属性、写属性、调用功能。功能参数支持标量 JSON 对象。点位从 Modbus 通道 → 采集器 → 点位选择，支持轮询订阅及单次试读。网关观察已解码消息，保留原有会话和应答 |
| 告警与通知 | 告警状态、设备告警、消息通知 | 只读监听独立选择设备和告警。写入告警使用一条属性源、一个持续阈值窗口、同一专用告警的触发及解除两路。触发后可选首次告警站内信。通用模板通知可接其他上游节点，按输入调用选定的通知器 |
| 通用 | 注释、定时、延迟与限流、结果跟踪、调试、捕获错误、监听完成、注入、监听状态、链接入口和出口 | 支持固定、动态、随机延时，按时间窗口或消息字段分组限流。监听节点可选多个目标。注入支持手动、启动、周期和 Cron。同一页内可使用链接，禁止回路。近期结果显示脱敏摘要 |
| 功能 | 数据过滤、条件分支、字段映射、持续阈值、函数、修改字段、区间换算、文本模板、触发器 | 函数支持 JavaScript、作用域计数和多出口，保留旧数值表达式。模板可生成 JSON。触发器支持复位、延长、分组、阻断及重复发送。ReactorQL 支持当前消息的投影、分组和聚合 |
| 网络 | HTTP 监听、请求、响应，TCP 监听、发送、请求，UDP 监听、发送，WebSocket 收发，MQTT 订阅、推送 | 复用启用的 HTTP 服务、TCP 服务和 MQTT 客户端。HTTP 监听必须接回响应，WebSocket 本机回复关联原会话。TCP 请求支持按行、按字节数或首个数据块读取。UDP 使用已配置的单播地址。MQTT 支持带前缀的通配订阅、主题模板、QoS 和保留消息 |
| 消息队列 | Kafka 订阅和写入、RabbitMQ 订阅和写入 | Kafka 支持消费组、消息键、分区元数据和发送并行度。RabbitMQ 支持预建队列和交换机路由。消息确认对应输入接收，后续动作仍需业务幂等。网络目标与凭据均来自连接记录 |
| 存储 | 按键操作、批量写入、自定义 SQL | 本站 `rule_flow_data` 按流程隔离。外部 PostgreSQL 可执行参数化单表语句，支持批量按主键新增或更新，面板读取列与主键。共享表应另行控制行级权限 |
| 高级 | 插件 | 选择本站已加载的规则引擎插件驱动，配置最多 32 个标量参数。执行前核对驱动来源，面板没有在线安装入口 |

迁移覆盖了上述类型的编辑及 Community 运行路径。原始 Pro 流程若使用不同的字段、脚本、SQL、协议参数或插件契约，需要按预检提示转换。预检不会静默删除不支持的配置。导出文件用占位符替代资源引用并去除注释正文。名称、文本模板、业务取值和插件参数仍可能包含业务信息，请勿在这些字段填写凭据。

### 资源权限与依赖

站点沿用 `rule-instance` 的建模、提交、独立审核、发布和启停权限。可见的节点目录与可访问的具体资源分开处理。查询资源需要编排查询及编辑或导入能力，资源提供者再检查原有权限。提交人及资源在部署、恢复和运行分发时按节点复核。手动注入需要 `start`，结果查看需要 `debug`。

| 资源 | 原有权限 |
| --- | --- |
| 设备、物模型、设备操作 | `device-product:query`、`device-instance:query`。写入及调用另需 `device-instance:save` |
| 告警 | `alarm-config:query`。触发及解除另需 `alarm-config:save` |
| 通知配置、模板 | `notifier:query,send`、`template:query`。首次告警站内信选人使用 `notifier:send` 和 `user:query` |
| 采集及网关 | `modbus-channel:query,read`。网关使用 `device-gateway:query` 与 `device-instance:query` |
| 网络及外部数据表 | `network-config:query,save`。移除连接还需 `network-config:delete` |
| 本站数据库及插件 | 本站表使用 `rule-instance:save`。插件使用 `plugin-driver:query,save` |

外部连接按用途创建。远程站点携带账号密码时开启 TLS。凭据由站点密钥保护，密钥文件为 `data/visual/connections.key`，按服务工作目录解析。迁移主机时单独保护并恢复该文件。变更目标时新建连接，重新选择和审批，确认旧流程不再使用后再移除旧连接。外部 PostgreSQL 使用预建表，专用账号需要对应的读写权限。示例表结构如下。

```sql
CREATE TABLE public.rule_measurements (
    data_key varchar(128) PRIMARY KEY,
    content text NOT NULL,
    updated_at bigint NOT NULL
);
```

## 2026-12-20 初次迁移验收记录

以下为上一轮的历史结果，本轮数据见[功能对照和验收](VISUAL_NODE_PARITY.md#验收记录)。

全部测试使用隔离站、测试设备和本地连接。主界面、编排画布和后端运行在同一个独立包和端口，测试期间没有 Pro 服务依赖。测试站未配置 YAML 设备、告警、模板或连接清单。

| 检查 | 结果 |
| --- | --- |
| 后端完整构建 | JDK 17，Maven `timescaledb,ui,rule-editor-ui`，独立包及其依赖共 46 个模块。`clean package` 执行 221 条测试，失败、错误和跳过均为 0 |
| 前端与画布 | Vite 服务端构建、编辑器构建、规则 API 及验收脚本的严格 TypeScript 检查通过。中文 Chrome 下 13 条画布、2 条视频网关、1 条 Modbus、3 条真实站点 Playwright 测试共 19 条通过。修正侧栏延迟定位后，拖拽、连线、保存冲突用例另外重复 20 次全部通过 |
| 逐个编辑 | 空站显示 48 个可拖拽节点，全部有帮助。打开 48 个任务或注释面板、3 个配置面板。保存包含 85 个节点及 1 个页签的组合图，重读后保留 51 种类型，校验错误为 0 |
| 资源联动 | 真实产品、设备、属性、事件字段、设备功能、告警、通知配置和模板均可查询和回显。切换设备会清空先前属性。旧样例 B 与新样例 D 均可直接在界面重选资源后导入为停用草稿 |
| 组合运行与恢复 | 激活 81 个任务。重启后恢复，正常输入覆盖 80 个任务，未发现失败、资源失效或溢出事件。单独测试除零错误，捕获节点向下游传递原值 13。停用后任务数为 0 |
| 设备、采集、告警与通知 | 本地 MQTT 设备模拟器完成写入 36、读回 36 和功能调用。真实 Modbus 模块使用模拟寄存器，试读 67，升至 86 触发，降至 68 解除。站内信查到入库记录，模板 Webhook 收到 1 次 |
| 网络、消息、存储与插件 | 本地 HTTP 收到 8 返回 16，两个 WebSocket 并发请求分别得到 10、14。TCP 请求 24 返回 72，UDP 收到 24。Mosquitto、Kafka、RabbitMQ 和 PostgreSQL 分支读回 123，测试规则插件将 41 加 3 得到 44 |
| 回归与隔离 | 原有手动场景、版本冲突、双人审核、回退、权限撤销、连接清理、采集和视频入口均有回归覆盖。关闭编排后菜单隐藏，专属静态文件和接口返回 404，场景联动菜单、设备及告警查询正常 |

**验证边界**　主站全量 `vue-tsc` 仍受设备模块 `views/link/Certificate/type.d.ts` 既有语法错误及其他非本次模块类型错误影响。上述构建及范围内检查已通过。尚未验证现场硬件、外部短信邮件送达、跨租户授权、全部第三方插件、长稳和生产吞吐。外部消息链路未提供端到端恰好一次交付保证。

### 复验与交付

在相邻的前后端仓库按[构建说明](VISUAL_RULES.md)准备依赖和主界面。验收用命令在各自仓库根目录运行。

```bash
# Community 后端
./mvnw -Ptimescaledb,ui,rule-editor-ui -pl :jetlinks-standalone -am \
  -DskipTests=false -Djacoco.skip=true clean package

# Community UI，使用已安装的 Chrome。使用 Playwright 自带 Chromium 时省略环境变量。
JETLINKS_BROWSER_CHANNEL=chrome pnpm exec playwright test --config=playwright.visual.config.ts
```

真实站点另运行 `visual-station.spec.ts` 和 `visual-lifecycle.spec.ts`。只在一次性测试站为该进程提供 `JETLINKS_VISUAL_URL`、`JETLINKS_VISUAL_ID`（已发布的实例）、`JETLINKS_VISUAL_TOKEN`、`JETLINKS_VISUAL_REVIEW_TOKEN` 及 `JETLINKS_VISUAL_TEST_WRITES=1`。两个临时账号分别负责操作和复核。测试不打印会话令牌。

本次本地交付目录为 `jetlinks-standalone/target/visual-nodes/`，含验收使用的 `application-visual-nodes.jar`、校验和、`verification.json` 和操作截图。该目录在 Maven `clean` 时可能被移除。上线前备份原包、数据库和连接密钥，先在测试站确认模块及端口，再沿用原启动命令及工作目录替换包。停用及回退步骤见[操作说明](VISUAL_RULES.md#中断与回退)。
