# Community 2.11 可视化规则编排

本次迁移面向单站、同一管理边界、一个活动调度进程。Community 可以独立编辑、保存、模拟、审核和运行受限的单页流程。运行时沿用 Community 已有的规则引擎 1.3.1。无需启动 Pro 服务或安装 Node-RED 服务端。

**编排、执行、业务动作三个开关默认都关闭。** 先在隔离站点只开编排，用[定时样例](examples/sample-a-timer.json)做校验和模拟。再分步启用调度及专用测试告警。本轮逐项对照、脚本与 SQL 示例及验收范围见[节点功能对照](VISUAL_NODE_PARITY.md)。构建和已授权资源说明见[节点迁移与验收](VISUAL_NODE_MIGRATION.md)。第一阶段的记录见[试点验收](VISUAL_RULE_ACCEPTANCE.md)。

## 交付范围

| 模块 | 已接入的内容 |
| --- | --- |
| `jetlinks-community-ui-2.11/src/modules/rule-engine-manager-ui` | 原生规则编排菜单与列表、画布入口、样本模拟、版本对比、提交审核、启停、回退、导入预检、已发布版本导出和运行诊断 |
| `jetlinks-manager/rule-engine-manager` | 画布构建、节点面板、实例接口、草稿与审核版本、导入记录、发布协调、告警绑定、动作回执、诊断 |
| `jetlinks-components/rule-engine-component` | `node-red` 图校验与转换、受控设备和告警输入、映射、分支、阈值窗口、跟踪、任务隔离及调度恢复 |
| `jetlinks-manager/notify-manager` | 校验站内信渠道、模板、接收账号与已有订阅。复用本站通知服务投递，按业务 ID 对账 |
| `jetlinks-components/gateway-component` | 为 MQTT、HTTP、TCP 支持的网关提供解码后旁路观察，并为原有 WebSocket 分发链提供可重新核验的会话。诊断通过原规则订阅提供方按实例、节点、版本和运行代次分发 |
| `jetlinks-standalone` | 提供设备、采集、消息、网络、插件和数据表适配器。为已初始化站点增补菜单，服务关闭或编辑器未打包时隐藏导航入口 |
| `jetlinks-manager/authentication-manager` | 当前用户菜单返回前可应用可选的可见性过滤。菜单管理、角色授权和持久化记录保持原样 |

启用编排后，节点目录固定为 **51 种类型**。左侧默认显示 48 个可拖拽节点（含注释），定时和 WebSocket 面板另提供 3 个配置类型。产品、设备、物模型、告警、通知模板和采集点位都在节点中选择。没有可用资源时，可以先画图，再按提示补齐选择。旧流程原有别名继续生效。详见[完整清单、各节点能力与实测结果](VISUAL_NODE_MIGRATION.md)。

主站与画布同源，编辑器地址不携带登录令牌。旧场景、告警、采集和视频入口保持原样。单站不自动导入或启用 Pro 流程。函数可运行 JavaScript，也保留原数值表达式。自定义 SQL 和批量写入绑定面板选定的外部 PostgreSQL 表，内置规则表沿用按键操作。消息目标来自已选连接。未开放脚本访问 Java 或主机资源、在线安装节点、跨页及子流程。

## 构建

在干净的构建目录中将前后端仓库并排放置。使用项目原有的 JDK 17、Maven Wrapper、Node.js、pnpm 和 npm。下例使用 TimescaleDB 部署组合。其他存储组合按原部署保留相应 Maven profile。

```bash
cd jetlinks-community-ui-2.11
pnpm install --frozen-lockfile
pnpm update:tsconfig
VITE_STATION_OFFLINE=true pnpm run build:server

cd ../jetlinks-community
./mvnw -Ptimescaledb,ui,rule-editor-ui -pl :jetlinks-standalone -am -DskipTests package
```

- `VITE_STATION_OFFLINE=true` 在构建时启用主界面本地图标库 `public/icons/iconfont.js`。常规构建保留原有图标地址。该参数不改变其他业务模块自有的地图或网络配置。
- `ui` 从相邻仓库的 `dist` 读取 Community 主界面。检查构建后的 `dist/visual-rule-ui.json` 及 `dist/index.html`，避免误用旧界面。现有视频、采集等前端子包仍按原工程流程准备。
- `rule-editor-ui` 在本模块的 [ui](ui) 下运行 `npm ci --ignore-scripts --no-audit --no-fund` 和 `npm run build`。构建工具会重建 `ui/dist`，请勿把定制源文件放进产物目录。默认 Maven 构建不强制安装 Node.js。
- 离线站点可在构建机打好包含主界面和编辑器的 `jetlinks-standalone/target/application.jar`。若分步构建，在本模块的 `ui` 完成上面两条 npm 命令后，可直接用已有 `ui/dist` 执行 Maven 打包，省去 `rule-editor-ui`。运行机器无需访问 npm。
- 核对独立包内的 `BOOT-INF/classes/static/visual-rule-ui.json`，以及嵌套的 `rule-engine-manager` JAR 中的 `rule-engine/visual-editor/index.html` 和 `rule-engine/visual-api/panels/`。画布文件在受开关控制的资源路径下，API 模板没有放进公共静态目录。
- 直连入口为 `/rule-editor/index.html#flow/{id}`。代理部署时主界面用 `BASE_API` 组装地址，例如 `/api/rule-editor/…`。将同一前缀下的 `/rule-editor/**` 和 `/rule-engine/**` 都代理到同一站点。保留 `Accept`、`X-Access-Token` 和 `Node-RED-Deployment-Type`，勿缓存认证响应或让 SPA 的首页覆盖这些路径。实时诊断还需代理原有 `/messaging/**` 的 WebSocket 升级。该连接沿用主站会话机制，应在网关及日志采集端屏蔽路径中的令牌和查询参数。

### 编辑器资源来源

[依赖锁](ui/package-lock.json)固定 `@node-red/editor-client 3.0.2`、`diff 8.0.3` 和 `terser 5.44.1`。[构建脚本](ui/build.mjs)对锁定的上游源码应用[站端补丁](ui/station.patch)，补丁不匹配时构建失败。补丁和本地资源包含对工作区 Pro 编辑器定制的适配，节点面板和服务接口按本次开放能力提供。

| 原先缺少的入口资源 | 生成方式 |
| --- | --- |
| `vendor/vendor.js`、`vendor/monaco/monaco-bootstrap.js` | 复制锁定版本的 `public/vendor`，保留相对目录 |
| `vendor/jquery/css/base/jquery-ui.min.css`、`vendor/font-awesome/css/font-awesome.min.css`、`vendor/monaco/style.css` | 同上，保留字体、图片和 Worker |
| `red/red.min.js` | 对补丁处理后的 `red.js` 使用 Terser 生成 |
| `favicon.ico` | 使用同一工作区 Community UI 的 `public/favicon.ico` |

产物携带 `LICENSE-Node-RED.txt`。本次验证覆盖技术可构建性和本地联调，未核实 Pro 定制资源对外分发、开源发布或客户交付的授权范围。对外交付前需核对所用 Pro 代码、图标、语言包和第三方声明。

## 开关与数据

沿用站点现有数据库、Redis、时区和业务配置。无须维护任何 YAML 资源清单。使用包含主界面和编辑器的独立包，以下参数可追加到原有 Java 启动命令。启用前确认拟恢复的已发布流程及连接目标，首次体验建议只加第一项。

```bash
java -jar application.jar \
  --rule.engine.visual.enabled=true \
  --rule.engine.visual.runtime-enabled=true \
  --rule.engine.visual.actions-enabled=true
```

编排开关开启后，各类型一直可见。另两个开关控制真实执行。双击节点，按上级资源逐层选择。每层可搜索、分页和刷新。上级改变会清空下级选择。历史配置的 `sources`、`events`、`alarms` 和 `notifications` 只用于兼容已有流程。新站直接选“在线选择”或“通知模板”。切换资源后重新提交、审核和发布。

| 设置 | 可执行的操作 |
| --- | --- |
| `enabled=false` 或未配置 | 不装配画布 API、专属解析器、节点和表映射，不恢复画布任务。保留存量数据，隐藏带功能标记的入口 |
| 仅开启 `enabled` | 建模、预检、模拟、审核，可向停用的实例发布无业务动作的版本。不会启动调度或自动改变库中已启用实例的状态 |
| 再开启 `runtime-enabled` | 允许显式启用无业务动作的已发布流程，按已确认状态恢复。未开启 `actions-enabled` 时拒绝发布或启动包含告警动作的版本 |
| 再开启 `actions-enabled` | 资源、权限、依赖和独立审批均有效时，允许启用设备消息、点位、通知、告警、网络、数据库及插件等业务节点。仅开此项不能启动流程 |

启动开关在重启后生效。节点资源从站点实时获取。首次开启前备份原部署包及数据库。核对 `node-red`、`rule-instance` 与菜单编码是否冲突，并确认 EasyORM 有权在本站建表、增列和创建索引。

| 存储 | 用途 |
| --- | --- |
| 原 `rule_instance` | 使用 `vf-` 前缀的实例 ID。保存已确认版本、模型和启用意图，不改变表结构 |
| `rule_flow_draft`、`rule_flow_version` | 草稿与编辑修订、冻结图、资源快照、作者、提交人、审核和发布记录 |
| `rule_flow_operation` | 启停及切版请求的幂等记录。升级已有试点库时核对新增可空列 `stop_id`、`requested_control_rev`、`requested_version` |
| `rule_flow_import`、`rule_flow_receipt` | 导入幂等记录、按异常周期与动作去重的持久回执 |
| `rule_flow_data`、`rule_flow_connection` | 当前流程使用的键值数据和本站连接配置。连接凭据密封存储，备份时单独保护 `data/visual/connections.key` |
| 原 `s_alarm_rule_bind`、告警及通知表 | 已发布流程的触发与解除各一条专属绑定。告警记录、处理历史和站内信仍由原模块持有 |

## 菜单与权限

菜单位于 **物联网 → 规则引擎 → 规则编排**。新库沿用初始化向导。已有库在主界面标记、编辑器和父菜单均存在时增补一次。检测到相同 ID、编码或 URL 时保留原菜单，由管理员核对按钮。增补过程不直接给已有角色授权。变更权限后重新登录。

权限资源为 `rule-instance`。按职责组合动作，避免把执行权限授给所有编辑者。

| 职责 | 常用动作 |
| --- | --- |
| 查看 | `query`，只读画布默认展示已发布图 |
| 编辑与提审 | `query,save,validate,simulate,submit`，按需另授 `import` |
| 审核 | `query,review`。审核人须同时不同于草稿作者和提交人，驳回需写明原因 |
| 发布与运行 | `query,publish,start,stop`。回退执行还需 `rollback`，申请回退需 `submit` |
| 诊断、导出与清理 | 分别增加 `debug`、`export`、`delete`。仅已发布版本可导出 |

主界面的系统配置读取可能还会请求 `/system/config/scopes`，由站点已有 `system_config:query` 权限控制。规则接口不自动授予该权限。当前授权边界为单站角色和所选资源对应的原生权限。资源权限详见[节点迁移清单](VISUAL_NODE_MIGRATION.md)。同站具备相应动作的用户共享该站规则。尚未实现跨租户、跨组织或逐台设备的用户级授权。

## 从样例到上线

1. 选择“规则编排 → 导入流程”，粘贴 JSON，检查兼容性。可直接导入本模块的样例。重新导入已发布版本的导出件时，按节点手工重绑每个资源后再预检。编辑器内不接收原始流程文件，Ctrl+I 和 Ctrl+E 会提示使用站端入口。服务端重建实例、页签、节点与连线 ID，只创建停用草稿。重复提交相同 `requestId` 和内容返回原导入结果。跨站迁移应另行核对来源和使用权限。
2. 在画布上编辑、连线、保存草稿。可以先保存未接完的图。`rev` 保护编辑内容，冲突返回 409 并保留本地修改。旧式 `full` 部署请求被拒绝。已发布图可另开只读窗口。点击左侧已发布节点可以定位画布外的节点并查看参数。
3. 在“版本管理 → 校验与模拟”选择节点，输入样本或载入温升样例 B。模拟采用虚拟时间与独立窗口，每次最多 100 条样本和 1,000 步。不创建调度任务、设备会话、告警、通知和回执。样例数据来自本地，设备信息按映射预览。
4. 提交冻结当前内容、资源映射、作者和发布基线。另一个审核人查看参数、端口和目标变更。审核期内可以继续编辑草稿。映射变更时原审批不能继续激活，对比页显示差异。回退同样需要填写原因、生成新版本、独立复核，再执行回退。
5. 发布停用中的流程后仍需显式启用。运行中发布会先关闭旧代输入、等待在途动作、注销旧任务，再准备新任务。任务校验和版本、绑定提交完成才放行新输入。并发控制使用 `requestId`、`controlRev`、当前版本与目标版本。重复调用同一请求应复用全部参数。
6. 在“运行诊断”核对任务、接收状态、当前版本结果、操作记录和业务回执。操作进行中仍可请求停用。受理后停用意图随控制记录一起持久化，旧请求不能重新激活已停用的流程。

| 用例 | 前提与预期 |
| --- | --- |
| [A 定时和延迟](examples/sample-a-timer.json) | 无需设备。每 10 秒触发，延迟 2 秒。模拟中两步的虚拟时间相差 2,000 毫秒 |
| [B 只读预演](examples/sample-b-temperature-trace.json) | 选择产品、设备与数值属性。可用 `79,80,82,76,75,74` 和 1,000 毫秒间隔，预期高温与恢复各一次 |
| [B 原生告警和站内信](examples/sample-b-temperature-alarm.json) | 选择设备属性、同一告警的两种动作和首次告警站内信接收人。需已激活的测试设备、数值属性、物模型单位一致、专用启用中的设备告警和有效接收者。内置回放样本含重复、坏质量、间断和迟到值，预期 2 次触发、1 次解除、2 次通知预览 |
| [C 缺少必填项](examples/sample-c-unsupported.json) | `status` 和 `catch` 缺少监听对象，`function` 缺表达式，`mqtt out` 缺连接。预检应同时标明这四处问题 |
| [D 温升和模板通知](examples/sample-d-live-resources.json) | 导入时选择数值属性，令触发和解除使用同一专用设备告警，再选择通知配置和模板 |
| [E 无设备验收](examples/sample-e-local.json) | 启用后进入“版本管理 → 运行诊断”，对“注入 20 ℃”单击“注入”并确认，调试与完成记录都应显示 68 |
| [F 函数双出口](examples/sample-f-script.json) | 只需执行开关。注入 20，第二个出口返回 68。注入改为 30 并重新审核发布后，第一个出口返回 86 |
| [G 自定义 SQL](examples/sample-g-sql.json) | 需业务动作和专用测试表。按[建表示例](VISUAL_NODE_PARITY.md#数据库节点)配置后，注入两次，两个结果均为 21，目标表只有一条对应记录 |

## 执行和对账

- 单页最多 192 KiB、128 个非页签节点、256 条连线，路径展开累计最多 512 步。按输出口检查目标、重复连线和禁用节点，错误字段如 `wires[1]` 指第二个端口。单个分支最多 8 个输出。按首项或全部匹配，缺失字段和比较类型错误不会走 `else`。
- 数据过滤限 `select * from this` 及受控的单字段数值比较，例如 `select * from this where value >= 80`。定时计数用 `times`，测量值用 `value`。映射只能复制允许的字段到 `field_…`，无法改写来源、质量或目标。
- 设备属性节点按选择订阅精确消息。Modbus 可另用点位采集节点订阅轮询或触发一次试读。试读不会回写轮询诊断。使用 `propertyStates` 取质量，优先取 `propertySourceTimes`。整条消息共用时钟时使用 `timestamp`。提供分点时间却缺少对应测点时忽略该样本。
- 阈值窗口只统计 `GOOD` 的有限数值，重复 ID 或不递增时间不推进计数。质量异常、超出间隔或不符合当前方向的值重置连续计数。样例需要相邻不超过 5 秒的两次 ≥80 ℃ 才触发，两次 ≤75 ℃ 才解除。重启、升级和回退从原生告警表与回执预热已确认方向，连续次数重新计算。
- 固定延迟最多一小时，每节点同时等待 64 条，满载时丢弃新消息并显示诊断。带业务动作或设备信息查询的输入由任务持有独立的有界队列，容量 64，依次处理。溢出时关闭该流程输入，核对数据后手动重新启用。停用、切版和重启不补发内存中的延迟任务，不能用作持久复查。
- 业务告警只允许单一映射属性经同一个窗口的第一路触发、第二路解除。触发和解除必须成对，专用配置不能与场景、通配绑定或其他画布共用。发布事务写入并核对确定的动作索引。运行时核对当前版本、原生绑定、设备和告警后调用本站 `AlarmHandler`，再读回记录确认结果。原生场景仍走原执行路径，不依赖画布。只读告警状态监听 `record` 和 `relieve`，不把重复日志视为新故障。
- “通知模板”按输入调用所选通知服务，其送达状态请查对应服务。专用“首次告警站内信”接在触发动作后，使用 `inside-mail` 与 `temperature-v1`，接收账号需处于启用状态。接收人已有该告警的站内信订阅时拒绝重复投递。每个异常周期在调用前登记唯一回执，切换版本不重置周期。`confirmed` 表示原生告警已核实，`notSubmitted` 表示未提交，`failed` 表示站内信事件没有匹配到任何订阅者，`accepted` 表示通知渠道已有订阅者受理，`delivered` 表示已查到站内信入库记录，不代表用户已读。调用超时或回执丢失等 `unknown` 情况需按回执 ID、周期和原生历史核查，不自动重发。查询回执会更新已核实的入库状态。
- 近期结果只保留脱敏摘要，站内共用最近 2,048 条内存记录，重启清空。页面初始加载 20 条，实时界面保留 100 条。每个实时订阅必须选择当前版本的具体节点，按秒核验会话和 `query,debug` 权限，最长 10 分钟，进程最多同时 64 个订阅，每批 50 条。断线、换代和缓冲区溢出会提示缺口。长期核对使用审批、操作、业务回执和原生告警历史。

## 主要接口

统一使用原站会话和 `rule-instance` 动作权限。下表省略部署代理前缀。`{root}` 为 `/rule-engine/instance/{id}`。

| 操作 | 入口 |
| --- | --- |
| 新增、导入预检、导入 | `POST /rule-editor/flows/_create`、`/_preflight`、`/_import`，后两项同属 `/rule-editor/flows` |
| 草稿读写 | `GET /rule-editor/flows?id={id}` 和 `POST /rule-editor/flows?id={id}`。写入使用 `{rev,flows}` 和部署类型 `draft`，读取已发布图用 `view=published` |
| 资源选择 | `GET /rule-editor/resources/{kind}`，按需传 `parent`、`search`、`page` 或 `id`。页码从 0 开始 |
| 连接管理 | `POST /rule-editor/connections`、`DELETE /rule-editor/connections/{id}`，受网络配置权限约束 |
| 运行中注入 | `POST {root}/nodes/{nodeId}/_inject?version={version}`，要求 `start` 权限，只能注入已审核的配置值 |
| 列表、实例 | `POST /rule-engine/instance/_query`，`GET/PUT/DELETE {root}` |
| 校验、模拟、提审、审核 | `POST {root}/_validate`、`_simulate`、`_submit`、`_review` |
| 发布、回退、启停 | `POST {root}/_publish`、`_rollback`、`_start`、`_stop`。按 `GET {root}/operations/{operationId}` 查询结果 |
| 版本与导出 | `GET {root}/versions`、`versions/{version}`、`_export?version={version}`。导出件为 `format=node-red`、`contract=1` 和脱敏图 |
| 诊断 | `GET {root}/nodes`、`tasks`、`logs`、`events`、`receipts`。实时主题共用前缀 `/rule-engine/{id}/{node}/`，后缀为 `event/result`、`event/error` 或 `logger/{level}`。级别可选 `info`、`warn`、`error`。参数包含 `version`，续传可带 `runId`、`after` |

## 中断与回退

服务重启只恢复已确认的启用版本。若控制操作尚未完成，保留旧发布版本，关闭输入并核对残留任务。目标、依赖或绑定异常时先处理异常，再显式启用。切换期间可能漏收消息。网络超时后先查询对应操作，避免新建不同请求。处于告警中的目标需要先按原生流程处置才能移除绑定或删除流程。停用不会自动解除告警，删除也不会清空历史审计表。

1. **回退规则版本**。在版本管理中从已发布的旧版本申请回退，填写原因、复核并发布。当前草稿完整保留。
2. **只停执行**。逐条停用，确认任务清空、无待处理操作、未知回执已核查，再关闭 `runtime-enabled` 和 `actions-enabled` 并重启。仅关闭运行开关会保留库中的启用意图。
3. **关闭编排**。停执行后将 `enabled` 设为 `false` 并重启。重新登录核对规则编排入口隐藏、专属接口和静态资源不可访问，其他业务菜单可用。
4. **恢复迁移前程序**。先备份，核对原包确实包含本站使用的采集、视频与协议模块。在新程序中完成停用并通过菜单管理关闭规则编排入口。早期程序不识别 `visualRuleEditor` 标记。恢复配套的前后端包和配置，核验原生场景、告警、视频和轮询。保留全部编排专属表及连接密钥，不清空共享 `rule_instance`、告警表和快照表。
