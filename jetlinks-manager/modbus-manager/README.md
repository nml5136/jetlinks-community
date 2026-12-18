# Community 2.11 通用数据采集

P0 提供单站只读轮询和手动试读。通道选择驱动，采集器绑定设备，点位映射物模型属性。参考 JetLinks Pro 的 `CollectorProvider` 注册方式和通道、采集器、点位分层，沿用 Community 的事务、设备消息入口和菜单授权。生产包内置 Modbus TCP（MODBUS_TCP）、西门子 S7（S7）和 OPC UA（OPC_UA）三个独立驱动。

## 模块与升级

采集 SPI 和协议驱动由 [collector-components](../../jetlinks-components/collector-components/pom.xml) 统一管理，分别打包为独立 JAR。新增内置驱动时，在该目录下创建子模块并在其聚合 POM 中登记。

- [collector-component](../../jetlinks-components/collector-components/collector-component/src/main/java/org/jetlinks/community/collector/spi) 定义驱动接口、配置契约、表单字段和点位样本，依赖 Reactor Core 和 Reactor Pool。
- [collector-modbus](../../jetlinks-components/collector-components/collector-modbus) 通过 Java SPI 注册 Modbus TCP，负责站号、地址、分帧、连接池、重连退避和编解码。
- [collector-s7](../../jetlinks-components/collector-components/collector-s7) 使用 Apache PLC4X 连接西门子 PLC，按绝对地址读取。
- [collector-opcua](../../jetlinks-components/collector-components/collector-opcua) 使用 Eclipse Milo 发现指定端点、建立会话并读取标量节点。
- [管理层](src/main/java/org/jetlinks/community/collector) 负责驱动发现、通道配置、并发版本、轮询调度、试读、诊断和设备映射。保留 Maven 坐标 `modbus-manager`、构建 profile 和静态入口，管理层仅在测试时依赖 Modbus 驱动。Standalone 负责组合三个驱动与管理层。
- [Vue 页面](ui/src) 读取驱动元数据渲染通道、采集器和点位表单。Modbus 保留专用点位控件和 Pro 点表转换。S7 和 OPC UA 通过字段提示、条件显示、地址预览和导入模板辅助配置。其他驱动使用通用表单，可按点位 ID 导入导出 CSV 和 JSON，空 ID 新增。协议选定并保存后不可切换。
- 升级前备份 `modbus_channel` 和 `modbus_mapping`。旧配置没有 `provider` 时按 `MODBUS_TCP` 加载，首次保存写入驱动 ID。原有通道 ID、版本、设备属性唯一索引和消息地址继续生效。如需回滚旧服务，先停采并恢复升级前备份，旧版无法识别新驱动和新增字段。
- 原有菜单名称与角色授权保留，新安装的菜单名为“数据采集”。`modbus-channel` 的操作权限对所有已安装驱动生效，增加驱动前请复核角色授权。卸载驱动前先停用对应通道。缺失驱动的配置可以列出或删除，重新安装并重启后按保存的启停状态恢复。

## 添加驱动

1. 新建 JAR，依赖同版本 `org.jetlinks.community:collector-component`。实现 `ChannelConfig`、`CollectorConfig`、`PointConfig`，建议用不可变 record。驱动 ID 由通道的 `provider()` 固定返回，由框架负责在 JSON 中读写。通道、采集器和点位的驱动字段分别与各层公共字段平铺。点位 `kind()` 返回 NUMBER、BIT 或 TEXT，供属性类型检查使用。
2. 实现 `CollectorProvider<C>`。在 `descriptor()` 中声明驱动 ID、显示名称和各层的附加字段，支持 TEXT、INTEGER、DECIMAL、BOOLEAN、SELECT。字段名与 JSON 键一致，不得覆盖公共字段。配置和字段会返回给查询者，请仅存放公开参数或凭据引用。用 `configType()` 指定反序列化类型，`validate()` 完成协议校验，校验失败抛出 `IllegalArgumentException`。服务端必须独立校验输入。
3. `open()` 返回延迟建连的 `CollectorConnection`。同一个通道可并发执行多个周期组。每组调用一次 `readBlocks()` 生成可重复订阅的冷流，每次订阅读一轮，按区块增量返回样本。每点每轮只返回一次，取消和 `close()` 要释放资源。驱动自行执行请求超时，框架在两个请求超时时间内未获后续区块时取消本轮，留出一次上报时间。异常只影响本轮未完成的点位。
4. 在 `META-INF/services/org.jetlinks.community.collector.spi.CollectorProvider` 中写入实现类全名，或以 Spring Bean 注册。选一种方式，重复 ID 会导致启动失败。将驱动作为 `jetlinks-standalone` 的运行依赖加入应用，重新打包并重启。P0 只加载受信任的类路径驱动，未提供在线上传和热替换。
5. 用 `GET /data-collect/providers` 确认已注册，再在管理页创建停用的通道试读。可参照 [ModbusTcpProvider](../../jetlinks-components/collector-components/collector-modbus/src/main/java/org/jetlinks/community/collector/modbus/ModbusTcpProvider.java) 或 [测试用的标签驱动](src/test/java/org/jetlinks/community/collector/CollectorPluginTest.java)，后者仅在测试中加载。

## 构建与入口

在 Community 根目录执行。使用 JDK 17、项目 Maven Wrapper、Node.js 22.18+ 和 npm。构建机需能解析本项目的 Maven SNAPSHOT 和 npm 锁文件依赖。

```sh
./mvnw -Ptimescaledb,ui,modbus-ui -pl :jetlinks-standalone -am \
  -Dtest='Modbus*Test,Collector*Test,S7*Test,OpcUa*Test' -Dsurefire.failIfNoSpecifiedTests=false -Djacoco.skip=true clean package
npm --prefix jetlinks-manager/modbus-manager/ui test
```

- `modbus-ui` 执行 `npm ci`、Vue 类型检查和生产构建。已有预构建的 `ui/dist` 时可省略这个 profile。两者都没有时仅包含后端，首次从干净仓库打包请保留该 profile。
- `ui` 提供 Community 主界面，`timescaledb` 提供时序服务。显式指定其他 profile 时一并指定所需的宿主 profile。
- 按 Community 现有配置和启动参数部署 `jetlinks-standalone/target/application.jar`。启动时 EasyORM 创建 `modbus_channel` 和 `modbus_mapping`。通道、采集器和点表一次提交，跨通道设备属性唯一性由数据库索引保证。
- 登录后进入 **设备管理 → 数据采集**。同源页面位于 `/modbus-ui/index.html`，宿主路由为 `/#/iot/device/modbus`。标准菜单在已有库启动或首次初始化保存设备管理菜单时补入一次。管理员后续修改或删除的菜单不会被自动覆盖。自定义菜单树需使用 owner 为 `iot`、code 为 `device` 的父菜单，或手工配置子菜单的 `options.meta` 为 `{"appName":"modbus","appUrl":"/modbus-ui"}`。
- 在角色菜单授权中分配权限。资源为 `modbus-channel`，菜单提供 `query`，配置、试读、删除分别使用 `save`、`read`、`delete`。配置权限包含查询可映射物模型、修改点表和启停轮询。试读权限可对已保存端点发起网络请求。仅向受信任的站端人员开放配置与试读。

## 西门子 S7

选择“西门子 S7”，填写 PLC 的主机名或 IPv4、端口（默认 102）、CPU 型号、机架和插槽。可选 S7_1200、S7_1500、S7_300、S7_400，按设备组态确认参数。一个通道对应一台 CPU，采集器用于分组和设备映射。使用经典 S7 绝对地址读取，需由现场人员确认目标数据区允许此类读访问。暂不支持符号地址、优化 DB、S7 Plus 或写入。

| 现场地址 | 页面填写 | 解析 |
| --- | --- | --- |
| DB1.DBW0 | DB 区、编号 1、偏移 0、INT | 有符号 16 位整数 |
| DB1.DBD2 | DB 区、编号 1、偏移 2、REAL | 单精度浮点数 |
| DB1.DBX6.3 | DB 区、编号 1、偏移 6、BOOL、位偏移 3 | 0 或 1 |
| MW2 | M 区、偏移 2、UINT | 无符号 16 位整数 |

支持 DB、M、I、Q 区，偏移按字节计算。BOOL 的位偏移为 0–7。数值类型有 SINT、USINT、INT、UINT、DINT、UDINT、REAL、LREAL。STRING 仅支持 DB 区，填写最大字符字节数 1–254，位置从长度头开始，长度不含两个头字节。各型号的实际可用区域与类型以现场设备为准。每批最多 16 个点位，由 PLC4X 处理请求。

## OPC UA

一个通道连接一个 `opc.tcp://主机:端口/路径` 端点。按每批最多 64 个节点执行 Read，支持手动试读和周期轮询。填写变量的 NodeId，例如 `ns=2;s=Temperature` 或 `ns=2;i=42`。按实际值选 NUMBER、BOOLEAN、STRING、DATETIME。布尔值为 0 或 1，日期值转换成 UTC ISO 字符串。数组、空值、类型不匹配以及 Bad 或 Uncertain 状态不进入设备属性上报。当前版本不提供节点浏览、订阅和写入。

- `None` 使用匿名明文，仅用于允许该模式的受控环境。无需填写账号。
- `Basic256Sha256` 仅接受 SignAndEncrypt。页面填写站端凭据别名，例如 `LINE_A`，服务端使用下表的环境变量。别名必须以大写字母开头且仅含大写字母、数字和下划线。服务端端点必须完全匹配，校验失败不会降级到明文。
- 应用证书和账号由站端运维管理。客户端 PKCS12 只放一个私钥条目和对应证书链，证书应包含应用 URI。服务端证书需匹配端点主机名和应用 URI。双方按现场信任策略配置信任关系。凭据更新后重启采集服务。请勿将私钥、密码、证书内容写入通道、点表或代码库。

| 站端环境变量 | 含义 |
| --- | --- |
| `JETLINKS_OPCUA_LINE_A_ENDPOINT` | 被授权的完整端点地址 |
| `JETLINKS_OPCUA_LINE_A_KEYSTORE` | 客户端 PKCS12 文件路径 |
| `JETLINKS_OPCUA_LINE_A_KEYSTORE_PASSWORD` | PKCS12 及私钥口令 |
| `JETLINKS_OPCUA_LINE_A_SERVER_CERT` | 受信任的服务端 X.509 证书文件路径，PEM 或 DER |
| `JETLINKS_OPCUA_LINE_A_USERNAME`、`JETLINKS_OPCUA_LINE_A_PASSWORD` | 可选用户名和密码，不设置用户名时使用加密通道的匿名身份 |

### 采集与联调

两个驱动在通道内串行复用会话，不同通道可并行。超时包括排队、建连和读取，首次联调可设为 5000–10000 ms。取消或通信异常后丢弃会话，下次读取重新连接。数值先乘非零倍率，再按设置的小数位 HALF_UP 舍入。样本时间使用本次读取的站端接收时间，原始数据列显示协议 SDK 返回的缩放前标量。只有 GOOD 样本进入属性映射。先保持通道停用，核对试读、类型和量程后再启用轮询。

在 Community 根目录启动[本地模拟器](src/test/fixtures/simulators.py)。模拟器只监听回环地址，测试不依赖生产站点。

```sh
python3 -m venv /tmp/collector-test
/tmp/collector-test/bin/python -m pip install python-snap7==3.8.0 asyncua==2.2.0
/tmp/collector-test/bin/python jetlinks-manager/modbus-manager/src/test/fixtures/simulators.py
```

另开终端执行以下集成测试，分别使用本机 11102 和 14840 端口。测试覆盖同一连接重复读取、DB 和 M 地址、标量转换、未知节点隔离。完成后停止模拟器。

```sh
./mvnw -pl :collector-s7,:collector-opcua -am -Dtest=S7ReadIT,OpcUaReadIT \
  -Dsurefire.failIfNoSpecifiedTests=false -Djacoco.skip=true test
```

## 从 Pro 迁入点表

1. 导出原采集器的点表，保留原件，按采集器分别处理。旧版 Excel 请另存为 UTF-8 CSV。记录原通道主机、端口、从站号、字节序、设备及属性映射。切换前关闭原采集任务，避免双采。
2. 新建通道并选择 Modbus TCP，默认停用。端口默认 502，超时默认 2000 ms，最大并发默认 1，重连退避默认 1000 ms。按网关并发能力调整。每个从站号在一个通道内仅配置一次，点位可分别覆盖采集周期。周期 0 表示只手动试读，留空继承采集器周期。
3. 在点表选择“导入点表”。可下载 Community 的 CSV 或 JSON 模板。兼容原 `ModbusPointSheet` CSV 的中文表头，要求通道类型 `MODBUS_TCP`、访问方式 `read` 且写入字段为空。旧表没有端序和属性映射，导入采用 BIG/BIG，需要重新核对并映射。导入以点位 ID 更新整行，ID 为空时匹配功能区与零基地址。表外点位保留，校验失败整批不提交。
4. 在模拟器和设备上分别核对试读。例：保持寄存器常用标号 40001 填零基地址 0，数量 1，类型 int16，倍率 0.1，保留 1 位小数。原始字节 `00fd` 对应 `25.3`。试读不会上报、触发属性告警或覆盖轮询诊断。
5. 在 Community 创建或选择已有的产品和已激活设备。按实际单位、量程和类型定义属性，在采集器填写设备 ID，通过点位编辑或“批量映射”选择属性。名称匹配跳过歧义项。检查设备详情的属性、告警和历史记录。映射只负责采集上报，不创建设备会话或改变设备在线状态。
6. 启用轮询，核对质量和上次有效时间。回退时先停用通道，再恢复原采集任务。该模块没有 Modbus 写入接口、RTU 或串口透传。

## 读取与质量

| 功能区 | 读功能码 | 单帧上限 | 类型 |
| --- | --- | ---: | --- |
| Coils | 01 | 2000 位 | bits |
| DiscreteInputs | 02 | 2000 位 | bits |
| HoldingRegisters | 03 | 125 个寄存器 | 数值或 hex |
| InputRegisters | 04 | 125 个寄存器 | 数值或 hex |

- 使用 0–65535 的实际偏移，首尾地址均须有效。只合并同一采集器、周期、功能区内连续或重叠的读区间，不能跨空洞或超出单帧上限。单个位返回 0 或 1，多位按地址升序返回字符串。
- 寄存器支持 int8、int16、int32、int64、ieee754_float、ieee754_double、hex。前三种整数可选无符号。int8 默认读取首个寄存器的低字节。四字节的 BIG/BIG、BIG/LITTLE、LITTLE/BIG、LITTLE/LITTLE 分别对应 ABCD、BADC、CDAB、DCBA。二和八字节沿用原驱动的整体字节序。数值乘倍率后先判断工程量范围，再按 HALF_UP 舍入。HTTP 诊断中长整数和精确小数以字符串返回。
- 连接池限制同通道并发。超时包括排队、连接和收发。完整从站异常响应可以复用连接，超时或坏帧会断开。建连失败按端点退避，已建连后的通信故障按从站退避。慢轮询跳过已经错过的周期，不积压补采。
- 每个已绑定设备的采集帧通过 `ReportCollectorDataMessage` 上报原始字节、值、时间和质量，带从站号和映射版本。只有质量为 GOOD 的有效映射进入 `ReportPropertyMessage`，供 Community 的时序、设备详情和规则消费。缺测不补零。设备未绑定时可在本页诊断，数据不进入设备历史。
- 点位诊断区分 GOOD、TIMEOUT、IO_ERROR、DECODE_ERROR、OUT_OF_RANGE、REPORT_ERROR。正常值超过一个周期加请求超时后标记 STALE。诊断和上次有效时间保存在当前运行实例，停用、重配或重启会清空，历史属性按原平台存储策略保留。上报受理和时序入库是不同阶段。
- 按单站单采集进程部署。多实例共享数据库时，只在一个实例启用轮询，其余实例设置 `collector.polling.enabled=false`，未设置时兼容读取 `modbus.polling.enabled`。管理请求、试读和诊断应路由至采集实例。未实现跨实例选主或自动故障切换。

## 接口与版本

同源接口沿用 Community 登录态和响应包装。新建及更新必须携带 `provider`。旧版 `/modbus` 前缀继续提供原格式的 Modbus 通道操作，响应省略驱动 ID，无法读写其他驱动的通道。涉及设备的网络读取仅接受已保存的通道，API 不接收任意报文。

| 方法和路径 | 用途 |
| --- | --- |
| GET /data-collect/providers | 查询已安装驱动及各层表单字段 |
| GET /data-collect/channels | 获取通道及其采集器、点位和版本 |
| POST /data-collect/channels | 新建，客户端生成 ID，初始 version 为 0 |
| PUT /data-collect/channels/{id} | 携带最新 version 整体替换，enabled 控制轮询 |
| DELETE /data-collect/channels/{id}?version=… | 按版本删除并释放任务和映射 |
| GET /data-collect/devices/{deviceId}/properties | 获取已激活设备的属性、类型和单位 |
| POST /data-collect/channels/{id}/collectors/{collectorId}/_read | 请求体为点位 ID 数组，空数组表示全部 |
| GET /data-collect/channels/{id}/diagnostics | 获取当前通道轮询快照，包括 collectorId 与 lastGoodTime |

配置冲突返回 409，需刷新再编辑。点表校验失败返回 400。Community 的接口参数和存储结构独立于 Pro。
