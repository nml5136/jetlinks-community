# Community 2.11 · 视频接入

场站 AI 视频分析的启动、选机、画区、仪表标定与规则告警配置见[分析模块使用说明](analytics/README.md)。

本模块实现 AIStation V1.1 F02 的国标、ONVIF 和固定 RTSP 接入。适用于单站、单管理边界、单个拉流进程。外置 ZLMediaKit 拉流，站端负责设备校验、信号监测、预览授权、截图和物模型消息。录像机和摄像头使用 JetLinks 已发布的产品与已激活的设备。

| 设备 | 产品类型 | 模板 | 绑定要求 |
| --- | --- | --- | --- |
| NVR | 网关设备 `gateway` | [nvr.json](src/main/resources/media-models/nvr.json) | 先在设备管理启用。通道统计、存储状态需要设备接入协议提供数据 |
| NVR 下的摄像头 | 网关子设备 `childrenDevice` | [child.json](src/main/resources/media-models/child.json) | 按目录创建或绑定已有子设备。视频绑定中的父设备 ID 必须与平台一致，每路使用独立子设备 ID |
| 直连 IPC | 直连设备 `device` | [camera.json](src/main/resources/media-models/camera.json) | 父设备和源通道均留空 |

一个摄像头绑定一个主视频源。同一 NVR 下的通道编号不可重复，主辅码流共用摄像头身份。站端网关经 JetLinks 原生接入方式和设备会话管理 NVR、子设备与直连设备。

## 构建和入口

从 Community 根目录构建。使用 JDK 17、项目 Maven Wrapper、Node.js 22.18 或以上、pnpm 和 npm。主界面源码为同级目录 `jetlinks-community-ui-2.11`，需包含设备接入网关中的 `StationGateway.vue`。

```sh
pnpm --dir ../jetlinks-community-ui-2.11 install --frozen-lockfile
pnpm --dir ../jetlinks-community-ui-2.11 run build:server
./mvnw -Ptimescaledb,ui,media-ui -pl :jetlinks-standalone -am \
  -Dtest='Video*Test,Gb*Test,Onvif*Test,Zlm*Test' -Dsurefire.failIfNoSpecifiedTests=false \
  -Djacoco.skip=true package
npm --prefix jetlinks-manager/media-manager/ui test
```

- `ui` 优先打包同级目录中的 Community 主界面 `dist`。缺少该目录时回退到 Maven 发布版主界面，旧版不支持本模块的网关配置入口。升级时需同时构建主界面和视频页面，并在同一站点提供服务。
- `media-ui` 在打包前运行 npm ci、类型检查和生产构建。有预构建的 `ui/dist` 时可省略该 profile。两者都没有时只包含视频后端。
- 运行 `jetlinks-standalone/target/application.jar`，使用本站数据库和 Redis。EasyORM 管理 `media_video_binding` 和 `media_video_binding_history` 两张表。部署前按站点制度备份并核对建表权限。
- 主界面与子页都存在时，在已有设备管理菜单下安装一次 **视频接入**。新库等待初始化保存菜单树。管理员给岗位授权后重新登录，入口为 `/#/iot/device/video`，同源子页为 `/media-ui/index.html`。不会覆盖已存在或人工删除的菜单。
- 权限资源为 `video-binding`。菜单授予查询，配置、解绑、实时预览、截图分别授权。角色范围为本站全部视频绑定，不能据此提供跨组织或按单路隔离的共享服务。

## 在页面配置国标和 ONVIF

打开 **运维管理 → 设备接入网关 → 新增 → 视频类设备接入**，选择 **国标 GB/T 28181** 或 **ONVIF 视频接入**。从 **设备管理 → 视频接入 → 站端网关** 也可前往同一新增入口。新站可以从空网关开始，无需准备 YAML 或重启服务。

1. 在 **网关参数** 中填写 ID、名称、协议参数和目录同步间隔，点击 **保存网关**。首次建议先保存空网关，创建后默认为停用。网关 ID 和接入方式保存后固定。若列表里已有未配置的同名网关，请使用 **编辑** 补齐参数。
2. 在产品管理发布设备产品。NVR 选择网关设备类型和上一步的接入网关，导入 `nvr.json`。子摄像头选择网关子设备类型及 `child-device` 接入，导入 `child.json`。单路 IPC 选择直连设备类型和实际网关，导入 `camera.json`。在设备管理创建并激活 NVR 或直连 IPC。
3. 在 **设备接入网关 → 编辑 → 接入设备** 或 **视频接入 → 站端网关 → 编辑网关 → 接入设备**，点击 **添加设备**。选择“录像机 NVR”或“直连摄像机”，填写已激活的 JetLinks 设备 ID 和接入参数。NVR 还需选择已发布的子设备产品。具备设备或产品查询权限时可按名称或 ID 搜索，也可直接填写 ID。
4. 要预览视频，在 **网关参数** 开启 **独立媒体服务**，填写 ZLMediaKit 的 HTTP(S) 根地址、应用名及 API 密钥。关闭此开关会沿用已有站端媒体服务。两者均未配置时依然可验证目录和父子关系，但无法取流。
5. 保存并启动网关。国标设备主动注册后网关发起目录请求。ONVIF 启动时立即查询。默认每 120 秒同步，可改为 5 至 86400 秒。点击 **同步目录** 可手动刷新，国标响应异步返回。核对面板的同步时间、每路结果、JetLinks 设备 ID 与设备管理中的父子关系。
6. 运行中点击 **保存并重载** 会重建接入会话，可能短暂中断取流。已有配置重载失败时系统尝试恢复原配置。多人同时编辑出现版本冲突时请重新打开表单。移除设备或停用网关只结束接入和动态媒体源，保留设备、父子关系及视频绑定。删除网关前需停用并解除产品等原生引用。

| 接入方式 | 网关参数 | 设备参数 |
| --- | --- | --- |
| GB/T 28181 | 20 位平台编号、SIP 域、监听 IPv4 和 UDP 端口、设备可访问的对外 IPv4 和端口、媒体接收 IPv4、心跳超时 | 平台设备 ID、20 位国标注册编码及接入密码。映射使用 20 位国标通道编码 |
| ONVIF | 目录同步间隔。手动发现时填写本站实际网卡的 IPv4 地址 | 平台设备 ID、设备服务地址、用户名和接入密码。映射使用 `SourceToken`。也可以先保存网关，点击 **发现设备** 后选择候选地址添加设备 |

例如，网关 `gb-south` 下的录像机 `NVR-01` 注册编码为 `34020000001110000001`，子产品为 `camera-child`。在“通道映射”中把 `34020000001320000003` 指定给 `CAM-03`。ONVIF 网关 `onvif-north` 的录像机 `NVR-02` 可用设备服务地址 `http://192.0.2.21/onvif/device_service`，将 `VideoSource_1` 指定给 `CAM-11`。示例地址和编码请替换为现场值。

### 旧站升级和凭据保管

- 原 `media.gateways` 配置已停止读取。原生网关记录仍在时，打开同一 ID 的 **编辑网关** 补录配置。只有旧文件而未创建原生记录时，在页面按原 ID 新建。保留设备 ID 和通道编号，可继续复用已有绑定。确认接入成功后再清理旧文件中的凭据。
- 凭据通过保存接口提交，使用 HTTPS。编辑时只显示是否已设置，密码留空保留原值，ONVIF 可明确清除。若更换有密码的设备编号、ONVIF 服务地址、用户名或媒体服务器地址，需重新输入受影响的凭据。更换媒体服务器时也需输入新 API 密钥。
- 网关配置加密保存在原生 `device_gateway.configuration.videoProfile` 中。首次保存时自动生成本机密钥 `./data/media/gateway.key`，相对于进程工作目录。可通过环境变量 `JETLINKS_MEDIA_KEY_FILE` 指定持久化文件路径。首次生成需要可写、支持 POSIX 权限和硬链接的目录，现有密钥可只读挂载。不要使用符号链接或向组和其他用户开放权限。
- **单独备份密钥和数据库。** 迁移、重启和容器重建时要挂载同一份密钥。丢失密钥后无法解密已有网关配置。通用设备接入网关页面仍可用于启停，请在视频接入页修改参数，勿在通用配置中录入明文密码。
- 使用原生 `device-gateway` 权限。查看需要 `query`，读取编辑表单、保存、启停、同步和发现需要 `save`，删除需要 `delete`。保存权限可控制站端网络访问和自动建档，请仅授予受信任的站端管理员。视频页面本身还需 `video-binding:query`。

### 设备与通道的匹配规则

- 平台设备 ID 是站端已激活的设备，产品的 `accessId` 必须等于网关 ID。NVR 要指定子设备产品 ID。直连设备不会创建子设备。
- 国标以 国标设备编号 作为 20 位注册编码，以目录中的 20 位通道编码区分子设备。ONVIF 使用设备内 `SourceToken`，同一来源的主辅码流只选一路，优先 H.264、再选高分辨率。通道编号需保留大小写和前导零。设备 ID 为 1–64 位字母、数字、下划线或短横线，通道编码另支持点和冒号。
- 优先复用同一 NVR 下的现有通道绑定。若无绑定，按“通道映射” 将外部通道指定给已有 JetLinks ID。开启“自动创建子设备” 时，缺失的指定 ID 会新建，未指定的在线通道使用基于 NVR 和通道计算的稳定 `cam-…` ID。新设备经原生设备服务创建、激活并绑定。国标未指定且首次离线的通道等待上线。按 [GB/T 28181-2016 附录 D 表 D.1](https://ossrs.io/lts/zh-cn/assets/files/GBT28181-2016-3f992e659a46001a1c89c05db539a5d3.pdf#page=88) 默认只选类型码 131、132，其他厂商自定义视频编号需显式映射。目录分组不建档。ONVIF 某路取流请求失败时保留完整来源列表，该路暂不自动建档，其余有效通道继续处理。
- 只想纳管指定的已有设备时，关闭“自动创建子设备”并配置“通道映射”。未映射的通道只展示。已绑定其他 NVR、已禁用、绑定记录指向已删除设备、产品或物模型不匹配时保留原状并提示，不影响其他路。重复同步不改名、不重新启用、不重写绑定版本。
- 自动绑定中的 `gw-<UUID>` 是站端内部源别名。支持启停监测，手工源优先保留。删除视频绑定不会删除设备，保持自动同步时该路可能再次建档。若要长期排除某路，先改为仅绑定已有设备的模式并移除该映射，再解绑。目录未收齐不做删除，完整目录中消失的通道仅释放会话与动态媒体源。

### 通道列表和卡片

- 通道标题优先显示 JetLinks 设备名称，名称为空时显示设备 ID。可按名称、设备 ID、NVR ID、通道编号或视频源搜索。浏览器按站点记住上次选择的列表或卡片布局，切换布局时保留当前分组、筛选条件和页码。
- 列表和卡片都在前端对筛选结果分页，默认每页 12 条，可选 24、48 或 96 条。更改分组、筛选条件或每页条数会回到第一页。
- 具备查询和截图权限时，卡片优先从浏览器 IndexedDB 读取当前页通道的最近一张截图。角标显示原获取日期和时间。缺图的通道在空闲或拉流正常时自动抓取一次，最多并发 3 路。空闲通道会临时启动取流。失败后可在卡片上重试，状态轮询、滚动、缩放和翻页不会反复取图。
- **刷新截图** 或 **下载截图** 成功后更新本地图片，失败保留原图。按站点来源（含端口）、登录账号和通道绑定版本区分缓存。刷新页面或重新登录同一账号可以复用，改绑后重新获取，解绑后清理。浏览器禁用存储、空间不足或无法识别账号时，仅在本页复用。截图保留在浏览器配置文件中，共用电脑可通过清除站点数据删除。

### 通道拉流策略

在 **视频资源管理 → 拉流策略** 中按通道选择，保存需要 `video-binding:save`。手动绑定和网关同步的通道均可配置。策略保存到 `media_video_binding.pull_mode`，首次升级需允许 EasyORM 添加可空的 `varchar(16)` 列。新建通道和历史空值均默认按需拉流。切换策略不改变绑定版本，也不要求重新标定 AI 任务。

| 策略 | 取流与释放 |
|---|---|
| 按需拉流（默认） | 预览、截图（含卡片首次补图）或分析实际用流时启动。使用者共享一路源，最后一个使用者退出后在下一轮检测释放。 |
| 持续拉流 | 启用后持续监测并维护视频流，适用于需要全天监测视频丢失的通道。 |
| 混合模式 | 与当前绑定版本匹配的正式 AI 计划存在时保持常驻，分析重连期间仍维持取流。无计划时按需拉流。 |

AI 试运行和正式任务通过工作进程心跳续期。无停止通知时，实际用流租期为 30 秒。国标通道等待 RTP 接收和 fMP4 注册，RTSP 通道等待代理就绪，首次预览可能需要数秒。空闲不触发断流或恢复事件，也无法监测画面丢失。NVR 注册、保活、目录同步和父子关系独立于拉流策略。

### 当前协议边界

| 接入 | 本站实现 | 现场核对 |
| --- | --- | --- |
| GB/T 28181-2016 | IPv4 UDP SIP，Digest 注册、续租、保活、注销、分批 Catalog、INVITE/ACK/BYE 和 PS/RTP over UDP | 对外端口留空或填 0 时使用监听端口。媒体接收地址是设备可达的 ZLM 地址。核对域、平台编码、注册密码、UDP 端口及 ZLM 动态 RTP 端口范围。ZLM 需支持按 app/vhost 开关 RTP 接收端并启用 fMP4。未实现 TCP 传输 |
| ONVIF | 手动 WS-Discovery、SOAP Media 1、WS-Security、HTTP Digest、GetProfiles 与 GetStreamUri | 发现仅从指定本机 IPv4 网卡向同子网探测，不自动接纳未知设备。设备服务与 Media 服务需同源，RTSP 地址需同主机。直连 IPC 只允许一个独立视频源。仅凭 Profile 无法区分所有厂商的空槽位，遇到预分配槽位的机型建议先用仅绑定已有设备的模式 |

完整目录通过 JetLinks 消息上报 `channelCount`，国标还根据通道状态上报 `onlineChannelCount`。ONVIF 子设备会话表示最近一次认证和通道取流地址查询成功，画面是否正常以 `streamState` 为准。未覆盖存储健康、云台、录像回放、事件片段锁定和内置 zlmedia4j 托管。

## 可选的共享媒体服务和手工 RTSP 源

国标和 ONVIF 网关已在页面配置独立媒体服务时，可跳过这段示例。以下仅用于复用原有站端共享服务或手工绑定固定 RTSP 源。

```yaml
media:
  zlm:
    base-url: ${STATION_ZLM_BASE_URL}
    secret: ${STATION_ZLM_SECRET}
    app: station01
    sources:
      ipc05: ${STATION_IPC05_RTSP}
      nvr03: ${STATION_NVR03_RTSP}
      nvr04: ${STATION_NVR04_RTSP}
  monitor:
    enabled: true
    interval: 5s
    loss-confirmations: 2
```

1. `base-url` 为站端可访问的 ZLM HTTP(S) 根地址，不含 `/index/api`。同一 ZLM 服务器为各站分配独占的 `app`。视频源配置为完整 RTSP 或 RTSPS 地址，别名需唯一。更换实际机位时使用新别名并更新绑定，避免历史引用指向新相机。
2. ZLM 需要支持 HTTP API、RTSP 代理和 fMP4。浏览器通过 Media Source Extensions 播放 H.264 或 H.265，兼容性处理见下节。截图还需 ZLM 配好 FFmpeg 并能从自身访问 `base-url`。截图接口可能命中缓存或默认图片，不能单凭 JPEG 格式认定为事件当时的画面。
3. **先用测试凭据核对 ZLM 日志。** 部分原生版本关闭 `apiDebug` 后仍会记录 API 请求体，可能包含 secret 和摄像头口令。对媒体端、反向代理和集中日志禁用敏感请求记录或配置脱敏，验证后再接真实设备。媒体端口仅向受控站端服务开放，浏览器经带登录头的同源接口获取画面。
4. 启用绑定后按通道策略管理视频流，每轮全部检测结束后等待配置间隔。每站只运行一个监测实例。停用、解绑或改绑会关闭旧观看连接，下一轮回收无引用代理。外部 ZLM 与站端异常退出时应核查残留代理。

### 实时预览与按需转码

预览优先使用原始 fMP4。播放器解析完整初始化片段，按实际的 AVC、HEVC 和 AAC 轨道声明编解码器。H.265 能否直接播放取决于浏览器和设备的解码能力。

- 视频可直接解码而音频为 G.711A 时，保留视频，只将音频转为 AAC-LC。AAC 可直接播放时沿用原轨道。
- 浏览器无法直接播放视频、解码器报错或启动后一直没有可显示帧时，播放器尝试一次 H.264 兼容预览，视频宽度上限为 1280 像素，音频转为 AAC-LC。预览默认静音，可在播放器中打开声音。
- 转码由 **JetLinks 后端所在主机或容器** 上的 FFmpeg 执行，需要具备 libx264、AAC 编码和 HEVC、G.711A 解码能力。默认从 PATH 查找 `ffmpeg`，可用 `media.preview.ffmpeg` 指定可执行文件路径。每个需要转换的观看连接占一个进程，`media.preview.max-processes` 默认限制每个站端实例同时运行 4 个进程。超过上限时可关闭其他预览后重试，原流直放不占用名额。
- 关闭窗口、解绑、播放权限失效或上游结束时停止该观看连接的转码。监测、分析及录像仍使用原始视频源。信号正常仅表示 ZLM 上已注册 fMP4，排查预览时还应核对浏览器解码和站端 FFmpeg。

## 手动 RTSP 绑定和告警规则

网关自动建档的设备可直接从第 3 步开始。

1. 在产品管理中选择上表的设备类型和已有可用接入方式，导入对应物模型并发布。已有产品先核对同名属性及事件，保留其他能力。空站需先初始化可用的消息协议和接入方式。已启用官方协议与 MQTT 直连接入的站点可用该接入承载直连产品的物模型，摄像头画面由 ZLM 拉取。视频绑定本身不创建物联网会话。
2. 在设备管理启用摄像头。通过 NVR 接入时，先启用网关 `NVR-01`，再启用并绑定网关子设备 `CAM-03`、`CAM-04`。在视频接入页分别绑定外部通道 `03`、`04` 和源别名 `nvr03`、`nvr04`。设备 ID、父 ID 和通道编号为 1–64 位字母、数字、点、下划线或短横线，保留通道前导零。
3. 建立以设备为目标的告警配置。例如 `A-VIDEO-LOSS`。为摄像头产品创建两条设备场景，分别监听 `videoLost` 与 `videoRestored`，动作分别选触发告警和解除告警，绑定同一份已启用的告警配置，保留触发设备 ID。无需再用属性值重复触发同一告警。
4. 将两路通道设为 **持续拉流**。父网关在线时断开两路视频，确认各有一条当前告警。仅恢复 03 路时 04 路应保持告警。NVR 在线依据来自 JetLinks 网关会话，若现场仅有 RTSP 地址、平台无法确认 NVR 在线，子路丢失将记为未知。此时可先用直连产品验证丢失与恢复。
5. `streamState` 表示视频信号。连续未拉到流达到确认次数时上报 `lost`。ZLM 无法访问或无法核实父设备在线时上报 `unknown`，不解除既有告警。首个正常样本只上报 `healthy`，已确认丢失后恢复才上报恢复事件。主动停用尽力上报 `idle`。设备激活状态和视频信号相互独立。

## 接口与持久化

普通接口沿用 Community 登录与响应包装。播放和截图直接返回二进制，浏览器以 `X-Access-Token` 请求，不在 URL 传令牌。长连接每 10 秒复查用户登录状态及播放权，复查失败会关闭本次预览。

| 方法与路径 | 权限 | 用途 |
| --- | --- | --- |
| POST /media/gateways | device-gateway 的 save | 新建并保存停用的原生网关 |
| GET /media/gateways/{id}/config | device-gateway 的 save | 读取编辑表单和版本，凭据仅返回设置状态 |
| PUT /media/gateways/{id} | device-gateway 的 save | 以最新 version 整体更新参数、设备和映射，启用时重载 |
| DELETE /media/gateways/{id} | device-gateway 的 delete | 删除已停用且无原生引用的网关 |
| GET /media/gateways | device-gateway 的 query | 网关运行状态、设备及目录结果 |
| POST /media/gateways/{id}/_sync | device-gateway 的 save | 刷新运行中网关的通道目录 |
| POST /media/gateways/{id}/_discover | device-gateway 的 save | 从指定站端网卡发现 ONVIF 服务 |
| GET /media/models/{type} | query | 下载 camera、child 或 nvr 物模型 |
| GET /media/sources | save | 查看服务器预设别名，响应不含 RTSP 地址 |
| GET /media/bindings | query | 查询设备 ID、设备名称、父子绑定、信号、拉流策略 `pullMode` 和是否按策略常驻 `keepAlive` |
| GET /media/bindings/{deviceId}/at?timestamp=… | query | 按事件时间戳（毫秒）查询事发时绑定。无记录返回 404 |
| POST /media/bindings | save | 新增绑定，初始 version 为 0，可选 `pullMode`，默认 `onDemand` |
| PUT /media/bindings/{deviceId}/pull-mode?version=…&mode=… | save | 按当前绑定版本设置 `onDemand`、`continuous` 或 `hybrid` |
| PUT /media/bindings/{deviceId} | save | 使用最新 version 替换绑定或启停 |
| DELETE /media/bindings/{deviceId}?version=… | delete | 解除映射，保留 JetLinks 设备和映射历史 |
| GET /media/bindings/{deviceId}/live.mp4 | play | 同源 fMP4 长连接。省略 `transcode` 直放，`audio` 只转音频，`h264` 使用兼容预览 |
| GET /media/bindings/{deviceId}/snapshot.jpg | snapshot | 手动截图和卡片缺图时可启动取流。自动获取常驻通道的截图时带 `existingOnly=true`，仅允许读取已就绪的常驻流 |

新增绑定示例

```json
{"deviceId":"CAM-03","parentId":"NVR-01","channelId":"03","sourceId":"nvr03","enabled":true,"version":0}
```

更新和删除同时校验设备 ID 与配置版本。冲突返回 409，需刷新核对。配置替换或删除时，在同一事务内封存原绑定的有效期，区间含起点、不含终点。历史记录保存源别名和通道，不保存视频及密码。最近确认的信号写入当前绑定，运行诊断在进程内维护。消息受理与信号持久化分两步完成，异常中断时可能重报，规则联动应保持幂等。
