# JetLinks Community 视频分析

`media-analytics` 把 AIStation V4.2 的控制接口接入 Community。浏览器进入 **物联网 → 设备管理 → 视频分析**，沿用站端登录、菜单、设备和授权体系。路由为 `/#/iot/device/video-analysis`，不需要单独启动分析网站。

## 模块分工

| 位置 | 职责 |
| --- | --- |
| Community UI 的 `src/modules/media-analytics-ui` | 原生页面、动态表单、区域和仪表标定、任务预览、版本和复核操作 |
| `jetlinks-manager/media-manager` | 设备通道、ZLMediaKit 拉流、截图、播放和视频绑定版本，提供可续期的外部读者和内部流路由 |
| `jetlinks-standalone` | 装配 `AnalysisChannels`，安装分析菜单，缺失分析包时提供状态入口 |
| `jetlinks-manager/media-analytics` | 检查权限、空间、通道与版本，访问已登记的 V4 服务，管理测试样本和人工复核记录 |
| AIStation V4.2 | 算子、模型、插件、任务图、推理运行时、事件、证据和 VLM 复核队列 |

两个 Java 业务模块互不直接依赖。站端适配器只传递通道身份、版本、内部媒体路由和拉流请求。浏览器经同源 `/media/analytics` 访问分析服务，经 `/media/bindings` 访问视频。分析页面不接收 RTSP 明文或 GPU 节点令牌。GPU 节点直接读取中继流，Java 不转发推理视频帧。

## 构建和部署

前后端都使用 `dev/video-analytics-v4` 分支，从 `dev-2.11` 创建并合入 `feature/video`。在与 `jetlinks-community-ui-2.11` 同级的 `jetlinks-community` 根目录执行。使用 JDK 17、Node.js 22.18 及以上、pnpm 和 npm。

```bash
pnpm --dir ../jetlinks-community-ui-2.11 install
pnpm --dir ../jetlinks-community-ui-2.11 run build:server
./mvnw -Ptimescaledb,ui,media-ui -pl :jetlinks-standalone -am -DskipTests package
```

`ui` 读取同级 Community UI 的 `dist`。仅使用 Maven 仓库中的旧版 UI 无法显示新路由。`media-ui` 会在打包前执行视频接入页面的安装、类型检查和构建。已有最新 `jetlinks-manager/media-manager/ui/dist` 时可省略 `media-ui`，该目录需包含 `playback.js`。播放模块按需加载，地址为 `/media-ui/playback.js`。

保留前端入口并从可运行包中去掉分析库，可以单独执行以下构建。打包输出仍为 `jetlinks-standalone/target/application.jar`，若需保留两种包请在下一次构建前分别存档。

```bash
./mvnw -Pvideo-only,timescaledb,ui,media-ui -pl :jetlinks-standalone -am -DskipTests package
```

`video-only` 在 Spring Boot 重打包时排除 `media-analytics`，编译时仍会检查站端适配器。两个版本都保留视频接入。仅需暂时停用分析服务时，默认包不配置 `media.analytics` 即可。启动参数、数据库、Redis 和视频接入配置沿用 [视频接入说明](../media-manager/README.md) 和 Community 的部署说明。

站端启动或首次菜单初始化时，在 `device` 下新增 `video-analysis`。不会覆盖管理员已有的同名菜单或反复重建人工删除的菜单。可用 `media.analytics.menu-enabled=false` 关闭自动安装。该开关不删除已有菜单，也不改变 API 授权。新库先完成初始化并给角色授权，再重新登录。

## 分析服务配置

下例适用于单站点、单 V4 控制端。地址、目录和身份均为示例，按实际部署替换。只配置需要使用的空间。未启用生产时请直接省略 `live`。在 JetLinks 外部配置文件中设置以下内容。

```yaml
media:
  analytics:
    menu-enabled: true
    endpoint: http://127.0.0.1:19452
    test:
      token-file: /srv/jetlinks/analytics/access/lab.token
      sources-directory: /srv/aistation/sources/lab
      sample-directory: /srv/aistation/lab-media
      samples:
        - ref: panel-fixture
          name: 工艺区仪表样本
    live:
      token-file: /srv/jetlinks/analytics/access/production.token
      sources-directory: /srv/aistation/sources/site01
    relays:
      - server: http://zlm.site.internal:8080
        rtsp: rtsp://zlm.site.internal:554
```

- `endpoint` 配置控制端根地址。站端会添加 `/v4` 路径。跨主机应使用可信内网和 HTTPS。在浏览器中不要填写控制端和视频源的密钥。
- 每个空间使用 V4 颁发的独立服务身份。测试身份的 `principal.test` 为真，生产身份为假。写操作需要 V4 端允许管理操作。JetLinks 每次访问都重新读取凭据，轮换后无需重新编译。测试和生产使用相同的令牌会被拒绝。
- 建议一并只读挂载 V4 对应的同名授权文件，例如 `lab.token` 与 `lab.json`。存在该文件时会验证摘要与空间。若单独挂载令牌，当前 V4 能力接口不返回身份信息，部署人员须先核实凭据所属租户、空间与角色。
- 每个接入空间对应一个固定租户。更换租户或站点前先隔离本地样本、复核表和历史数据。按站端视频绑定权限授权，本版不提供多租户共享站点下的逐通道数据隔离。
- `samples` 是可选的 V4 预登记文件源清单。只有配置了测试空间的 `sample-directory` 和 `sources-directory` 才开放上传。两个目录必须已存在。新导入的样本在 JetLinks 和 GPU 主机上应使用相同的绝对路径。源目录应对应 GPU 端 `$AIS_HOME/sources/<tenant>`，允许站端安全创建文件和同目录硬链接，并支持 POSIX 权限。生成文件权限为 `0600`，两个进程需具备相应的文件访问权限。
- 上传需要 JetLinks 运行环境中可调用支持 libx264 的 FFmpeg。支持 JPG、PNG、MP4、MOV，单文件上限 100 MiB。取首路视频，最长 300 秒，最大 1920×1080，去除音轨并将时间戳归零。禁用 B 帧以对齐回放和真值时间。样本保存在测试目录，列表展示最近 250 个导入文件及预设样本。清理前先核实运行任务和历史版本的依赖。

### 绑定摄像机

1. 在视频接入中完成设备启用、通道绑定、预览和截图检查。物模型应包含 `streamState`。在设备详情中也可以直接进入该设备的实时分析页。
2. 自动映射时，`relays[].server` 必须与该通道实际使用的 ZLMediaKit HTTP 根地址精确匹配。`rtsp` 指向 GPU 能访问的 RTSP 或 RTSPS 根地址，不附加应用名、流标识、查询串或路径。站端根据实际应用名及流标识生成引用。
3. 不具备共享源目录时，在 V4 侧预先登记受控的摄像机源，并将该源绑定到当前 JetLinks 设备版本。使用 `GET /media/bindings` 获取实际 `version`。以下片段可放入对应空间，显式绑定优先于自动映射。

```yaml
media:
  analytics:
    test:
      cameras:
        - device-id: camera-west
          version: 1730000000123
          ref: west-camera
```

4. 映射只对当前版本有效。通道改绑后，重新选择通道并预检任务。切换实体机位应使用新的源别名并停掉引用旧机位的任务，避免原中继地址被复用。
5. 预检只登记不可覆盖的源引用，确认发布时才请求开启摄像机。后台按运行任务续期，正常轮询间隔约 12 秒，停止续期后租约约 65 秒到期。按需通道在下一轮检测回收，其他观看者或常驻策略会继续使用流。沿用视频接入模块的单站单监测实例部署方式。

## 服务状态和权限

`GET /media/analytics/status?space=test` 返回可选空间、实际空间、站端操作权限、预览和截图权限、上传开关及服务能力。未配置空间时不启动后台拉流轮询。工作台在进入页面、重新激活和手动刷新时检查状态。

| 状态 | 用户处置 |
| --- | --- |
| `NOT_INSTALLED` | 当前安装包不含分析模块。可进入视频接入，需分析时安装完整版 |
| `UNREGISTERED` | 已安装模块，尚未配置控制端和任何空间凭据 |
| `DENIED` 或站端 403 | 核对视频接入、视频分析查询权限，重新登录 |
| `UNAVAILABLE` | 检查服务地址、连通性、凭据和空间。修复后点重新检测 |
| `INCOMPATIBLE` | 当前适配 V4.2 及后续 V4 兼容接口，检查控制端版本 |
| `NOT_READY` | 核查 GPU 及 nvurisrcbin、nvv4l2decoder、nvstreammux、nvinfer、nvtracker |
| `READY` | 加载当前空间的任务、通道、算法能力和模型目录 |

所有正常分析操作同时要求 `video-binding:query` 和 `video-analytics:query`。表中未注明前缀的操作属于 `video-analytics`。站端服务逐项鉴权，菜单可见性仅控制界面。

| 业务操作 | 追加权限 |
| --- | --- |
| 查看任务、版本、目录、监控、事件、点位和复核历史 | 无 |
| 预览、通道截图 | 分别为 `video-binding:play` 和 `video-binding:snapshot` |
| 编辑、预检、导入样本、查看测试逐帧跟踪、启动及停止测试、测试回滚 | `save` |
| 发布、停止和回滚生产任务 | `save` 和 `publish` |
| 发布或回滚包含实时源的任务 | 另需 `video-binding:play` |
| 创建和操作模型灰度计划 | `publish` 和 `video-binding:play`，测试空间还需 `save` |
| 注册算法或模型版本，变更版本状态 | `manage`，生产变更状态另需 `publish` |
| 请求 VLM 复核、追加人工复核 | `review` |
| 读取事件证据、回放上传样本 | `evidence`，回放上传样本还需 `save` |

## 工作流和边界

- **分析总览、实时分析** 复用已绑定的视频通道。单画面和四画面可独立选择。事件按任务查询，所选通道与任务不匹配时会提示。实时事件和监控通过轮询更新。逐帧框和轨迹用于实验室回放，当前接口未提供带时钟同步的实时叠图。
- **分析任务** 可从已发布业务模板创建，也可自定义源、模型、点位、算子依赖和业务绑定。在高级配置中可使用完整任务 JSON，任务标识与空间服从当前表单。对修改后的图重新预检，核对重建影响和版本摘要后再确认。写入前复验摘要并提交 `expected`，修订冲突必须刷新。提交超时先核实实际修订，避免重复发布。
- **算法和模型管理** 从 `discovery` 和 `catalog` 读取定义、参数和模型槽位。可组合基础算子、行为、插件与业务模板，登记资产新版本，检查模型指标、数据集和引擎摘要。版本登记只接收描述数据。权重、插件库、TensorRT 引擎构建和离线批准由可信节点负责。灰度发布按任务组按序推进，观察期间检查样本数、过载丢帧和时延。结束观察后按 V4 状态选择回滚或最终确认。
- **点位监测** 覆盖指针表、数字显示仪、指示灯、阀门、表面变化和扩展点位。用抓图或本地参考图做四点校正，在校正平面设置刻度、数字框或状态区域。标定变化必须更换版本并重新采集受影响的固定参照区。过期、拒读、通信失败、标定不符时隐藏当前值，最后有效值单列展示。
- **分析事件** 提供事件详情、证据、来源、关联、VLM 请求和人工结论。人工记录追加到 EasyORM 管理的 `media_analysis_review`，按空间、任务、事件检索。VLM 需要节点已配置复核策略及提供方。读取 V4 的事件游标不会提交 Kafka 消费进度，也不替代后续告警联动。
- **算法实验室** 只出现在测试空间，支持注册样本和已接入的实时源。同一任务不可混合文件与实时流。仅对当前修订的单次文件回放导入真值做预评估。正式验收使用 V4 离线评测，合成素材不能证明现场精度。
- **运行监控** 展示 GPU 型号、DeepStream 版本、流水线状态、NVDEC、采样、丢帧、重连、推理时延与输出积压。当前 V4 接口未提供 GPU 利用率、显存时序和主机日志。

## 回归验证

在 Community 根目录运行站端测试。

```bash
./mvnw -pl :jetlinks-standalone -am -DskipTests=false \
  -Dtest='AnalyticsTest,AnalyticsChannelConfigurationTest,AnalyticsMenuInitializerTest,Video*Test,Gb*Test,Onvif*Test,PreviewTranscoderTest,Zlm*Test' \
  -Dsurefire.failIfNoSpecifiedTests=false test
npm --prefix jetlinks-manager/media-manager/ui test
```

浏览器回归使用实际生产构建和模拟站端接口，需先构建两个页面并准备 Playwright Chromium。请核对报告中的跳过项，缺少构建文件时相关用例会跳过。

```bash
cd ../jetlinks-community-ui-2.11
pnpm exec playwright test tests/e2e/media-analytics.spec.ts tests/e2e/video-gateway.spec.ts
```

真实 GPU 集成测试需单独准备一次性工作目录。以下第一组命令在已安装依赖、已编译节点的 V4 工程中运行。使用空闲端口，避免连接现有生产实例。

```bash
export AIS_HOME="$(mktemp -d)"
echo "$AIS_HOME"
./station cli init
./station tool panel_fixture
./station start --port 19452
```

另开终端，回到 Community 根目录，填入上一步输出的测试目录。用例会创建测试任务、样本和复核记录。

```bash
export V4_TEST_DIR=/path/to/disposable-lab
export V4_TEST_PORT=19452
./mvnw -pl :media-analytics -am -DskipTests=false \
  -Dtest=AnalyticsV4IT -Dsurefire.failIfNoSpecifiedTests=false test
```

站点上线前还应使用实际角色、摄像机和 ZLMediaKit 测试改绑、断流、跨机网络和并发。用已批准的现场样本核实阈值、仪表误差、异常拒读、业务告警和 VLM 质量。
