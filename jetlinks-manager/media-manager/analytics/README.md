# Community 2.11 场站视频分析

## 先从 9100 试运行

登录 Community，刷新菜单，打开 **视频智能分析 → 实时分析与算法调试**。开发站入口为 [实时调试](http://192.168.1.210:9100/#/video-analytics/live) 和 [仪表标定](http://192.168.1.210:9100/#/video-analytics/meters)。

- 无摄像机时，点 **人员区域入侵、指针压力表、数字显示仪** 中的一张样本卡片。站端循环推送本地素材并调用实际算法。人员样本使用港区静态画面编码的视频，适合校验检测及入侵，不能用它验收越线、计数。两张仪表照片都是近零读数，适合检查视频解码、标定和结果显示。
- 有临时摄像机时，点 **临时 RTSP 拉流**，填入完整地址，选择算法，点 **拉流调试**。只接受许可网段内的 IPv4 地址，默认端口 554 和 8554，走 RTSP over TCP。浏览器仅显示抽帧预览，服务端持有本次调试的临时地址。含密码的链接应通过 HTTPS 或本机回环登录后使用，避免在明文局域网传输。关闭窗口即释放会话，失联约 40 秒关闭预览。未配置许可网段时隐藏该入口。
- 已接入时，在 **视频资源管理** 中选择空闲或拉流正常的通道，点该行 **AI 分析**，或在调试页直接选择设备或 NVR 通道。按下表画区、画线或标定。样本及临时地址不能启用正式联动。
- **分析任务管理** 显示本站正式任务及本次登录的临时任务，可停用。**算法管理** 展示版本、可调参数、依赖及启停状态。**模型管理** 校验已注册基础模型文件的 SHA-256，可启停。停用前需先停止依赖任务，算法及权重的安装仍由站端管理。**分析事件记录** 区分正式和试运行，可筛选设备、算法和阶段，提供场景、告警配置及记录入口。**推理服务监控** 展示任务数、处理速率、积压数和 GPU 资源。

### 权限

独立菜单使用 `video-analytics` 和八个 `video-analytics-*` 子项。安装保留原有视频接入和角色分配。普通角色应在权限分配中勾选一级菜单及需要的子项，重新登录。默认沿用本站 `video-binding` 操作权限，菜单可见性控制入口。权限按同一资源合并，拥有配置权限即具备该资源的站级配置能力。仅适合单站、单管理边界。

| 场景 | 所需操作 |
| --- | --- |
| 视频资源 | 查询。另按需授予预览、截图、配置、解绑 |
| 样本试运行、绑定设备试运行、查询分析数据 | 查询和预览 |
| 临时 RTSP、保存或删除标定、校验和启停模型、启停算法、启停正式任务 | 查询、预览和配置 |
| 设备、产品、网关、规则、告警 | 按原有模块分别授权，分析页不额外授予 |

### 开发模式

本地运行 Community 8848 和主界面 9100 时，可单独启动试运行服务。需要先构建并将 `ui/dist` 作为 `static/media-ui` 资源打进媒体模块。开发模式下把以下两条配置写入主界面的 `.env.development.local`，Vite 重新加载后生效。正式打包时由 Java 代理分析请求，无需第二条配置。

```dotenv
VITE_APP_DEV_PROXY_URL=http://127.0.0.1:8848
VITE_STATION_AI_PROXY=http://127.0.0.1:18182
```

```bash
export AISTATION_HOME=/workspace/视频分析/aistation-video-analytics
export AIS_JETLINKS_BASE=http://127.0.0.1:8848
export AIS_DEVICE=cuda AIS_STRICT_GPU=1
export AIS_CAMERA_CIDRS=192.168.1.0/24 AIS_CAMERA_PORTS=554,8554
bash jetlinks-manager/media-manager/analytics/run-station.sh
```

按现场实际摄像机网段缩小许可范围。分开启动时先启动推理服务，再从 IDEA 启动或重启 JetLinks。分析服务通过 JetLinks 的 `/authorize/me` 校验登录及权限。使用同一个数据目录和端口时，只能启动一个分析服务。切换到下方联动模式前应先正常停止独立服务和旧 Java 实例。

## 启动与现场试运行

本版本面向单站部署。Community 和 AIStation 在同一主机运行，继续使用该站现有的 PostgreSQL、Redis、设备注册表和 ZLMediaKit。摄像机必须能在视频接入页面正常预览，浏览器支持 H.264 MSE。视频源由站端按绑定版本解析。两个分析入口对已绑定通道都调用[视频接入的原有预览播放器](../ui/src/player.ts)，由它选择是否需要兼容转码。推理服务使用授权后的原始 fMP4，保留源分辨率，不需要用户再次填写 RTSP 密码。

1. 按[视频接入构建说明](../README.md)打包两个界面及 Community。保留原站点数据库、媒体、端口等参数。先在测试站验证，避免两套服务同时管理同一站点。
2. 准备包含现有模型、算法清单、Python 虚拟环境的 AIStation 视频算法仓库。已验证本机 0.2.0.dev0 工作区。此适配层使用其 Python 运行时 API，包括任务管理器、帧观察器、仪表服务和本地发件箱。升级该仓库后需重新跑回归测试。
3. 在 Community 根目录，用以下脚本包装原有 Java 启动命令。在独立工作目录运行时请使用绝对路径，并保留原来的 Spring 配置。

```bash
export AISTATION_HOME=/workspace/视频分析/aistation-video-analytics
export AIS_DEVICE=cuda AIS_STRICT_GPU=1
bash jetlinks-manager/media-manager/analytics/run-station.sh \
  java -jar jetlinks-standalone/target/application.jar
```

启动脚本会等待本机分析服务就绪后再启动 Java。CPU 环境可用 `AIS_DEVICE=cpu AIS_STRICT_GPU=0`。默认 Python 路径为算法仓库下的 `.venv/bin/python`，可用 `AIS_PYTHON` 指定。分析服务仅监听回环地址。两端的 `AIS_JETLINKS_PORT` 必须一致，默认 18182。

- 同一 Linux 用户分开启动时，脚本首次创建 `~/.local/share/jetlinks-analytics/station.token`，再次启动时复用它。文件只允许当前用户读取，建议权限 0600，父目录 0700。Java 启动时读取同一文件。自定义路径可在两端设置相同的绝对路径 `AIS_JETLINKS_TOKEN_FILE`。
- 已显式设置的 `AIS_JETLINKS_TOKEN` 优先于文件，需在两端保持一致，至少 32 个随机字符。不要将令牌放在前端、仓库、命令行或日志中。更换令牌后要重启两端。
- 如果界面提示没有加载共享令牌，请先检查推理服务和 Java 的运行用户、文件权限及配置来源，然后重新启动 Java。独立试运行通过登录权限授权，不依赖正式联动配置。

4. 登录后进入 **视频智能分析 → 实时分析与算法调试**，选择空闲或拉流正常的摄像机，点击 **拉流调试**。首次打开空闲通道会等待取流。也可从原视频接入页的 **AI 分析** 进入。具备视频查询和预览权限的用户可以试运行。摄像机设备详情的 **AI 视频分析** 按钮也可直接打开该设备。
5. 选择业务算法，按下表配置。点击 **开始测试**，检查帧数、帧率、框、触发记录或读数质量。检测框来自最近一次分析采样，和浏览器视频可能有时间差。关闭窗口或切换摄像机结束试运行。浏览器意外退出后任务租约约 30 秒失效。试运行数据只在本地调试库短期保留，不上报平台。
6. **停止测试** 后保留当前窗口内的参数。正式上报前按下节扩展物模型并设置规则。每台摄像机最多一份持续联动配置，每份选择一个业务算法和一个区域或仪表。启用后关闭窗口仍继续运行。更换机位或变焦前先停用联动并处置遗留告警。已变更版本的旧绑定不会自动套用标定，需停用旧任务后重新配置。删除绑定前请先停用任务。

| 算法 | 配置及验收方法 |
| --- | --- |
| 人员区域入侵、长时间停留 | 绘制 3 至 32 个不自交顶点或选择全画面，配置置信度和持续时长。以脚底中心判断。验证进入、停留、离开 |
| 越线、越线计数 | 点选线段两端，人员双向穿越，核实事件和重复计数情况 |
| 人员聚集、岗位离岗 | 配置区域和持续时长，聚集另设人数阈值。分别验证聚集消散、离岗返岗 |
| 画面质量诊断 | 使用整幅画面，检查遮挡、亮度、冻结等事件 |
| 指针表 | 点击表盘框对角、指针轴心、最小刻度、最大刻度共 5 点。填写量程、方向、位号和单位。只适用线性单圈刻度，起止刻度不能重合 |
| 数字显示仪 | 框住一项完整数字及正负号和小数点，尽量排除单位、相邻数字与指示灯。微调四边百分比，核对 OCR 原文、单位和小数位数 |

仪表按约 1 秒周期采样，其他算法目标间隔 200 毫秒。反光、低分辨率、OCR 歧义和机位变化会影响读数。仅 GOOD 写入最新数值。无效时只更新质量，展示最新有效值时必须一并判断当前质量和采集时间。样本验证不能替代现场量程、精度和连续运行验收。

## 正式联动与告警规则

在 **视频接入 → 物模型模板 → AI 分析扩展** 下载[扩展模板](../src/main/resources/media-models/analytics.json)。将其中的事件和属性合并到对应的直连或子摄像机产品物模型，再发布。保留原有 `streamState`、`videoLost`、`videoRestored` 及其他业务定义。普通试运行无需修改产品。正式启用要求预览及配置权限，会校验对象事件 `aiVideoEvent`，仪表另需 `aiMeterValue` 和 `aiMeterQuality`。

1. 在规则引擎中创建场景。触发源选择对应摄像机产品与设备，操作选择上报事件 **AI 视频分析结果**。录像机下各通道选子设备。以事件数据中的 `algorithm` 限定算法，仪表还可按 `pointId` 限定位号。规则通过设备事件主题 `/device/{productId}/{deviceId}/message/event/aiVideoEvent` 接收。
2. 在告警管理中创建**按设备**的告警配置，配置触发和解除动作并关联同一告警。不同业务或位号需要独立告警时分开配置。启用场景和告警配置。系统不会自动创建现场告警、通知或设备控制动作。
3. 在分析窗口点 **启用联动** 并确认。按下表验证。重点检查多个目标进入后分批离开、两台不同摄像机同时触发、数值为零、遮挡和断流。停用任务不会生成虚假恢复事件。

| 算法字段 | 触发条件 | 解除或处理条件 |
| --- | --- | --- |
| `v01-zone-intrusion`、`v05-zone-dwell` | `phase = open` | `phase = recover` 且 `activeCount = 0`，避免一人离开就解除整区告警 |
| `v04-crowd-density`、`v06-duty-absence`、`v08-video-health` | `phase = open` | `phase = recover` |
| `v02-line-crossing`、`v03-line-counting` | 越线为 `open`，计数为 `count` | 单次事件，按业务选择通知、计数或人工处置 |
| `read-analog`、`read-digital` | 设置高低限后越限为 `open` | 恢复为 `recover`。日常采样为 `reading`，不能将每条读数都当作告警 |

## 运维与验证

- 使用单一分析进程及独立的 `AIS_JETLINKS_DATA` 目录，默认 `~/.local/share/jetlinks-analytics`。不要复用独立 AIStation 实例的数据库。目录包含任务、标定、SQLite 发件箱及本地证据，需限制访问并监测磁盘。已处理发件箱保留约 1 小时，读数及证据约 24 小时。正式配置重启后由 Community 重新校验绑定并续租，后台任务不依赖浏览器。
- 设备消息通过现有 `VideoDeviceAdapter` 上报，NVR 子设备保留父子封装。平台受理后确认发件箱。重试复用消息 ID，消费端按 `eventId` 去重。受理不代表所有下游历史库已落盘。停用时取消尚未发出的消息，待确认持续增长时应检查产品物模型、绑定和平台日志。
- 自动测试使用工作区样本和临时 SQLite。需要 FFmpeg、libx264、AIStation 自带的 dock 视频及两张仪表样本。单独执行不写现场站点。Java 集成测试使用真实设备消息总线、设备事件 SQL 和告警处理器，测试驱动场景分支，当前告警及解除记录使用 H2。正式场景调度、时序历史库、实际摄像机和通知渠道仍需现场验收。

```bash
cd jetlinks-manager/media-manager
(cd ui && node --test tests/*.test.mjs)
(cd analytics && PYTHONPATH="$AISTATION_HOME/src" AIS_TEST_FMP4=1 \
  "$AISTATION_HOME/.venv/bin/python" -B -m unittest -v)
cd ../..
./mvnw -Ptimescaledb,ui -pl :jetlinks-standalone -am \
  -Dtest='Video*Test,Gb*Test,Onvif*Test,Zlm*Test' \
  -Dsurefire.failIfNoSpecifiedTests=false -Djacoco.skip=true package
```
