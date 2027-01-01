# 云游校园 · 联机服务

[主项目 · 漯河高中北校区](https://github.com/aadsw/luohe-north-campus) · [服务配置](#配置与密钥) · [部署与升级](#部署排空和升级) · [验收记录](ACCEPTANCE.md)

这是 [云游校园](https://lhgzbxq.online/) 的独立 Go 联机服务。主项目需要仓库访问权限，提供网页、Node.js 业务核心与 SQLite 持久化。这里负责 WebSocket 接入、房间和附近玩家同步，可单独构建、测试和部署。主项目通过 `Server/realtime/` 引用经过联调的提交。

| 入口 | 职责 |
| --- | --- |
| [服务程序](cmd/rt/) | 启动线路、读取配置、处理排空和停机信号 |
| [核心通信](internal/core/) | 获取世界、上报心跳、消费一次性票据 |
| [实时连接](internal/transport/) · [房间](internal/room/) | 接入与限流、移动校验、楼层与距离筛选、门同步 |
| [协议](internal/wire/) · [跨语言样本](testdata/campus-rt-v1.json) | 编解码与主项目一致的 `campus.rt.v1` 数据帧 |

每个实例拥有一个内存房间，最多 64 人，10 Hz 模拟与广播。重启后玩家重新领票，位置和旧租约不会从磁盘恢复。

## 本机运行

安装 Go 1.27.3，Linux 竞态测试还需要 C 编译器。在本模块根目录执行以下命令。独立模块不需要父目录的工作区或文件。

```sh
export GOWORK=off
go mod download
go mod verify
go vet ./...
go test ./...
go test -race ./...
go test -run '^$' -bench . -benchmem ./internal/wire ./internal/room
CGO_ENABLED=0 go build -buildvcs=false -trimpath -o campus-realtime ./cmd/rt
./campus-realtime --version
```

### 没有业务核心时

以下测试会自动生成一次性机器凭据、合成身份和临时票，启动 `httptest` 回环核心及独立的 Go 监听器，结束时清理连接。无需启动其他服务或提供配置。模拟器只被测试引用，生产程序始终核验票。

```sh
go test -count=1 -v -run '^TestT0' ./internal/transport
go test -count=1 -v ./internal/core ./internal/room ./cmd/rt
go test -run '^$' -fuzz=FuzzDecode -fuzztime=15s ./internal/wire
CAMPUS_LOAD=1 go test -v -count=1 -run '^TestCapacity$' ./internal/room
CAMPUS_LOAD=1 go test -v -count=1 -run '^TestLoopbackLoad$' ./internal/transport
sha256sum testdata/campus-rt-v1.json
```

## 启动联机服务

先在主核心登记线路，准备独立的机器密钥。复制 [`.env.example`](.env.example) 为本模块的 `.env`，填写网站源、核心内网地址、线路 ID 和密钥文件路径。不要复制主项目的 `.env`。从本模块根目录启动编译好的程序，在另一终端检查就绪状态。

```sh
./campus-realtime --env-file .env
```

```sh
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

`/healthz` 验证进程存活，`/readyz` 返回 200 后再开放线路。客户端从主站登录、获取一次性票据，通过 `/v1/ws` 加入。两个探针均只供内部监控。

### 与已登记的本机核心联调

核心和网页都使用 `http://localhost:4186`，在核心侧设置 `HOST=localhost`，登录 Cookie 限业务主机。分别准备两份与核心登记内容配对的测试密钥。用以下命令在两个终端启动，密钥路径按本机分发位置调整。

```sh
ALLOWED_ORIGIN=http://localhost:4186 CORE_ORIGIN=http://localhost:4186 \
SERVER_ID=north-01 LISTEN_ADDR=127.0.0.1:8080 NODE_KEY_FILE=/run/secrets/north-01 \
./campus-realtime

ALLOWED_ORIGIN=http://localhost:4186 CORE_ORIGIN=http://localhost:4186 \
SERVER_ID=north-02 LISTEN_ADDR=127.0.0.1:8081 NODE_KEY_FILE=/run/secrets/north-02 \
./campus-realtime
```

| 线路 | 浏览器连接 | 内部探针 |
| --- | --- | --- |
| `north-01` | `ws://127.0.0.1:8080/v1/ws` | `http://127.0.0.1:8080/readyz` |
| `north-02` | `ws://127.0.0.1:8081/v1/ws` | `http://127.0.0.1:8081/readyz` |

不要把上述 WebSocket 主机换为 `localhost`。浏览器按主机隔离 Cookie，端口不同仍可能携带业务会话。集成测试用合成主机 Cookie 验证两条线路均收不到它。生产网站使用独立业务主机，反代再移除 Cookie 和外来机器头。

## 配置与密钥

`./campus-realtime --env-file /etc/campus-realtime/north-01.env` 显式指定配置文件。默认只检查当前工作目录的 `.env`，可完全依赖进程变量。相同键以进程环境为准。模板见 [`.env.example`](.env.example)。支持空行、整行 `#` 注释和逐行 `KEY=value`，可使用一对单引号或双引号。不执行 shell、不展开变量，拒绝未知键、重复键和缺失的显式文件。相对密钥路径从工作目录解析。

| 键 | 规则 |
| --- | --- |
| `SERVER_ID` | 与核心预登记 ID 完全相同，匹配 `^[a-z][a-z0-9-]{0,31}$` |
| `LISTEN_ADDR` | 默认 `127.0.0.1:8080`。容器监听全部网卡时需另设访问控制 |
| `ALLOWED_ORIGIN` | 唯一、完整、逐字匹配的 HTTPS 网站源，不带路径、斜杠、凭据或查询 |
| `CORE_ORIGIN` | 固定 HTTPS 核心源，验证系统 CA，禁跟随重定向。两个源仅在回环主机允许 HTTP |
| `NODE_KEY_FILE` | 每线路独立的普通文件，使用至少 32 个随机字节的无填充 Base64URL 文本，仅允许末尾换行。文件上限 4096 B |
| `MAX_PLAYERS` | 1–64，默认 32，生效值取本机与核心的较小值。下调后在场者保留，满员仍就绪 |
| `LOG_LEVEL` | `debug`、`info`、`warn` 或 `error`，默认 `info` |

由部署人员通过受控渠道给核心和对应实例分发同一份凭据。建议服务用户独占 `0400`，或 `root:campus-rt` 配 `0440`，仅给必要目录遍历权限。真实配置、私钥、票、日志和构建产物放在版本控制之外。轮换密钥时先排空，协调更新配对文件并重启。服务不热读密钥。不要在终端参数、URL、工单或日志中粘贴密钥、票或首帧。

## 控制面和连接时序

1. `GET /healthz` 返回 200 表示监听存活。`GET /readyz` 只在已验证世界且机器心跳有效、未排空时返回 200，否则为 503。启动先请求 C1 `GET /internal/rt/v1/world`，验证 `luohe-north`、规则 1、摘要格式、厘米边界、点位及出生点。生产信任认证响应中的原始 `mapId`。只在测试中按 C1 排版还原样本字节验算摘要。
2. 每次启动生成新的 16 字节随机 `bootId`，以 32 位小写十六进制上报。C2 `POST /internal/rt/v1/heartbeat` 首次立即，随后每 10 秒一次，单个请求在途。启动临时失败按 1、2、4、8、10 秒上限加抖动重试。`INSTANCE_BUSY` 退避等待旧实例失效。时限从请求发出起算，内部调用超时 2 秒。成功心跳间隔达到 20 秒暂停接纳，单个授权满 30 秒未续期关闭。续期只影响本次列出的租约。核心重启或注销时按撤销列表清理。
3. C3 线路列表与一次性票由 Node 提供。浏览器选线并加载同版地图后才领票，票有效 20 秒且不占座。Go 只升级精确 `/v1/ws`、唯一合法 Origin、子协议 `campus.rt.v1`，禁用压缩和查询参数。每个 TCP 来源握手桶 16 次/秒、突发 32，只认对端地址。全局最多 16 条待认证连接，8 次在途消费。代理后来源共享本机桶，外层代理按来访地址另做限频。
4. 升级后 5 秒内唯一首帧为文本 `join`，精确字段 `t,v,ticket,mapId`。本机核对地图后只调用一次 C4 `POST /internal/rt/v1/consume`。内部请求携带 `Authorization: Bearer …` 和 `X-Campus-Node`，JSON 严查字段、重复键、大小、类型和尾随值，限制 16 KiB。核心给出的 `subject`、`lease` 只在内存中使用。授权结果回到时钟后复核连接、地图、实例、期限与容量。同主体只允许更大的 `grant` 替换，并分配新 `pid`。
5. 文本上限分别为客户 512 B、服务端 1024 B。`welcome` 后先 `add` 再发含本人的全量快照。接收客户端 15 B 小端 MOVE，序号从 1 开始，按半区间比较，入口 20 帧/秒、突发 5。客户端正常上限 10 Hz。`warp` 和 `resync` 分别每秒最多一次。传送和纠正递增 `rev`，保留 `ack`，`reset` 后发全量。每 15 秒 Ping，45 秒无 Pong 关闭。
6. 单写者按断开与撤销、接纳、控制、移动、门和可见性、广播顺序推进。使用未经偏移的脚底厘米坐标，只有二进制 Z 加减 20000。位移预算分水平与垂直，最多积累 300 ms 加一次 2 cm 量化余额。走跑 500 ms 无更新转静止。楼内异层隔离，进入和退出半径 60/68 m。门每秒开合 1.8，广播 Q8 值。校验基于轻量规则，无法证明完整网格碰撞、精确接地或业务权限。
7. 每人每轮最多一批，头 9 B、每人 15 B、最大 969 B，按 `pid` 排序，至少每秒一次全量。慢端保留最多一份未发送位置和 256 条有序控制消息。覆盖时补最新全量，控制积压超限或写超时断开。日志每分钟仅输出房间汇总，无公开 profiling 端点。

## 错误与故障定位

| 现象或代码 | 处理 |
| --- | --- |
| 探针存活但不就绪 | 核对两个源、核心可达性、系统 CA、登记 ID、密钥可读性和地图规则。日志仅记录归一化原因 |
| `NODE_AUTH`、`UNKNOWN_SERVER`、`INSTANCE_BUSY` | 核对机器配对和旧进程。保持排空，禁止抢占活跃实例 |
| `BAD_REQUEST`、`TOO_LARGE`、`BAD_MOVE` | 检查消息顺序、长度、脚底厘米、Z 偏移与代次。帧结构错误关 1002，过大 1009，持续违规 1008，内部故障 1011 |
| `AUTH_REQUIRED`、`TICKET_INVALID`、`DENIED` | 4401 或 4403，回到业务端确认登录和权限，重新领票 |
| `VERSION`、`MAP_MISMATCH` | 4409，核对发布摘要和协议。旧世界先排空，清空旧连接后换新 `bootId` |
| 4410 | 同主体较新授权胜出，旧连接停止重连 |
| `RATE_LIMIT` | 4429 或升级前 HTTP 429，检查频率、待认证并发和代理来源桶 |
| `FULL`、`DRAINING`、`UNAVAILABLE` | 4503，满员先发 `FULL`。保留已加载资源并返回线路选择。正常离开用 1000 |

网络中断由客户端按带抖动的 1、2、4 秒最多三次重新领票。认证、替换、版本与满员错误不循环重连。Go 不保存跨进程姿态，也不重试超时的消费请求。

## 部署、排空和升级

- 参照 [systemd 模板](deploy/campus-realtime@.service) 创建无登录权限的 `campus-rt` 用户，二进制放在 `/opt/campus-realtime/`，配置放在 `/etc/campus-realtime/<实例 ID>.env`。限制该用户访问业务目录。示例使用只读系统目录，服务名形如 `campus-realtime@north-01.service`。
- [Nginx 示例](deploy/nginx.conf) 放入 `http` 上下文，替换证书、域名、端口。公网只开放 WSS `/v1/ws`，保留原 Origin，空闲超时 90 秒。健康探针留给内部监控。核心 `/internal/rt/v1/` 仅在受控网络提供，公网业务网关禁止转发。
- 可在核心将线路标为维护，撤销维护后先核对世界再恢复。也可向 Go 发送 `SIGUSR1` 触发本进程单向排空，立即撤销就绪，后续心跳标记排空。当前玩家可继续到主动离开、撤权或停机。观察聚合在线数，排空后发 `SIGTERM` 或 `SIGINT`，停止升级、上报维护并关闭已升级连接，最长等待 10 秒。
- 替换二进制前保留旧版和匹配的配置。等待核心确认旧实例已过期或管理员明确撤销，再用同 ID 启动新版并检查两项探针。若需回滚，重复排空流程并恢复兼容版本。第二条线路必须另配 ID、密钥、监听地址和反代。

### 安装为系统服务

先完成上面的编译，创建 `campus-rt` 系统用户和组，将单线配置与密钥放在受限路径，确认服务用户可读。按模板使用 `%i` 选择线路，下面以 `north-01` 为例，配置文件为 `/etc/campus-realtime/north-01.env`。

```sh
sudo install -Dm755 campus-realtime /opt/campus-realtime/campus-realtime
sudo install -Dm644 deploy/campus-realtime@.service /etc/systemd/system/campus-realtime@.service
sudo systemctl daemon-reload
sudo systemctl enable --now campus-realtime@north-01.service
sudo systemctl status campus-realtime@north-01.service
curl -fsS http://127.0.0.1:8080/readyz
```

## 跨仓协作

服务改动先在本仓库提 PR，运行独立测试并合入 `main`。主项目再更新 `Server/realtime/` 的 Git 子模块指针，比对 `Review/campus-rt-v1.json` 与本仓库 `testdata/campus-rt-v1.json`，执行 `npm run test:joint` 并单独提交 PR。主站、账号和业务数据均保留在主项目。详见[主项目联调说明](https://github.com/aadsw/luohe-north-campus/blob/main/docs/testing.md#跨仓联调)。
