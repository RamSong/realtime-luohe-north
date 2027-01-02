# 云游校园 · 联机服务

[主项目](https://github.com/aadsw/luohe-north-campus) · [架构设计](#架构设计) · [快速开始](#快速开始) · [启动联机服务](#启动联机服务) · [运行与调试](#运行与调试) · [部署与升级](#部署与升级) · [验收记录](ACCEPTANCE.md)

`campus-realtime` 是漯河高中北校区「云游校园」的 Go 实时服务。每个进程承载一条线路，负责玩家入场、移动校验、附近人物可见性和校门同步。多条线路共用一个 Node.js 主核心，各自独立运行。

| 运行模型 | 通信协议 | 房间时钟 | 单线容量 | 状态存储 |
| --- | --- | --- | --- | --- |
| 单进程、单房间 | WebSocket · `campus.rt.v1` | 10 Hz | 默认 32 人，最多 64 人 | 进程内存 |

只需本仓库即可[构建和自测](#快速开始)。接入真实校园需要主项目的访问权限和已登记的线路。主项目通过 `Server/realtime/` Git 子模块固定经过联调的服务版本。

## 架构设计

### 系统边界

```mermaid
flowchart TB
    B["浏览器 · 大厅与三维场景"]
    N["Node.js 主核心"]
    S[("SQLite 与私有图片目录")]
    subgraph RT["独立联机线路"]
        A["Go 实例 A · 房间 A"]
        C["Go 实例 B · 房间 B"]
    end
    B -->|"HTTPS · 登录、留言、选线与领票"| N
    N -->|"读写业务数据"| S
    B <-->|"WSS · 选择 A 时"| A
    B <-->|"WSS · 选择 B 时"| C
    A -->|"内部 HTTPS · 世界、心跳与验票"| N
    C -->|"内部 HTTPS · 世界、心跳与验票"| N
```

- **主核心**管理账号、留言、照片和线路登记，签发一次性入场票，决定授权是否续期。即使所有线路都停机，主站仍可提供本地漫游和在线留言。
- **联机服务**只维护本线路的连接、租约、姿态、可见集合和门开度。线路之间不复制坐标，玩家换线时重新领票。进程重启后，旧房间状态随之释放。
- **浏览器**加载地图，完成精细碰撞检测、视角控制和远端人物插值。只有选中的线路接收移动数据。账号 Cookie 留在主站，Go 无需访问主站数据库、模型或用户图片。

### 入场与授权

```mermaid
sequenceDiagram
    participant B as 浏览器
    participant N as Node.js 主核心
    participant G as Go 联机服务
    G->>N: GET /internal/rt/v1/world
    N-->>G: mapId、边界、出生点和传送点
    G->>N: POST /internal/rt/v1/heartbeat
    N-->>G: 席位上限、维护状态、撤销列表
    G->>G: 房间应用心跳结果，进入就绪状态
    B->>N: GET /api/rt/servers
    N-->>B: 线路目录与地图版本
    Note over B: 选线并完成同版地图加载
    B->>N: POST /api/rt/tickets
    N-->>B: 线路地址与一次性票据
    B->>G: WebSocket /v1/ws，首帧 join
    G->>N: POST /internal/rt/v1/consume
    N-->>G: 授权、租约、昵称与出生点
    G->>G: 复核启动代次、资格与剩余席位
    alt 接纳成功
        G-->>B: welcome、可见人物信息、首份全量快照
        B->>G: MOVE、warp 或 resync
        G-->>B: 位置快照与控制消息
    else 席位已满
        G-->>B: FULL，关闭码 4503
    end
```

**领票不预留席位。** 票据有效期为 20 秒，绑定会话、线路和启动代次。Go 核对 `mapId` 后只消费一次票据，内部请求超时为 2 秒。消费结果不明时不重放原请求。房间按顺序处理接纳，因而多人竞争最后一席时只有一人能加入。

`serverId` 标识线路，`bootId` 标识本次启动，`mapId` 标识世界版本。主核心用 `subject` 和递增的 `grant` 区分同一账号的新旧授权。房间为每次接纳分配短编号 `pid`，仅在本线路内使用。

| 时间 | 行为 |
| --- | --- |
| 启动时及每 10 秒 | Go 向主核心发送心跳，携带本轮租约列表，处理续期、撤销和排空指令 |
| 最近一次有效心跳距今 20 秒 | Go 停止接纳新连接，`/readyz` 返回 503 |
| 主核心连续 25 秒未收到心跳 | 主站将线路标记为离线，停止为该线路发票 |
| 单个租约 30 秒未续期 | Go 关闭对应连接。已撤销的授权可在心跳处理时提前失效 |

### 并发与同步

主站保存账号、留言与图片。普通线路独立显示玩家。需要多条线路共享校园时，在参与的各节点设置 `SYNC_PLAYERS=true`，先升级支持 `POST /internal/rt/v1/presence` 的主核心和内部网关。各节点只上传本地房间已接受的姿态，主核心以租约、线路、启动代次和地图校验身份，返回其他参与线路的附近玩家。节点间无需直接连接。

- 有人时每 150 毫秒交换一次最新状态，单个请求在途，清空房间时补发空集合。`v`、`bootId`、`mapId` 与心跳相同，`leases` 和 `poses` 按序对应。每行姿态为 `[x,y,z,yaw,pitch,motion,rev]`，厘米坐标无需 Z 偏移。
- 回复 `v` 和 `people`，每人含 `subject`、`grant`、`name`、`pose`。主核心只保留最新快照，最多返回 64 人。接收方分配本地 PID，按楼层、距离、可见名额过滤。广播优先本地玩家，含本人最多 64 条。远端玩家不占本线席位，也不再转发。浏览器协议保持 `campus.rt.v1`。
- 断流时主核心与节点各自淘汰超过 1.5 秒的快照，保留本地时钟和移动校验。设置 `false` 即可恢复独立线路。联调使用 `node Review/joint.mjs --shared`。共享房间时应使总人数不超过 64，以确保所有近邻可见。用户名与位置只用于实时显示。

[房间主循环](internal/room/room.go)是玩家状态的唯一写入者。网络读写和核心请求在主循环之外完成。每 100 毫秒，房间先应用续期与撤销结果，移除失效连接，再处理入场、控制指令和移动，最后计算门开度、可见集合并广播。

| 设计 | 实现与取舍 |
| --- | --- |
| 移动校验 | 浏览器负责速度、跳跃和碰撞。节点核对姿态、边界、代次和飞行权限，按最新位置同步。走跑输入停止 500 毫秒后转为静止 |
| 附近人物 | 按三维距离筛选，60 米内进入、超过 68 米退出，减少边界抖动。已识别的不同室内楼层相互隔离 |
| 传送与纠正 | `reset` 递增位置代次 `rev`，保留已确认序号 `ack`，随后发送全量快照。旧代次的位置包会被丢弃 |
| 慢连接 | 每个连接保留最新一份待发位置批次，覆盖旧批次时改发全量。控制消息按序发送，待发上限 256 条，超限断开 |
| 容量 | 实际上限取本机与主核心配置的较小值。下调上限时保留在场玩家，席位释放后再接纳新人 |

### 通信协议

客户端以 `campus.rt.v1` 子协议连接 `/v1/ws`。服务核对唯一的 `Origin`，拒绝查询参数。升级后 5 秒内须发送 JSON 首帧 `join`，字段为 `t`、`v`、`ticket`、`mapId`。票据仅放在首帧。客户端收到包含本人的首份全量快照后再开始移动。

低频控制消息使用 JSON，高频姿态使用小端序二进制。下表的大小只计算应用层载荷。

| 方向 | 类型 | 布局 | 字节数 |
| --- | --- | --- | ---: |
| 上行 | `0x01` MOVE | 类型、`seq`、`rev`、姿态 | 15 |
| 下行 | `0x81` 变化批 / `0x82` 全量 | 类型、`tick`、`ack`、门开度、记录数，再接 N 条记录 | 9 + 15 × N |
| 下行记录 | 单个玩家 | `pid`、`rev`、姿态、楼层 | 15 |

姿态包含脚底坐标、水平角、俯仰角和动作。X 向东、Y 向上、Z 向南，米转厘米时四舍五入，恰好一半时远离零。仅在二进制编码时给 Z 加 20,000 厘米，解码后扣回。水平角一圈为 65,536 单位，俯仰角以弧度乘 64 量化。楼层 `0–3` 对应一至四楼，`254` 表示室外，`255` 表示过渡或空中。

`seq` 从 1 开始，按 16 位半区间规则处理回绕。客户端移动时每秒最多发送 10 帧，静止时每 2 秒发送一次位置用于测延迟。服务每秒至少发送一次全量快照，64 条记录共 969 字节。字段类型、边界和跨语言样本见[编解码器](internal/wire/binary.go)与[协议夹具](testdata/campus-rt-v1.json)。

## 快速开始

以下命令以 Linux 和 POSIX shell 为例。使用 [go.mod](go.mod) 指定的 Go 1.27.3 或兼容更新版。竞态检测还需 C 编译器。

```sh
git clone https://github.com/RamSong/realtime-luohe-north.git
cd realtime-luohe-north
export GOWORK=off
go mod download
go mod verify
go test -count=1 ./...
CGO_ENABLED=0 go build -buildvcs=false -trimpath -o campus-realtime ./cmd/rt
./campus-realtime --version
```

版本输出应包含 `campus.rt.v1`。已经通过主项目拉取子模块时，进入 `Server/realtime/`，从 `export GOWORK=off` 开始执行。

**没有主项目访问权限时**，下面的集成测试会启动回环模拟核心、真实 WebSocket 服务和测试客户端。测试自动创建临时身份与凭据，无需 `.env`，结束后关闭监听器。

```sh
go test -count=1 -v -run '^TestT0' ./internal/transport
```

## 启动联机服务

### 1. 登记线路

本机运行只需可执行文件和配套配置。端口可从 1–65535 中选择可用值，无需占用 80 或 443，也无需安装反向代理或系统服务。下文的 `4186`、`8080`、`8081` 仅为示例。

在主项目中按[节点配置说明](https://github.com/aadsw/luohe-north-campus/blob/main/docs/operations.md#增减联机线路)启用 `REALTIME_ENABLED=true`，配置 `REALTIME_NODES_FILE`。每条线路使用独立 ID、监听地址、对外 WebSocket 地址和机器密钥。真实服务启动后需要核心确认世界参数并接受心跳，单独运行程序无法提供已授权的多人房间。

本机联调可按下表配置第一条线路。主核心设置 `HOST=localhost`，浏览器从 `http://localhost:4186` 访问。WebSocket 可以与主站共用主机名。新版主站把会话限定在 `/api/`，联机仅在 `/v1/ws` 接受一次性票据，握手忽略 Cookie 与外部认证头。仅在同一信任边界内共用主机，Cookie 没有端口隔离。

| 主核心登记项 | Go 配置 | 本机示例 |
| --- | --- | --- |
| `id` | `SERVER_ID` | `north-01` |
| `url` | `LISTEN_ADDR` | 浏览器访问 `ws://127.0.0.1:8080/v1/ws`，Go 监听 `127.0.0.1:8080` |
| `keyFile` | `NODE_KEY_FILE` | 两端文件内容相同，各自使用本机路径 |
| `limit` | `MAX_PLAYERS` | `32` |

### 2. 配置并运行

在 Go 仓库根目录按 [`.env.example`](.env.example) 创建本服务专用的 `.env`。下面是上表对应的回环配置。请将密钥路径换为已分发的实际文件路径。

```dotenv
SERVER_ID=north-01
LISTEN_ADDR=127.0.0.1:8080
ALLOWED_ORIGIN=http://localhost:4186
CORE_ORIGIN=http://localhost:4186
NODE_KEY_FILE=/run/secrets/north-01
MAX_PLAYERS=32
LOG_LEVEL=info
```

```sh
./campus-realtime --env-file .env
```

| 变量 | 约束与默认值 |
| --- | --- |
| `SERVER_ID` | 必填，匹配 `^[a-z][a-z0-9-]{0,31}$`，与核心登记值相同 |
| `LISTEN_ADDR` | 默认 `127.0.0.1:8080`，使用 IP 或 `localhost` 加端口 |
| `ALLOWED_ORIGIN` | 必填，浏览器所在网站的完整源，逐字匹配，不含路径或末尾斜杠 |
| `CORE_ORIGIN` | 必填，主核心内部接口所在的源，不含 `/internal/rt/v1/`。验证系统 CA，拒绝重定向 |
| `NODE_KEY_FILE` | 必填，最多 4096 字节的普通文件，内容为至少 32 个随机字节的无填充 Base64URL 编码，可带末尾换行 |
| `MAX_PLAYERS` | `1–64`，默认 `32` |
| `SYNC_PLAYERS` | `true` 开启跨线附近玩家同步，默认 `false` |
| `LOG_LEVEL` | `debug`、`info`、`warn` 或 `error`，默认 `info` |

配置优先级为进程变量、配置文件、默认值。省略 `--env-file` 时只尝试读取当前工作目录的 `.env`。显式指定的文件必须存在。文件按行解析 `KEY=value`，支持整行注释，拒绝未知或重复键，不展开 shell 变量。相对路径从工作目录解析。浏览器的 `ALLOWED_ORIGIN` 支持 HTTP 和 HTTPS，例如 `http://192.0.2.7:7321`。在可信网络中可用 `ws://192.0.2.8:9127/v1/ws`，允许同主机不同端口。HTTPS 网页搭配 WSS。内部 `CORE_ORIGIN` 用于传递机器凭据，同机可填 `http://127.0.0.1:7321`，异机使用 HTTPS。

### 3. 确认就绪

在另一终端执行以下命令。两个探针都使用 `GET`，响应体为空，观察 HTTP 状态码。

```sh
curl -sS -o /dev/null -w 'healthz %{http_code}\n' http://127.0.0.1:8080/healthz
curl -sS -o /dev/null -w 'readyz  %{http_code}\n' http://127.0.0.1:8080/readyz
```

`healthz 200` 表示 HTTP 监听器可用。`readyz 200` 表示房间已应用有效心跳、世界可用且未排空。**满员时就绪探针仍可返回 200**，请同时检查主站线路列表。首次启动时，核心可能比房间早一个时钟周期显示在线。

如将主站改到 `http://localhost:7321`、Go 监听改到 `127.0.0.1:9127`，则本机直连时把 `ALLOWED_ORIGIN` 和 `CORE_ORIGIN` 都改为 `http://localhost:7321`，主核心登记的线路地址改为 `ws://127.0.0.1:9127/v1/ws`，探针同步改到 `9127`。公网入口与进程监听端口可以不同，浏览器使用对外的 WSS 地址。增加线路时另配 ID、密钥、地址和进程。

## 运行与调试

### 按故障阶段定位

默认日志写入标准错误流。先找 `starting` 和 `heartbeat accepted`，再检查 `control plane unavailable` 的 `code`。每分钟的 `room` 日志包含在线数，以及累计时钟次数、发送字节、拒绝、纠正和被覆盖的位置批次数。

| 现象 | 检查与处理 |
| --- | --- |
| 启动即退出 | 检查工作目录、配置键、监听地址占用和服务用户对密钥文件的读取权限 |
| `/healthz` 为 200，`/readyz` 持续为 503 | 检查核心内网路由、证书信任、世界版本与排空状态。`NODE_AUTH` 或 `UNKNOWN_SERVER` 需核对登记 ID 与配对密钥 |
| `INSTANCE_BUSY` | 同一 ID 的旧进程仍在续期。先确认旧进程已退出，等待核心判定旧实例失效 |
| 握手返回 403、429 或 503 | 依次核对原始 `Origin`、代理限流和节点就绪状态。确认反代保留 `Upgrade` 与 `Sec-WebSocket-Protocol` |
| 关闭码 `4401` / `4403` / `4410` | 票据或授权失效、权限被拒或同账号被替换。回到主站核对会话，禁止复用旧票 |
| `4409` / `MAP_MISMATCH` | 比对客户端与核心发布版本、`mapId` 和子协议，排空旧线路后再切换版本 |
| `4429` / `4503` | 根据控制消息区分限流、满员、维护或上游不可用。满员时改选线路 |
| 人物反复回弹或消失 | 检查脚底厘米坐标、Z 偏移、`rev`、楼层和可见半径。对照 `corrections` 与 `dropped` 的增量区分移动纠正和发送积压 |

浏览器可在开发者工具的网络面板检查 `/v1/ws` 的 `101` 响应、`welcome`、`add` 和首份 `0x82` 快照。连接每 15 秒发送 Ping，45 秒未收到 Pong 会关闭。不要将首帧、凭据、租约、Cookie 或未脱敏的网络记录粘贴到日志和工单。

### 连接限制

| 环节 | 默认行为 |
| --- | --- |
| 握手 | 每个 TCP 来源每秒 16 次，突发 32 次。反代后的连接共享代理地址，入口代理应按来访地址另做限频 |
| 认证 | 每个进程最多 16 条待认证连接、8 次并发验票。内部 HTTP 响应体上限 16 KiB |
| 消息 | 客户端帧上限 512 B，服务端文本帧上限 1024 B。移动帧可集中到达 32 帧，持续超过每秒 40 帧时只放慢该连接读取，每个房间时钟只取最新位置。`warp` 和 `resync` 分别每秒最多一次 |
| 断流 | 单次写入超时 2 秒。主项目客户端对可恢复的断线按约 1、2、4 秒加随机抖动重连，每次重新领票 |

### 单仓验证

```sh
go vet ./...
go test -race -count=1 ./...
go test -run '^$' -bench . -benchmem ./internal/wire ./internal/room
go test -run '^$' -fuzz=FuzzDecode -fuzztime=15s ./internal/wire
CAMPUS_LOAD=1 go test -v -count=1 -run '^TestCapacity$' ./internal/room
CAMPUS_LOAD=1 go test -v -count=1 -run '^TestLoopbackLoad$' ./internal/transport
```

`TestCapacity` 使用模拟时钟测量房间计算，`TestLoopbackLoad` 使用真实回环 WebSocket 连接。两者的环境和结果分别记录在[验收记录](ACCEPTANCE.md)。持续集成入口见 [GitHub Actions](.github/workflows/go.yml)。

### 主项目联调

在已安装 Node.js 24.14+ 和 Chromium 的**主项目根目录**执行。首次使用前参照[浏览器准备](https://github.com/aadsw/luohe-north-campus/blob/main/docs/testing.md#浏览器准备)设置 `CHROME`，无 GPU 环境可额外设置 `QA_SOFTWARE=1`。

```sh
git submodule update --init -- Server/realtime
npm ci
npm run build
cmp Review/campus-rt-v1.json Server/realtime/testdata/campus-rt-v1.json
CGO_ENABLED=0 go -C Server/realtime build -buildvcs=false -trimpath -o campus-realtime ./cmd/rt
export REALTIME_BIN="$PWD/Server/realtime/campus-realtime"
npm run test:joint
QA_TOUCH=1 node Review/joint.mjs --scene
```

[联合测试](https://github.com/aadsw/luohe-north-campus/blob/main/docs/testing.md#跨仓联调)自动创建临时核心、两条线路和隔离浏览器会话。只排查协议时运行 `node Review/joint.mjs`，只排查三维场景时运行 `node Review/joint.mjs --scene`。触屏模拟和真机验收分开记录。

## 部署与升级

可直接运行 `./campus-realtime --env-file /path/to/line.env`，也可交给容器、进程管理器或系统服务。以下按运行环境选择，公网使用的 WSS 和内部 HTTPS 由可控的 TLS 入口提供。
### 公网入口与可选反向代理

线路可使用独立的 WSS 主机，例如 `wss://rt.example.org:9443/v1/ws`。可使用现有网关或托管平台，也可参考 [Nginx 模板](deploy/nginx.conf) 自建入口，按需修改监听端口、证书和上游。只公开 `/v1/ws`，保留 `Origin` 并移除 Cookie 和外来认证头。探针仅供内部访问。异机部署时由主核心主机上的受限 HTTPS 入口转发 `/internal/rt/v1/` 至回环地址，保留 `Authorization` 和 `X-Campus-Node`，不附加浏览器请求头或 `X-Real-IP`。

### 可选的 systemd 示例

仅在选用 systemd 时，按 [systemd 模板](deploy/campus-realtime@.service) 创建 `campus-rt` 用户与组，将实例配置放在 `/etc/campus-realtime/north-01.env`。密钥文件使用服务用户独占的 `0400` 或受限组的 `0440` 权限。首次安装后核对探针与线路目录。

```sh
sudo install -Dm755 campus-realtime /opt/campus-realtime/campus-realtime
sudo install -Dm644 deploy/campus-realtime@.service /etc/systemd/system/campus-realtime@.service
sudo systemctl daemon-reload
sudo systemctl enable --now campus-realtime@north-01.service
sudo journalctl -u campus-realtime@north-01.service -n 30 --no-pager
```

### 排空与回退

保留旧程序和配套配置。向目标实例发送 `SIGUSR1` 开始单向排空，确认 `/readyz` 转为 503，等待在线人数归零后再停机。`SIGTERM` 或 `SIGINT` 触发关闭流程。替换程序和配置后重新启动，等待旧实例过期并确认新实例就绪。回退时按同样顺序恢复兼容版本。

直接运行时可用 `kill -USR1 <进程号>`。使用 systemd 时可执行以下命令。

```sh
sudo systemctl kill --kill-whom=main --signal=SIGUSR1 campus-realtime@north-01.service
```

## 源码导航

| 模块 | 调试入口 |
| --- | --- |
| [cmd/rt](cmd/rt/main.go) · [config](internal/config/config.go) | 启动参数、配置加载、监听器、日志与系统信号 |
| [core](internal/core/core.go) · [room/control.go](internal/room/control.go) | 内部 HTTP 请求、世界校验、心跳、退避与租约 |
| [transport](internal/transport/server.go) | WebSocket 升级、读写、限流、保活和关闭码 |
| [room](internal/room/room.go) · [motion](internal/room/motion.go) · [peer](internal/room/peer.go) | 房间时钟、移动约束、可见性和有界收发队列 |
| [wire](internal/wire/) · [testdata](testdata/) | 二进制与 JSON 编解码、跨语言测试向量 |
| [testkit](internal/testkit/mock.go) | 仅供测试使用的模拟核心和合成数据 |

修改协议时同步更新两仓夹具。先在本仓库完成测试并合并 PR，再由主项目更新子模块指针、执行联调并单独合并。部署时按主项目固定的提交构建，避免不同线路使用不兼容的协议或地图规则。
