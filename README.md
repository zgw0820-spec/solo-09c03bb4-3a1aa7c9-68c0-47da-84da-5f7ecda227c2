# Modbus TCP 合读网关（FastAPI 试验入口 + 本地 PLC 从站 + 可选 Modbus RTU 上游）

厂务趋势图与控制台共用一台 PLC。本项目用 Python 实现一个 Modbus TCP 网关：

- **只转发功能码 03（读保持寄存器）和 06（写单寄存器）**；其他功能码在网关直接回异常 `01`，不上游。
- **可选 Modbus RTU 串口上游**：把只有串口的老仪表经 RTU 接入厂务控制台。串口设备路径、波特率/数据位/校验/停止位、最晚应答时限均可配；按 **Unit ID 逐笔单站转发 FC03/FC06**，遵守 RTU 帧间静默 t3.5，TCP 回包沿用客户端原事务号。
- **短窗合读**：同一合读窗口（默认 20 ms）内，地址**重叠或相邻**的 FC03 请求合并为一次（或若干次）上游读；单次上游读最多 **125** 个保持寄存器；各客户端仍收到**各自区间的数据和自己的原始事务号（TID）**。
- **接单顺序即派发顺序，写是屏障**：按网关接单（字节到达）顺序编号；先到的读必须全部完成（含拆读重试）后才发写；写应答回来后才派发更晚到达的读。上游严格串行（同一时刻一个在飞事务），所以从站实收顺序可被完整核对。
- **非法地址自动拆读**：合读块收到异常码 `02`（非法数据地址）时，在后续写入之前把该组拆成各原始读请求逐个重发；能单读成功的请求照常取数，确实非法的请求把 `02` 回给对应客户端。
- **RTU 应答分片与超时纪律**：串口应答可能分几次读到，按 t1.5 字符间隔收齐后校验 CRC，并核对站号、功能码、FC03 读字数与 FC06 写回显；从请求发完起计时，从站每笔最多回一帧，须在配置的**最晚应答时限**内发完，否则回 Modbus 网关异常 `0x0B`，迟到的整帧/残帧在 purge 窗内排空，**绝不串到下一笔**。
- **Docker Compose 一键起网关 + 从站**（TCP 栈或 RTU 伪终端栈）；FastAPI 提供试发并发/流水线读写、查看网关事件与**从站实收顺序**的接口，自带 `/docs`。

## 目录结构

```
app/
  modbus.py    # MBAP/PDU 编解码、FC03/06、异步 Modbus TCP 客户端(标准库)
  rtu.py       # RTU CRC16/帧、termios 串口封装、t3.5/t1.5 时序、RtuUpstream 上游
  rtu_slave.py # 伪终端 RTU 从站: 分片应答/单笔迟到注入、实收日志、管理 HTTP
  pty_hub.py   # 容器内虚拟串口线: 两个 AF_UNIX socket 双向透传(模拟串口线)
  gateway.py   # 下游 Modbus 服务端、接单队列、短窗合读调度器、写屏障、拆读恢复、事件日志、TCP/RTU 上游组装
  slave.py     # 本地 TCP 从站: 65536 寄存器、可配非法区间、实收顺序日志、管理 HTTP
  trial.py     # FastAPI 试发客户端: pipelined(保序) / concurrent(多连接并发)、演示脚本
  api.py       # FastAPI 入口: 生命周期内启动网关, /trial/* 与 /slave/* 代理
scripts/
  selftest.py  # 端到端自测(inproc 73 项断言含 23 项 RTU / http 黑盒 16 项)
  check.sh     # 编译 + inproc 自测一键核对
docs/          # 实测日志与 demo 痕迹存档
Dockerfile
docker-compose.yml
requirements.txt
DELIVERY.md    # 交付报告: 实现内容 / 实测结果 / 未完成项
```

核心 Modbus 协议（TCP 与 RTU）与网关/从站只用 Python 标准库；FastAPI/uvicorn 仅用于试验入口。

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 等两个容器 healthy(约几秒)
docker compose ps
```

端口（见 `docker-compose.yml`，均可在环境变量中调整）：

| 端口 | 服务 | 说明 |
| --- | --- | --- |
| `8000` | gateway | FastAPI 试验/核对入口（`/docs` 交互文档） |
| `5020` | gateway | 网关 Modbus TCP（客户端连这里，只收 03/06） |
| `8081` | slave | 从站管理 HTTP：`/order` 实收顺序、`/state`、配置 |
| `1502` | slave | 从站原生 Modbus（便于用外部客户端直连对照） |

一键演示（合读 → 非法拆读 → 写屏障 → 写后读）：

```bash
curl -s -X POST http://127.0.0.1:8000/trial/demo \
  -H 'Content-Type: application/json' -d '{}' | python3 -m json.tool
```

查看从站实收顺序：

```bash
curl -s http://127.0.0.1:8000/slave/order | python3 -m json.tool
curl -s http://127.0.0.1:8081/order | python3 -m json.tool   # 直连从站管理口
```

查看网关派发/合读/拆读事件：

```bash
curl -s 'http://127.0.0.1:8000/gateway/events' | python3 -m json.tool
```

用任意 Modbus 客户端连 `127.0.0.1:5020` 即可：例如 `pymodbus` 客户端发 FC03/FC06，响应 TID 与请求一致。

## 接入只有串口的老仪表（Modbus RTU 上游）

网关上游在 TCP 与 RTU 之间二选一，由 `UPSTREAM_MODE` 切换（默认 `tcp`）。RTU 模式下网关把下游
Modbus TCP 的 FC03/FC06 按 **Unit ID 逐笔**封成 RTU 帧发往串口，再把 RTU 应答解回 TCP，
**响应沿用客户端原始 TID**。

### RTU 时序与校验语义（`app/rtu.py`）

| 约定 | 实现 |
| --- | --- |
| 帧间静默 t3.5 | 每笔发送前保证距上一次总线活动至少 3.5 字符时间（>19200 波特率按规范固定 1.75ms） |
| 帧内定界 t1.5 | 应答可能分几次读到；超过 1.5 字符时间无新字节即判定一帧结束（>19200 固定 0.75ms） |
| 收齐后校验 | CRC16（多项式 0xA001）→ 站号 → 功能码 → FC03 字节数（=读字数×2）/ FC06 地址与值写回显，任一不符判废并继续等 |
| 最晚应答时限 | **从请求帧发完起计时**（`RTU_RESPONSE_DEADLINE_MS`，默认 1000ms）；从站每笔最多回一帧，到时未收齐有效应答 → 网关回异常 `0x0B` |
| 迟到不串帧 | 超时后在 `RTU_PURGE_MS` 窗内排空迟到的整帧/残帧并记 `rtu_purge_late` 事件，下一笔事务开头发送前再 drain 一次 |
| 逐站转发 | 调度严格串行、一把总线锁；RTU 帧的站号即下游请求的 Unit ID，他站无应答自然走 0x0B |

合读收到 `0x02` 时的拆读、写屏障语义在 RTU 链路上与 TCP 完全一致（同一套调度器）。

### Docker Compose 起 RTU 栈（伪终端老仪表）

容器内没有物理串口，`pty_hub` 用一对共享卷上的 AF_UNIX socket 模拟一根全双工串口线，
RTU 从站与网关各连一端：

```bash
docker compose --profile rtu up --build
# 三个服务: rtu-ptymaster(虚拟串口线) / rtu-slave(站号1 的 RTU 老仪表) / gateway-rtu
```

| 端口 | 服务 | 说明 |
| --- | --- | --- |
| `8000` | gateway-rtu | FastAPI 试验/核对入口（`/docs`） |
| `5020` | gateway-rtu | 网关 Modbus TCP（下游客户端连这里） |
| `8082` | rtu-slave | RTU 从站管理 HTTP：`/order`、`/rtu/config`、`/rtu/late`、`/rtu/fragment` |

RTU 从站默认把应答切成每 3 字节一段、段间 5ms（>9600 的 t1.5≈1.6ms），用来验证分片收齐。
制造"首笔超时、应答迟到、次笔正常"的场景：

```bash
# 让从站下一笔读 addr=70 的应答延迟 600ms（网关 deadline 默认 1000ms，演示时可调小）
curl -s -X POST http://127.0.0.1:8082/rtu/late \
  -H 'Content-Type: application/json' -d '{"fc":3,"addr":70,"delay_ms":1500}'
# 第一笔: 最晚应答时限内无有效应答 -> 0x0B; 迟到帧被 purge
curl -s -X POST http://127.0.0.1:8000/trial/read -H 'Content-Type: application/json' -d '{"addr":70,"qty":1}'
# 第二笔: 仍取到自己地址的值, 不被迟到帧污染
curl -s -X POST http://127.0.0.1:8000/trial/read -H 'Content-Type: application/json' -d '{"addr":71,"qty":1}'
```

### 接真实串口硬件

不用 `pty_hub`/`rtu-slave`，把网关的 `RTU_SERIAL` 指到真实设备并透传设备节点即可：

```yaml
gateway:
  environment:
    UPSTREAM_MODE: "rtu"
    RTU_SERIAL: "/dev/ttyUSB0"      # 也支持 unix:///path.sock 形式
    RTU_BAUD: "9600"
    RTU_DATA_BITS: "8"
    RTU_PARITY: "N"                 # N/E/O
    RTU_STOP_BITS: "1"
    RTU_RESPONSE_DEADLINE_MS: "1000"
    RTU_PURGE_MS: "300"
  devices:
    - "/dev/ttyUSB0:/dev/ttyUSB0"
```

### 本地直接运行 RTU 栈（无 Docker）

```bash
# 终端 1: 虚拟串口线(两个 unix socket)
PTY_GATEWAY_SOCK=/tmp/rtu/gw.sock PTY_SLAVE_SOCK=/tmp/rtu/sl.sock python -m app.pty_hub
# 终端 2: RTU 从站(管理 HTTP 18082)
RTU_SLAVE_SERIAL=unix:///tmp/rtu/sl.sock SLAVE_ADMIN_PORT=18082 python -m app.rtu_slave
# 终端 3: RTU 网关 + FastAPI
UPSTREAM_MODE=rtu RTU_SERIAL=unix:///tmp/rtu/gw.sock \
  RTU_RESPONSE_DEADLINE_MS=400 GATEWAY_LISTEN_PORT=15021 TRIAL_GATEWAY_PORT=15021 \
  SLAVE_ADMIN_URL=http://127.0.0.1:18082 \
  uvicorn app.api:app --host 127.0.0.1 --port 18000
```

## 本地直接运行（无 Docker 时）

需要 Python 3.11+；FastAPI 仅 API 进程需要：

```bash
pip install -r requirements.txt

# 终端 1: 本地从站(Modbus 15050 + 管理 HTTP 18081, 高位端口避免特权端口)
SLAVE_MODBUS_PORT=15050 SLAVE_ADMIN_PORT=18081 \
  SLAVE_ADMIN_HOST=127.0.0.1 SLAVE_MODBUS_HOST=127.0.0.1 \
  python -m app.slave

# 终端 2: FastAPI + 网关(API 18000, 网关 Modbus 15020)
SLAVE_HOST=127.0.0.1 SLAVE_MODBUS_PORT=15050 \
  SLAVE_ADMIN_URL=http://127.0.0.1:18081 \
  GATEWAY_LISTEN_HOST=127.0.0.1 GATEWAY_LISTEN_PORT=15020 \
  TRIAL_GATEWAY_PORT=15020 \
  uvicorn app.api:app --host 127.0.0.1 --port 18000

# 黑盒自测
python scripts/selftest.py http http://127.0.0.1:18000 127.0.0.1:15020
```

进程内自测（自动拉起从站+网关，不需要任何第三方依赖）：

```bash
bash scripts/check.sh
# 或: python scripts/selftest.py inproc
```

## FastAPI 接口

| 方法与路径 | 作用 |
| --- | --- |
| `GET /health` | 配置自检（监听端口、上游、窗口、转发 FC） |
| `POST /trial/demo` | 重置从站地图后运行固定脚本，返回各请求结果 + 网关事件 + 从站顺序 + 自动核对项 |
| `POST /trial/run` | 自定义 `operations`（`read`/`write` 列表），`mode=pipelined`（单连接按序流水线，接单顺序严格等于列表顺序）或 `concurrent`（每操作一连接并发） |
| `POST /trial/burst` | 生成重叠/相邻读链 + 屏障写的突发场景（默认地址段 100+，避开默认非法区） |
| `POST /trial/read` / `POST /trial/write` | 单个试发 |
| `GET /gateway/events?after=<id>` | 网关事件流（accept/read_batch/coalesced_*/split_*/dispatch_write/reply_*） |
| `GET /slave/order`、`POST /slave/order/clear` | 代理从站实收顺序日志/清空 |
| `GET /slave/state` | 代理从站寄存器与非法区间 |
| `POST /slave/admin/illegal` | 设置非法区间 `{"ranges":[[12,15]]}` |
| `POST /slave/admin/registers` | 写初始寄存器 `{"registers":{"7":4660}}` |
| `POST /slave/admin/reset` | 恢复演示地图（值=addr+1，非法 12–15）并清空顺序 |

`/trial/run` 示例：

```bash
curl -s -X POST http://127.0.0.1:8000/trial/run -H 'Content-Type: application/json' -d '{
  "mode": "pipelined",
  "operations": [
    {"op": "read",  "addr": 0,  "qty": 8, "label": "趋势图"},
    {"op": "read",  "addr": 8,  "qty": 4, "label": "控制台相邻"},
    {"op": "write", "addr": 100,"value": 4660, "label": "控制台设定"}
  ]
}'
```

## 语义与实现要点

1. **接单编号**：每个下游连接的读循环按帧到达顺序入队，`GatewayServer._admit` 分配单调 `seq` 并写 `accept` 事件。
2. **合读窗口**：调度协程取到第一个读请求后等待 `COALESCE_WINDOW_MS`；窗内连续读收集为一批，窗内若出现写则立即作为**屏障**关窗。窗口到期或遇到屏障即派发。
3. **合并规划**（`plan_read_components`）：同 Unit 内按地址排序，区间重叠或相邻（`next_start <= cur_end`，整数寄存器无空洞）归为一个连续段；段跨度按 125 切块；成员保持接单顺序。
4. **回送**：合读成功后用地址→值缓冲为每个成员切出自己的区间，在其所属连接上以**客户端原始 TID** 回 FC03 响应；写以原始 TID 回 FC06 回显。
5. **拆读恢复**：任一合读块回 `02` → 发 `coalesce_illegal_address_split` 事件 → 按接单顺序对组内每个原始读单独发上游；成功回数据，`02` 回异常；该流程在屏障写派发之前全部完成。
6. **顺序可核对**：上游客户端串行且每事务等待应答，从站日志的 `n` 即实收顺序；自测会把网关事件重建的上游调用序列与从站 `/order` 逐条比对，并按 accept `seq` 校验写屏障不变量。
7. **容错**：上游传输错误重连重试一次；仍失败回网关异常 `0x0B`（目标无响应）；下游断连不影响已接单请求的上游派发与顺序。

## 环境变量

### 网关通用

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `GATEWAY_LISTEN_HOST/PORT` | `0.0.0.0` / `5020` | 网关 Modbus 监听 |
| `UPSTREAM_MODE` | `tcp` | 上游模式：`tcp`（Modbus TCP 从站）或 `rtu`（串口老仪表） |
| `SLAVE_HOST` / `SLAVE_MODBUS_PORT` | `slave` / `502`（compose） | TCP 上游从站（仅 `tcp` 模式） |
| `SLAVE_ADMIN_URL` | `http://slave:8081` | FastAPI 代理从站管理口（RTU 栈指向 rtu-slave 的 8082） |
| `COALESCE_WINDOW_MS` | `20` | 合读短窗毫秒；设 `0` 关闭批等待（仅已排队帧可能合并） |
| `TRIAL_GATEWAY_HOST/PORT` | `127.0.0.1` / `5020` | `/trial/*` 回连网关的地址 |
| `API_HOST/API_PORT` | `0.0.0.0` / `8000` | FastAPI 监听 |

### RTU 上游（仅 `UPSTREAM_MODE=rtu`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `RTU_SERIAL` | `unix:///dev/rtu/gateway.sock` | 串口设备路径（真实硬件如 `/dev/ttyUSB0`）或 `unix://` 虚拟串口 |
| `RTU_BAUD` | `9600` | 波特率（50..230400 常用档） |
| `RTU_DATA_BITS` / `RTU_PARITY` / `RTU_STOP_BITS` | `8` / `N` / `1` | 帧格式（校验 N/E/O，停止位 1/1.5/2） |
| `RTU_RESPONSE_DEADLINE_MS` | `1000` | 最晚应答时限（从请求发完起计时），超时回 `0x0B` |
| `RTU_PURGE_MS` | `300` | 超时后排空迟到帧的窗口；`0` 关闭 purge |
| `RTU_T35_MS` / `RTU_T15_MS` | `0`（按波特率自动算） | 强制覆盖帧间静默/帧内定界时间，测试用 |

### RTU 从站（`app.rtu_slave`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `RTU_SLAVE_SERIAL` | `unix:///dev/rtu/slave.sock` | 从站串口（或 unix socket） |
| `RTU_SLAVE_STATION` | `1` | 本机站号；他站帧静默丢弃并计数 |
| `RTU_SLAVE_FRAGMENT_BYTES` | `3` | 每片应答字节数（模拟串口分片） |
| `RTU_SLAVE_FRAGMENT_GAP_MS` | `0`（=2×t1.5 自动） | 分片间隔 |
| `SLAVE_ILLEGAL_RANGES` / `SLAVE_INIT_REGISTERS` | `12-15` / 空 | 与 TCP 从站相同的地图配置 |

## 自测

```bash
bash scripts/check.sh                 # 编译 + 73 项进程内断言(50 TCP + 23 RTU)
python scripts/selftest.py http      # 对已启动 TCP 栈的 16 项黑盒断言
```

RTU 的 23 项 inproc 断言（R0–R6）用两对 PTY + 子进程中继构成虚拟串口线，覆盖：分片应答收齐与
CRC/站号/字数/回显校验、FC06 写回显、他站 Unit 超时 0x0B、**同站两地址首笔超时+迟到次笔取数**、
合读 02 拆读与写屏障、t3.5 帧间静默。另有真实多进程（pty_hub + rtu_slave + uvicorn 网关，
全走 unix socket）端到端脚本验证 FastAPI 试发与上述超时场景。

存档的实测输出见 `docs/selftest-inproc.log`、`docs/selftest-http.log`、
`docs/trial-demo.json`、`docs/slave-order.json`；结论与限制见 `DELIVERY.md`。
