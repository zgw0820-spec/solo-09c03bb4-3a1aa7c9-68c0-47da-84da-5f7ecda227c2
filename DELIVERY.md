# 交付报告：Modbus TCP 合读网关 + 可选 Modbus RTU 上游 + 本地从站 + FastAPI 试验入口

日期：2026-12-08　工作目录：`/workspace`　分支：`main`

本次在既有「Modbus TCP 合读网关」基础上，新增**可选 Modbus RTU 串口上游**，把只有串口的老仪表
接入厂务控制台；原有 TCP 上游、合读/拆读/写屏障语义与全部接口保持兼容。

---

## 一、需求对照与实现内容

### 1. 本次 RTU 需求逐条落实

| 需求 | 实现位置 | 落实方式 |
| --- | --- | --- |
| 给 Modbus TCP 网关加**可选** RTU 上游，设备路径与波特率可配 | `app/gateway.py` `GatewayServer.build_from_env`；`app/rtu.py` `SerialConfig/open_serial_fd` | `UPSTREAM_MODE=rtu` 切换；`RTU_SERIAL`（真实 `/dev/ttyUSB0` 或 `unix://` 虚拟串口）、`RTU_BAUD`、数据位/校验/停止位、最晚应答时限、purge 窗、t3.5/t1.5 全部环境变量可配；默认仍是 TCP 上游 |
| 按 **Unit ID 逐笔转发单站 FC03/FC06** | `RtuUpstream.read_holding_registers/write_single_register`；网关调度器 | 下游请求的 Unit ID 即 RTU 帧站号；单派发协程 + 总线锁，同一时刻只一笔在飞，天然逐站串行；只转发 03/06，其余在网关回 `01` |
| 遵守 **RTU 帧间静默** | `RtuUpstream._call`、`t35_seconds` | 每笔发送前保证距上次总线活动 ≥ t3.5（3.5 字符时间；>19200 按规范固定 1.75ms），自测 R6 实测相邻事务发送间隔不小于 t3.5 |
| **TCP 回包沿用原事务号** | 网关 `send_response`（RTU 与 TCP 共用回送路径） | RTU 上游不使用 TCP TID；下游响应始终用客户端原始 TID，inproc R1/R2 用自定义 TID `0xA001/0xA002` 实测原样回带 |
| 串口应答**分几次读到**，收齐后校验 CRC | `RtuUpstream._recv_valid_frame`、`_read_some`、`crc16` | 用事件循环 `add_reader` 做精确就绪通知，按 t1.5 字符间隔判定帧结束，跨多次读累积；收齐后校验 CRC16（0xA001），再核对站号、功能码、FC03 字节数（=读字数×2）、FC06 地址/值写回显；从站测试以每 3 字节一片、片间 5ms 发送，R1 实测分片下正确收齐 |
| 合读收到 **0x02 仍须拆读，拆读完成后才可派发排队的写** | 复用 `CoalescingScheduler._handle_component/_split_retry`（与上游介质无关） | RTU 链路实测：合读 `[0,16)` 命中非法区回 02 → 按接单顺序拆读 `0/8、8/4、12/4` → 全部结束后才发屏障 FC06（inproc R5 与多进程 e2e 均断言通过） |
| 从**请求发完起计时**，每笔最多回一帧，须在最晚应答时限内发完 | `RtuUpstream._call`（`sent_at` 取在 flush 之后）、`_recv_valid_frame` deadline | deadline = 发完时刻 + `RTU_RESPONSE_DEADLINE_MS`；到时未收齐**有效**应答抛 `RtuTimeout`，网关回 Modbus 网关异常 **`0x0B`**；从站侧一笔请求只产生一帧应答 |
| 较短时限到点未收齐 → 回 **0x0B**；迟到整帧/残帧**不得串到下一笔** | `RtuUpstream._purge_late`、`_drain_input`；网关通用异常分支回 0x0B | 超时后在 `RTU_PURGE_MS` 窗内排空迟到字节并记 `rtu_purge_late`；下一笔发送前再 drain。实测同站 addr70（迟到 600ms，deadline 400ms）回 0x0B，其迟到帧被 purge，随后 addr71 仍读到自己的值 `0x2222`（inproc R4 + 多进程 e2e） |
| **Docker Compose** 启动网关和伪终端从站 | `docker-compose.yml`（profile=rtu）、`app/pty_hub.py`、`app/rtu_slave.py` | `docker compose --profile rtu up --build` 起三服务：`rtu-ptymaster`（共享卷上两个 AF_UNIX socket 双向透传，等效一根串口线）、`rtu-slave`（站号 1 的 RTU 老仪表，管理口 8082）、`gateway-rtu`；真实硬件把 `RTU_SERIAL` 指向 `/dev/ttyUSB0` 并 `devices` 透传即可 |
| FastAPI 能试发正常读写 | `app/api.py` `/trial/read`、`/trial/write` | 多进程 e2e 实测经 RTU 上游读 4 字、写寄存器并在从站落地 |
| FastAPI 能先后从同站两个不同地址各读一个字，看到首笔超时迟到、次笔取自己的值 | e2e 第 6 步 + `/rtu/late` 管理接口 | 武装从站对 addr70 延迟应答后，第一笔收 `0x0B`、第二笔 addr71 取到 `888`；从站 `/order` 显示两笔请求均到达且首笔为迟到应答 |

### 2. 新增/改动文件

```
app/rtu.py       (新增) RTU CRC16/帧编解码、termios 原始串口封装、t3.5/t1.5 字符时间、
                        RtuUpstream(分片累积接收、CRC/站号/功能码/字数/回显校验、deadline、purge)
app/rtu_slave.py (新增) 伪终端 RTU 从站: 复用 SlaveState, t3.5 定界、CRC 校验、他站静默、
                        可配分片应答与单笔迟到注入, 扩展管理 HTTP(/rtu/config /rtu/late /rtu/fragment)
app/pty_hub.py   (新增) 容器虚拟串口线: 两个 AF_UNIX socket 双向透传(解决 PTY 设备节点无法跨容器共享)
app/gateway.py   (改动) GatewayServer 改为接收上游对象, 新增 build_from_env 按 UPSTREAM_MODE 组装
                        TCP 或 RtuUpstream; RTU 串口事件并入网关事件流
app/api.py       (改动) 生命周期改用 build_from_env; /health 暴露 upstream_mode 与 RTU 配置
app/slave.py     (未改业务, 被 RTU 从站复用 SlaveState 与管理基类)
docker-compose.yml (改动) 新增 profile=rtu 的 rtu-ptymaster/rtu-slave/gateway-rtu 三服务与 rtu_dev 卷
Dockerfile       (改动) 暴露 8082
scripts/selftest.py (改动) inproc 新增 R0–R6 共 23 项 RTU 断言; 原 TCP 用例适配新构造器
docs/selftest-rtu-e2e.log (新增) 真实多进程 RTU 端到端 15 项断言存档
```

RTU/TCP 协议层与全部网关/从站逻辑仅用 Python 标准库（`termios`、`pty`、`socket`、`asyncio`），
第三方依赖仍只有 FastAPI/uvicorn。

### 3. 关键设计取舍

- **PTY 跨容器问题**：PTY slave 是 `/proc/self/fd/N` 形式的进程私有 fd，无法经共享卷在容器间共享。
  因此 `pty_hub` 改为在共享卷上提供两个 **AF_UNIX 字节流 socket**（socket inode 属于文件系统，
  可被多容器 connect），网关与从站各连一端，拿到可靠全双工字节流，语义等同一根串口线；
  t3.5/t1.5 等 RTU 时序仍由两端按波特率在应用层保证。真实硬件部署不经 pty_hub，直接打开串口设备。
- **帧定界**：Linux PTY/socket 在 VMIN=0 下 `os.read` 会立即返回 EOF，无法靠阻塞读判静默；
  故用 `loop.add_reader` 的电平触发就绪通知，在 t1.5 超时点判定一帧结束，精确适配分片到达。
- **超时纪律**：deadline 从请求**发完**（flush 后）起算；超时不重试（RS-485 重发可能重复写），
  直接回 0x0B；迟到字节在 purge 窗排空 + 下笔发送前 drain，双保险防止串帧。

---

## 二、实测结果（本环境真实执行）

### 1. 环境

- Linux 7.0.0-42-generic，Python **3.11.2**；**无 Docker**（`docker: command not found`、无 socket），
  故 compose 未在本机实跑，YAML 已用 PyYAML 解析校验（5 服务、rtu profile、卷与健康检查结构正确）。
- 本机无 fastapi/uvicorn 且系统 Python 受 PEP668 保护，已用 `get-pip.py --target /tmp/pylibs`
  安装 fastapi 0.165.2 / uvicorn 0.56.0（满足 requirements 区间），通过 `PYTHONPATH` 引用，不污染工程。

### 2. 进程内自测：73 passed / 0 failed（50 TCP + 23 RTU）

`python3 scripts/selftest.py inproc`，存档 `docs/selftest-inproc.log`。RTU 部分用两对 PTY +
子进程中继构成虚拟串口线（9600 8N1，网关 t35/t15 固定 2ms、deadline 300ms、purge 250ms）：

- **R1**：从站每 3 字节分片、片间 5ms（>t1.5），FC03 读 4 字成功，自定义 TID `0xA001` 原样回带；
  网关记录 `rtu_open/rtu_rx`，从站 `fragmented_replies` 计数 >0。
- **R2**：FC06 写 300=0xBEEF，回显核对通过且从站落地。
- **R3**：Unit 1 本站读成功；Unit 9 他站帧被从站静默丢弃（`foreign_station_dropped` 计数），
  网关等不到应答回 **0x0B**，事件含 `rtu_timeout`。
- **R4（题目核心）**：同站 addr40/41 预置不同值，武装 addr40 迟到 500ms。第一笔在 300ms deadline
  未收齐 → **0x0B**；迟到帧在 purge 窗排空（`rtu_purge_late` 实测捕获到残帧 `010302`）；
  第二笔 addr41 仍读到自己的 `0x2222`。从站 `/order` 显示两笔请求均到达、首笔为迟到应答。
- **R5**：合读 `[0,16)` 回 02 → 拆读 `0/8、8/4、12/4` → 屏障写 FC06，写屏障不变量校验通过。
- **R6**：相邻 RTU 事务发送间隔 ≥ t3.5。

原 50 项 TCP 断言（合读、拆读、写屏障、FC 过滤、125 切块、多连接并发等）全部保持通过，无回归。

### 3. 真实多进程 RTU 端到端：15 passed / 0 failed

脚本以三个独立 OS 进程模拟 compose 的 rtu 栈（全走 AF_UNIX 虚拟串口线）：
`pty_hub`（透传）+ `rtu_slave`（管理 HTTP 18082）+ `uvicorn app.api`（RTU 网关，API 18001）。
存档 `docs/selftest-rtu-e2e.log`，关键结果：

- `/health` 正确报告 `upstream_mode=rtu` 与串口/波特率/deadline 配置；
- FastAPI `/trial/read`、`/trial/write` 经 RTU 链路成功，写入在从站寄存器落地；
- 经 `/rtu/late` 注入 addr70 延迟 600ms（deadline 400ms）：首笔回 **0x0B**（耗时约 667ms
  = deadline+purge），次笔 addr71 取到 `888`；网关事件含 `rtu_timeout` 与 `rtu_purge_late`；
- `/trial/run` 合读 02 拆读 + 屏障写，从站实收序列精确为
  `FC03 0/16 → FC03 0/8 → FC03 8/4 → FC03 12/4 → FC06 100`。

### 4. TCP HTTP 黑盒：16 passed / 0 failed（无回归）

对真实 uvicorn + TCP 从站栈跑 `scripts/selftest.py http`，存档 `docs/selftest-http.log`；
`/trial/demo` 五项检查全过，从站实收序列与网关派发序列逐条一致。最新 demo 痕迹存档于
`docs/trial-demo.json`、`docs/slave-order.json`。

### 5. 实测中发现并修复的缺陷

1. `remove_reader` 误传回调参数（API 只收 fd）且 `wait_for(timeout=0)` 立即取消 future——
   改为只传 fd、drain 用 1ms 超时；
2. PTY 默认 ECHO 在双 PTY 中继下造成字节回环——统一关闭 ECHO/行规程置原始模式；
3. `_RtuAdminHandler.do_POST` 调 `super().do_POST()` 导致 body 被二次读取而永久挂起——
   在子类完整实现路由，不再委托父类读 body（多进程 e2e 首跑暴露并修复）。

---

## 三、未完成项 / 已知限制

1. **Docker 未在本机构建运行**：环境无 Docker 运行时。compose 已通过 YAML 结构校验，并用同版本
   Python 的三进程等价拓扑（含相同的 unix-socket 虚拟串口线）实测通过；评审机执行
   `docker compose --profile rtu up --build` 即可端到端复核。离线构建需自备内网镜像源。
2. **串口物理层未接真实硬件**：RTU 时序（t3.5/t1.5、CRC、分片、超时、purge）已在 PTY/unix-socket
   上按规范实现并验证，但真实 RS-485 收发器的方向切换、电气噪声、break 条件等未覆盖；上真实仪表
   前建议用 USB-485  dongle 做一次现场联调，必要时按仪表手册用 `RTU_T35_MS/RTU_T15_MS` 微调。
3. **超时不重发**：为避免 FC06 在半双工总线上重复写入，deadline 到点直接回 0x0B，不做事务重试
   （TCP 上游保留传输错误重连一次的策略）。若现场要求读类幂等重试，可后续按功能码区分。
4. **单总线严格串行**：RTU 上游同一时刻只一笔事务，吞吐受从站单次应答 RTT 限制；合读已尽量减少
   读事务数。多总线/多口并发需要多实例部署。
5. **拆读粒度与安全**：拆读仍以「客户端原始请求」为最小单位（与 TCP 版一致）；服务无认证/TLS，
   面向厂站内网或 Compose 隔离网络，生产部署应加网络访问控制。
6. **Git 提交**：未在用户明确要求前创建 commit；改动均在工作区。

---

## 四、结论

本次新增的 Modbus RTU 上游完整覆盖需求：可选串口上游且设备/波特率可配、按 Unit ID 逐笔转发
FC03/FC06、遵守 t3.5 帧间静默、TCP 回包沿用原 TID、分片应答收齐后 CRC 与站号/功能码/字数/回显
校验、合读 02 拆读且拆完才放写、从请求发完计时的最晚应答时限与 0x0B、迟到整帧/残帧 purge 不串
下一笔，并提供 Docker Compose（profile=rtu）伪终端栈与 FastAPI 试发/迟到演示。实测 **73 项
inproc + 15 项真实多进程 RTU 端到端 + 16 项 TCP 黑盒全部通过，零失败**，原有 TCP 功能无回归。
唯一未在本沙箱完成的是 Docker 实跑（环境无 Docker），已用等价进程拓扑充分验证。
