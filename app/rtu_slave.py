"""Modbus RTU 从站(伪终端老仪表模拟)。

与 app/slave.py 的 TCP 从站共用 SlaveState(65536 寄存器、非法区间、
实收顺序日志)与管理 HTTP, 传输层换成串口 RTU:

- 按 t3.5 帧间静默做帧定界, 收齐后校验 CRC 与站号;
- 只应答本站(Unit ID)请求, 他站帧静默丢弃并计数;
- 应答可配置"分几次写"(fragment_bytes + fragment_gap), 用于验证网关
  对串口分片到达的累积接收与收齐后 CRC 校验;
- 可对指定地址制造"一笔迟到应答"(one-shot), 用于验证网关的最晚应答
  时限 0x0B 与迟到帧 purge 不串下一笔;
- 既可接真实/伪终端设备路径, 也可直接接 pty.openpty() 的 fd(自测用)。

管理 HTTP 在 TCP 从站原有接口上扩展 /rtu/* 配置接口。
"""

from __future__ import annotations

import asyncio
import itertools
import os
import time
from http.server import ThreadingHTTPServer
from typing import Any

from .modbus import (
    EXC_ILLEGAL_DATA_ADDRESS,
    EXC_ILLEGAL_DATA_VALUE,
    EXC_ILLEGAL_FUNCTION,
    FC_READ_HOLDING,
    FC_WRITE_SINGLE,
    MAX_READ_REGS,
    build_exception_pdu,
    build_read_response_pdu,
    build_write_response_pdu,
)
from .rtu import (
    SerialConfig,
    build_rtu_frame,
    crc16,
    open_serial_fd,
    t15_seconds,
    t35_seconds,
)
from .slave import SlaveState, _AdminHandler


class RtuBehavior:
    """RTU 从站可动态调整的行为(分片应答 / 单笔迟到应答)。"""

    def __init__(self, *, fragment_bytes: int = 3, fragment_gap: float,
                 t35: float, t15: float):
        self.fragment_bytes = max(1, int(fragment_bytes))
        self.fragment_gap = fragment_gap
        self.t35 = t35
        self.t15 = t15
        # one-shot 迟到应答: 下一笔命中 (fc, addr) 的请求延迟 delay 秒再回
        self.late_fc: int | None = None
        self.late_addr: int | None = None
        self.late_delay: float = 0.0
        self.armed = False

    def arm_late(self, fc: int, addr: int, delay_ms: float) -> None:
        self.late_fc = fc
        self.late_addr = addr
        self.late_delay = max(0.0, delay_ms / 1000.0)
        self.armed = True

    def clear_late(self) -> None:
        self.armed = False
        self.late_fc = self.late_addr = None
        self.late_delay = 0.0

    def take_late(self, fc: int, addr: int) -> float:
        if self.armed and self.late_fc == fc and self.late_addr == addr:
            delay = self.late_delay
            self.clear_late()
            return delay
        return 0.0

    def snapshot(self) -> dict[str, Any]:
        return {
            "fragment_bytes": self.fragment_bytes,
            "fragment_gap_ms": round(self.fragment_gap * 1000, 3),
            "t35_ms": round(self.t35 * 1000, 3),
            "t15_ms": round(self.t15 * 1000, 3),
            "late_armed": self.armed,
            "late_fc": self.late_fc,
            "late_addr": self.late_addr,
            "late_delay_ms": round(self.late_delay * 1000, 3),
        }


class RtuSlave:
    """串口 RTU 从站主循环。"""

    def __init__(
        self,
        state: SlaveState,
        cfg: SerialConfig,
        *,
        station: int = 1,
        fragment_bytes: int = 3,
        fragment_gap_ms: float = 0.0,
        fd: int | None = None,
    ):
        self.state = state
        self.cfg = cfg
        self.station = station & 0xFF
        self._external_fd = fd
        self._fd = fd
        self._file = None
        self._task: asyncio.Task[None] | None = None
        self._stopping = False
        self._frame_counter = itertools.count(1)
        self.t35 = t35_seconds(cfg.baudrate, cfg.data_bits, cfg.parity, cfg.stop_bits)
        self.t15 = t15_seconds(cfg.baudrate, cfg.data_bits, cfg.parity, cfg.stop_bits)
        gap = (fragment_gap_ms / 1000.0) if fragment_gap_ms > 0 else self.t15 * 2.0
        self.behavior = RtuBehavior(
            fragment_bytes=fragment_bytes, fragment_gap=gap,
            t35=self.t35, t15=self.t15,
        )
        self.stats = {
            "frames_ok": 0,
            "crc_errors": 0,
            "foreign_station_dropped": 0,
            "malformed": 0,
            "late_replies": 0,
            "fragmented_replies": 0,
        }
        self._last_rx_activity = 0.0

    async def start(self) -> None:
        if self._external_fd is None:
            self._fd = await asyncio.to_thread(open_serial_fd, self.cfg.path, self.cfg)
        self._file = os.fdopen(self._fd, "rb+", buffering=0,
                               closefd=self._external_fd is None)
        self._task = asyncio.create_task(self._run(), name="rtu-slave")

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None
        if self._file is not None:
            try:
                self._file.close()
            except OSError:
                pass
        self._file = None

    # ---- 串口读取(与 RtuUpstream 相同的就绪通知模型) ---------------------

    async def _read_some(self, timeout: float) -> bytes:
        assert self._fd is not None
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[bytes] = loop.create_future()

        def _ready() -> None:
            if fut.done():
                return
            try:
                fut.set_result(os.read(self._fd, 256))
            except OSError as exc:
                fut.set_exception(exc)

        loop.add_reader(self._fd, _ready)
        try:
            return await asyncio.wait_for(fut, timeout=max(0.0, timeout))
        finally:
            loop.remove_reader(self._fd)

    # ---- 主循环 -----------------------------------------------------------

    async def _run(self) -> None:
        buf = bytearray()
        while not self._stopping:
            try:
                chunk = await self._read_some(timeout=max(self.t35, 0.05))
            except asyncio.TimeoutError:
                if buf:
                    # t3.5 静默: 一帧结束
                    frame = bytes(buf)
                    buf.clear()
                    await self._handle_frame(frame)
                continue
            except OSError:
                break
            if not chunk:
                continue
            self._last_rx_activity = time.monotonic()
            if buf:
                buf.extend(chunk)
            else:
                # 新帧首字节; 正常情况下一轮 t3.5 超时就会把帧收走
                buf.extend(chunk)
            # 若一次读到多个整帧(主站连发), 按已知长度切分; 否则等静默
            await self._drain_complete_frames(buf)

    async def _drain_complete_frames(self, buf: bytearray) -> None:
        while len(buf) >= 4:
            frame_len = self._frame_length(bytes(buf))
            if frame_len is None or len(buf) < frame_len:
                return
            frame = bytes(buf[:frame_len])
            del buf[:frame_len]
            await self._handle_frame(frame)

    @staticmethod
    def _frame_length(data: bytes) -> int | None:
        fc = data[1]
        if fc & 0x80:
            return 5
        if fc == FC_READ_HOLDING:
            # 请求: 站号 + FC + addr(2) + qty(2) + CRC(2) = 8
            return 8
        if fc == FC_WRITE_SINGLE:
            return 8
        return None

    async def _handle_frame(self, frame: bytes) -> None:
        if len(frame) < 4:
            self.stats["malformed"] += 1
            return
        body, crc_bytes = frame[:-2], frame[-2:]
        crc_recv = crc_bytes[0] | (crc_bytes[1] << 8)
        if crc16(body) != crc_recv:
            self.stats["crc_errors"] += 1
            return  # CRC 错: RTU 从站静默丢弃
        station = frame[0]
        if station != self.station:
            self.stats["foreign_station_dropped"] += 1
            return
        fc = frame[1]
        pdu = frame[1:-2]
        n = next(self._frame_counter)
        addr = qty = value = None
        if len(pdu) == 5 and fc in (FC_READ_HOLDING, FC_WRITE_SINGLE):
            addr = int.from_bytes(pdu[1:3], "big")
            if fc == FC_READ_HOLDING:
                qty = int.from_bytes(pdu[3:5], "big")
            else:
                value = int.from_bytes(pdu[3:5], "big")
        entry = self.state.log_receipt(
            peer=f"rtu:{self.cfg.path}", tid=n, unit=station, fc=fc,
            addr=addr, qty=qty, value=value,
        )
        entry["transport"] = "rtu"
        self.stats["frames_ok"] += 1

        resp_pdu = self._process_pdu(fc, pdu, entry)
        delay = 0.0
        if addr is not None:
            delay = self.behavior.take_late(fc, addr)
        if delay > 0:
            self.stats["late_replies"] += 1
            entry["late_delay_ms"] = round(delay * 1000, 3)
            await asyncio.sleep(delay)
        await self._send_response(station, resp_pdu)

    def _process_pdu(self, fc: int, pdu: bytes, entry: dict[str, Any]) -> bytes:
        try:
            if fc == FC_READ_HOLDING:
                if len(pdu) != 5:
                    self.state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_VALUE)
                    return build_exception_pdu(fc, EXC_ILLEGAL_DATA_VALUE)
                addr = int.from_bytes(pdu[1:3], "big")
                qty = int.from_bytes(pdu[3:5], "big")
                if not (1 <= qty <= MAX_READ_REGS):
                    self.state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_VALUE)
                    return build_exception_pdu(fc, EXC_ILLEGAL_DATA_VALUE)
                if self.state.is_illegal(addr, addr + qty - 1):
                    self.state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_ADDRESS)
                    return build_exception_pdu(fc, EXC_ILLEGAL_DATA_ADDRESS)
                data = self.state.read_regs(addr, qty)
                self.state.update_result(entry, ok=True)
                return build_read_response_pdu(data)
            if fc == FC_WRITE_SINGLE:
                if len(pdu) != 5:
                    self.state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_VALUE)
                    return build_exception_pdu(fc, EXC_ILLEGAL_DATA_VALUE)
                addr = int.from_bytes(pdu[1:3], "big")
                value = int.from_bytes(pdu[3:5], "big")
                if self.state.is_illegal(addr, addr):
                    self.state.update_result(entry, ok=False, code=EXC_ILLEGAL_DATA_ADDRESS)
                    return build_exception_pdu(fc, EXC_ILLEGAL_DATA_ADDRESS)
                self.state.write_reg(addr, value)
                self.state.update_result(entry, ok=True)
                return build_write_response_pdu(addr, value)
            self.state.update_result(entry, ok=False, code=EXC_ILLEGAL_FUNCTION)
            return build_exception_pdu(fc, EXC_ILLEGAL_FUNCTION)
        except Exception as exc:  # 从站内部兜底
            entry["error"] = repr(exc)
            self.state.update_result(entry, ok=False, code=0x04)
            return build_exception_pdu(fc, 0x04)

    async def _send_response(self, station: int, resp_pdu: bytes) -> None:
        assert self._file is not None
        # 帧间静默: 距最后一个接收字节至少 t3.5 再发
        wait = self.t35 - (time.monotonic() - self._last_rx_activity)
        if wait > 0:
            await asyncio.sleep(wait)
        frame = build_rtu_frame(station, resp_pdu)
        chunk_size = self.behavior.fragment_bytes
        if chunk_size >= len(frame):
            await asyncio.to_thread(self._file.write, frame)
            await asyncio.to_thread(self._file.flush)
            return
        self.stats["fragmented_replies"] += 1
        for i in range(0, len(frame), chunk_size):
            await asyncio.to_thread(self._file.write, frame[i:i + chunk_size])
            await asyncio.to_thread(self._file.flush)
            if i + chunk_size < len(frame):
                await asyncio.sleep(self.behavior.fragment_gap)


# ---------------------------------------------------------------------------
# 管理 HTTP: 在 TCP 从站接口上扩展 /rtu/*
# ---------------------------------------------------------------------------

class _RtuAdminHandler(_AdminHandler):
    @property
    def rtu(self) -> RtuSlave:
        return self.server.rtu  # type: ignore[attr-defined]

    def do_GET(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        if path == "/rtu/config":
            self._send_json({
                "station": self.rtu.station,
                "serial": self.rtu.cfg.describe(),
                "behavior": self.rtu.behavior.snapshot(),
                "stats": dict(self.rtu.stats),
            })
            return
        if path == "/rtu/stats":
            self._send_json(dict(self.rtu.stats))
            return
        super().do_GET()

    def do_POST(self) -> None:  # noqa: N802
        # 注意: 不能 super().do_POST() —— 父类会再次 _read_json() 按
        # Content-Length 读已被消费的 body 而永久阻塞。这里完整实现路由。
        path = self.path.split("?", 1)[0]
        data = self._read_json()
        try:
            if path == "/rtu/late":
                fc = int(data.get("fc", FC_READ_HOLDING))
                addr = int(data["addr"])
                delay_ms = float(data.get("delay_ms", 500))
                self.rtu.behavior.arm_late(fc, addr, delay_ms)
                self._send_json({"armed": True, "fc": fc, "addr": addr,
                                 "delay_ms": delay_ms})
                return
            if path == "/rtu/late/clear":
                self.rtu.behavior.clear_late()
                self._send_json({"armed": False})
                return
            if path == "/rtu/fragment":
                if "max_bytes" in data:
                    self.rtu.behavior.fragment_bytes = max(1, int(data["max_bytes"]))
                if "gap_ms" in data:
                    self.rtu.behavior.fragment_gap = max(0.0, float(data["gap_ms"]) / 1000.0)
                self._send_json(self.rtu.behavior.snapshot())
                return
            # ---- 以下与 SlaveState 管理接口(见 slave._AdminHandler)一致 ----
            state = self.state
            if path == "/order/clear":
                n = state.clear_order()
                self._send_json({"cleared": n})
            elif path == "/admin/illegal":
                ranges = [tuple(r) for r in data.get("ranges", [])]
                state.set_illegal_ranges(ranges)
                self._send_json({"illegal_ranges": [list(r) for r in state.illegal_ranges]})
            elif path == "/admin/registers":
                values = {int(k): int(v) for k, v in data.get("registers", {}).items()}
                state.set_registers(values)
                self._send_json({"updated": len(values)})
            elif path == "/admin/reset":
                state.reset_demo()
                from app.slave import DEFAULT_ILLEGAL_RANGES
                self._send_json({"reset": True, "illegal_ranges": DEFAULT_ILLEGAL_RANGES})
            else:
                self._send_json({"error": "not found", "path": path}, status=404)
        except Exception as exc:
            self._send_json({"error": repr(exc)}, status=400)


def start_rtu_admin(state: SlaveState, rtu: RtuSlave, host: str, port: int) -> ThreadingHTTPServer:
    httpd = ThreadingHTTPServer((host, port), _RtuAdminHandler)
    httpd.state = state  # type: ignore[attr-defined]
    httpd.rtu = rtu  # type: ignore[attr-defined]
    import threading

    thread = threading.Thread(target=httpd.serve_forever, name="rtu-slave-admin", daemon=True)
    thread.start()
    return httpd


# ---------------------------------------------------------------------------
# 入口
# ---------------------------------------------------------------------------

def config_from_env() -> tuple[SerialConfig, int, int, float]:
    cfg = SerialConfig(
        # 真实硬件填 /dev/ttyUSB0 等; compose 伪终端栈填 unix:///dev/rtu/slave.sock
        path=os.getenv("RTU_SLAVE_SERIAL", "unix:///dev/rtu/slave.sock"),
        baudrate=int(os.getenv("RTU_SLAVE_BAUD", "9600")),
        data_bits=int(os.getenv("RTU_DATA_BITS", "8")),
        parity=os.getenv("RTU_PARITY", "N"),
        stop_bits=float(os.getenv("RTU_STOP_BITS", "1")),
    )
    station = int(os.getenv("RTU_SLAVE_STATION", "1"))
    fragment_bytes = int(os.getenv("RTU_SLAVE_FRAGMENT_BYTES", "3"))
    fragment_gap_ms = float(os.getenv("RTU_SLAVE_FRAGMENT_GAP_MS", "0"))
    return cfg, station, fragment_bytes, fragment_gap_ms


async def amain() -> None:
    from .slave import build_state_from_env

    state = build_state_from_env()
    cfg, station, fragment_bytes, fragment_gap_ms = config_from_env()
    admin_host = os.getenv("SLAVE_ADMIN_HOST", "0.0.0.0")
    admin_port = int(os.getenv("SLAVE_ADMIN_PORT", "8081"))

    rtu = RtuSlave(
        state, cfg, station=station,
        fragment_bytes=fragment_bytes, fragment_gap_ms=fragment_gap_ms,
    )
    httpd = start_rtu_admin(state, rtu, admin_host, admin_port)
    await rtu.start()
    print(
        f"[rtu-slave] station={station} serial={cfg.describe()} "
        f"t35={rtu.t35*1000:.2f}ms t15={rtu.t15*1000:.2f}ms "
        f"fragment={rtu.behavior.fragment_bytes}B/gap {rtu.behavior.fragment_gap*1000:.2f}ms",
        flush=True,
    )
    print(f"[rtu-slave] admin HTTP on {admin_host}:{admin_port} "
          f"(GET /rtu/config,/rtu/stats; POST /rtu/late,/rtu/fragment)", flush=True)
    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        await rtu.stop()
        httpd.shutdown()


if __name__ == "__main__":
    asyncio.run(amain())
