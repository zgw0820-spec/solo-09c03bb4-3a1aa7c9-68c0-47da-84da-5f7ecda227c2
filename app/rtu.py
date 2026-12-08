"""Modbus RTU 协议层与可选的 RTU 上游客户端(仅标准库)。

与 app/modbus.py 的 Modbus TCP 协议层对应, 本模块实现:
- RTU CRC16 校验与 RTU 帧编解码;
- termios 串口参数封装(设备路径/波特率/数据位/校验/停止位可配);
- RtuUpstream: 与 ModbusTcpClient 同接口的 RTU 上游客户端, 供网关按
  Unit ID 逐笔转发 FC03/FC06。

RTU 线格式(大端 PDU, CRC 小端先发):
    [Unit ID u8][PDU...][CRC16 低字节][CRC16 高字节]

时序约定(Modbus over Serial Line):
- 帧间静默 t3.5: 两帧之间总线至少空闲 3.5 个字符时间;
- 帧内字符间隔 t1.5: 超过 1.5 个字符时间没有新字节即认为本帧结束;
- 9600 及以下按字符时间计算, 更高波特率按规范使用固定值
  (t3.5=1.75ms, t1.5=0.75ms)。

每笔事务的"最晚应答时限"(response_deadline)从请求帧发完开始计时:
从站每笔最多回一帧, 到时仍未收齐有效应答则向上抛 RtuTimeout,
由网关回 Modbus 异常 0x0B; 超时后到达的整帧/残帧在 purge 窗口内
被读出并丢弃, 绝不串到下一笔事务。
"""

from __future__ import annotations

import asyncio
import itertools
import os
import termios
import time
from dataclasses import dataclass

from .modbus import (
    FC_READ_HOLDING,
    FC_WRITE_SINGLE,
    ModbusError,
    ProtocolError,
    build_read_request_pdu,
    build_write_request_pdu,
    parse_read_response,
    parse_write_response,
)

# ---------------------------------------------------------------------------
# CRC16 / RTU 帧
# ---------------------------------------------------------------------------

CRC16_TABLE: list[int] | None = None


def _build_crc_table() -> list[int]:
    table: list[int] = []
    for byte in range(256):
        crc = byte
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1
        table.append(crc & 0xFFFF)
    return table


def crc16(data: bytes) -> int:
    """Modbus RTU CRC16(多项式 0xA001 反射形式), 返回 16 位无符号整数。"""
    global CRC16_TABLE
    if CRC16_TABLE is None:
        CRC16_TABLE = _build_crc_table()
    crc = 0xFFFF
    for byte in data:
        crc = (crc >> 8) ^ CRC16_TABLE[(crc ^ byte) & 0xFF]
    return crc & 0xFFFF


def build_rtu_frame(unit: int, pdu: bytes) -> bytes:
    body = bytes([unit & 0xFF]) + pdu
    crc = crc16(body)
    # 线序: CRC 低字节在前
    return body + bytes([crc & 0xFF, (crc >> 8) & 0xFF])


class RtuTimeout(Exception):
    """最晚应答时限内没有收齐有效 RTU 应答 -> 网关回 0x0B。"""


class RtuUnavailable(Exception):
    """串口打开/写入等传输层故障(重开后仍不可用)。"""


# ---------------------------------------------------------------------------
# 字符时间
# ---------------------------------------------------------------------------

def char_time_seconds(baudrate: int, data_bits: int = 8,
                      parity: str = "N", stop_bits: float = 1.0) -> float:
    """一个串行字符的时间(秒): 1 起始位 + 数据位 + 校验位 + 停止位。"""
    bits = 1.0 + data_bits + (1.0 if parity.upper() in ("E", "O", "M", "S") else 0.0) + stop_bits
    return bits / float(baudrate)


def t35_seconds(baudrate: int, data_bits: int = 8,
                parity: str = "N", stop_bits: float = 1.0) -> float:
    """帧间静默 3.5 字符时间; >19200 波特率按规范固定 1.75ms。"""
    if baudrate > 19200:
        return 0.00175
    return 3.5 * char_time_seconds(baudrate, data_bits, parity, stop_bits)


def t15_seconds(baudrate: int, data_bits: int = 8,
                parity: str = "N", stop_bits: float = 1.0) -> float:
    """帧内最大字符间隔 1.5 字符时间; >19200 固定 0.75ms。"""
    if baudrate > 19200:
        return 0.00075
    return 1.5 * char_time_seconds(baudrate, data_bits, parity, stop_bits)


# ---------------------------------------------------------------------------
# 串口 termios 封装
# ---------------------------------------------------------------------------

@dataclass
class SerialConfig:
    path: str
    baudrate: int = 9600
    data_bits: int = 8
    parity: str = "N"          # N / E / O
    stop_bits: float = 1.0    # 1 / 1.5 / 2

    def describe(self) -> str:
        return (f"{self.path} {self.baudrate} {self.data_bits}"
                f"{self.parity.upper()}{self.stop_bits:g}")


_BAUD_MAP = {
    50: termios.B50, 75: termios.B75, 110: termios.B110, 134: termios.B134,
    150: termios.B150, 200: termios.B200, 300: termios.B300, 600: termios.B600,
    1200: termios.B1200, 1800: termios.B1800, 2400: termios.B2400,
    4800: termios.B4800, 9600: termios.B9600, 19200: termios.B19200,
    38400: termios.B38400, 57600: termios.B57600, 115200: termios.B115200,
    230400: termios.B230400,
}


def open_serial_fd(path: str, cfg: SerialConfig) -> int:
    """打开并配置串口, 返回阻塞模式的文件描述符(O_RDWR, 无 CLOCAL 限制外的控制终端)。

    PTY(/dev/pts/n)同样适用; 调用方通常再用 os.fdopen 包成文件对象接入 asyncio。
    支持 "unix:///path.sock" 形式: 连接一个 AF_UNIX 字节流(虚拟串口线),
    此时 termios 参数不作用于 socket, 但 t3.5/t1.5 时序仍按波特率计算。
    """
    if path.startswith("unix://"):
        import socket

        sock_path = path[len("unix://"):]
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(sock_path)
        sock.setblocking(True)
        return sock.detach()
    fd = os.open(path, os.O_RDWR | os.O_NOCTTY)
    try:
        attrs = termios.tcgetattr(fd)
        iflag, oflag, cflag, lflag, ispeed, ospeed, cc = attrs
        if cfg.baudrate not in _BAUD_MAP:
            raise ValueError(f"unsupported baudrate {cfg.baudrate}")
        speed = _BAUD_MAP[cfg.baudrate]
        # 原始模式: 关闭软件流控/特殊字符处理/回显
        iflag &= ~(termios.IGNBRK | termios.BRKINT | termios.PARMRK
                   | termios.ISTRIP | termios.INLCR | termios.IGNCR
                   | termios.ICRNL | termios.IXON | termios.IXANY | termios.IXOFF)
        oflag &= ~termios.OPOST
        lflag &= ~(termios.ICANON | termios.ECHO | termios.ECHONL
                   | termios.IEXTEN | termios.ISIG)
        cflag &= ~(termios.CSIZE | termios.PARENB | termios.PARODD | termios.CSTOPB)
        cflag |= termios.CLOCAL | termios.CREAD
        cflag |= {8: termios.CS8, 7: termios.CS7, 6: termios.CS6,
                  5: termios.CS5}.get(cfg.data_bits, termios.CS8)
        if cfg.parity.upper() == "E":
            cflag |= termios.PARENB
        elif cfg.parity.upper() == "O":
            cflag |= termios.PARENB | termios.PARODD
        if float(cfg.stop_bits) == 2.0:
            cflag |= termios.CSTOPB
        # VMIN=0 VTIME=0: 纯非阻塞轮询, 由 asyncio 事件循环驱动
        cc[termios.VMIN] = 0
        cc[termios.VTIME] = 0
        termios.tcsetattr(fd, termios.TCSANOW,
                          [iflag, oflag, cflag, lflag, speed, speed, cc])
        termios.tcflush(fd, termios.TCIOFLUSH)
    except Exception:
        os.close(fd)
        raise
    return fd


# ---------------------------------------------------------------------------
# RTU 上游客户端
# ---------------------------------------------------------------------------

class RtuUpstream:
    """串行 Modbus RTU 上游, 接口与 ModbusTcpClient 对齐。

    - 同一时刻只允许一笔事务(内置锁), 天然满足 RS-485 半双工与帧间静默;
    - 按调用方传入的 Unit ID 逐站转发, 网关按 Unit ID 逐笔调度;
    - 应答可能分多次读到: 按 t1.5 字符间隔判定帧结束, 收齐后校验 CRC,
      并核对站号/功能码/FC03 字节数/FC06 写回显;
    - 从请求帧发完开始计时, response_deadline 内未收齐有效应答 -> RtuTimeout;
    - 超时后在 purge 窗口内排空迟到的整帧/残帧并丢弃, 不串到下一笔。
    """

    def __init__(
        self,
        path: str,
        *,
        baudrate: int = 9600,
        data_bits: int = 8,
        parity: str = "N",
        stop_bits: float = 1.0,
        response_deadline: float = 1.0,
        purge_ms: float = 300.0,
        t35_ms: float = 0.0,
        t15_ms: float = 0.0,
        fd: int | None = None,
        events=None,
    ):
        self.cfg = SerialConfig(path, baudrate, data_bits, parity, stop_bits)
        self.response_deadline = float(response_deadline)
        self.purge = max(0.0, purge_ms / 1000.0)
        self.t35 = (t35_ms / 1000.0) if t35_ms > 0 else t35_seconds(
            baudrate, data_bits, parity, stop_bits)
        self.t15 = (t15_ms / 1000.0) if t15_ms > 0 else t15_seconds(
            baudrate, data_bits, parity, stop_bits)
        self._external_fd = fd
        self._fd = fd
        self._file = None
        self._lock = asyncio.Lock()
        self._last_bus_activity = 0.0
        self._tx_counter = itertools.count(1)
        self.last_tid: int = 0     # 与 TCP 客户端对齐: 记录本笔上游事务编号
        self.last_unit: int = 1
        self.events = events

    # ---- 生命周期 ---------------------------------------------------------

    async def connect(self) -> None:
        if self._file is not None:
            return
        if self._external_fd is None:
            self._fd = await asyncio.to_thread(open_serial_fd, self.cfg.path, self.cfg)
        else:
            self._fd = self._external_fd
        self._file = os.fdopen(self._fd, "rb+", buffering=0, closefd=self._external_fd is None)
        if self.events is not None:
            self.events.add(
                "rtu_open", device=self.cfg.path,
                serial=self.cfg.describe(),
                t35_ms=round(self.t35 * 1000, 3),
                t15_ms=round(self.t15 * 1000, 3),
                deadline_ms=round(self.response_deadline * 1000, 3),
            )

    async def close(self) -> None:
        if self._file is not None:
            try:
                self._file.close()
            except OSError:
                pass
        self._file = None
        self._fd = None

    def _log(self, kind: str, **fields) -> None:
        if self.events is not None:
            self.events.add(kind, **fields)

    # ---- 接口对齐 ModbusTcpClient ----------------------------------------

    async def read_holding_registers(self, addr: int, qty: int, unit: int = 1) -> list[int]:
        pdu = build_read_request_pdu(addr, qty)
        resp = await self._call(unit, pdu, FC_READ_HOLDING)
        return parse_read_response(resp)

    async def write_single_register(self, addr: int, value: int, unit: int = 1) -> None:
        pdu = build_write_request_pdu(addr, value)
        resp = await self._call(unit, pdu, FC_WRITE_SINGLE)
        parse_write_response(resp, addr, value)

    # ---- 事务 -------------------------------------------------------------

    async def _call(self, unit: int, pdu: bytes, expect_fc: int) -> bytes:
        async with self._lock:
            await self.connect()
            tx_id = next(self._tx_counter)
            self.last_tid = tx_id
            self.last_unit = unit
            assert self._file is not None
            # 帧间静默: 保证与上一笔总线活动之间至少空 t3.5
            wait = self.t35 - (time.monotonic() - self._last_bus_activity)
            if wait > 0:
                await asyncio.sleep(wait)
            # 开新事务前排空对端可能残留的字节(上一笔 purge 之外的极端迟到数据)
            await self._drain_input()
            frame = build_rtu_frame(unit, pdu)
            try:
                await asyncio.to_thread(self._file.write, frame)
                await asyncio.to_thread(self._file.flush)
            except OSError as exc:
                raise RtuUnavailable(f"serial write failed: {exc!r}") from exc
            sent_at = time.monotonic()
            self._last_bus_activity = sent_at
            self._log("rtu_tx", tx=tx_id, unit=unit, fc=pdu[0],
                      pdu=pdu.hex(), frame=frame.hex())
            try:
                resp_unit, resp_pdu = await self._recv_valid_frame(
                    unit, expect_fc, sent_at, tx_id)
                self._last_bus_activity = time.monotonic()
                return resp_pdu
            except RtuTimeout:
                # 超时: 回 0x0B 前在 purge 窗口内排空迟到的整帧/残帧
                await self._purge_late(tx_id)
                raise

    async def _drain_input(self) -> int:
        try:
            data = await self._read_some(timeout=0.001)
        except (asyncio.TimeoutError, OSError):
            return 0
        if data:
            self._log("rtu_drain", bytes=data.hex(), n=len(data))
        return len(data)

    async def _read_some(self, timeout: float) -> bytes:
        """等串口可读后读一批字节; timeout 内无数据抛 TimeoutError。

        用事件循环的 add_reader(epoll 对 tty/PTY 生效)做精确就绪通知,
        配合 termios VMIN=0: 可读即返回当前全部可用字节, 从而能以
        t1.5 字符间隔精确判定 RTU 帧结束。
        """
        assert self._fd is not None
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[bytes] = loop.create_future()

        def _ready() -> None:
            if fut.done():
                return
            try:
                fut.set_result(os.read(self._fd, 256))
            except OSError as exc:  # pty 对端关闭等
                fut.set_exception(exc)

        loop.add_reader(self._fd, _ready)
        try:
            return await asyncio.wait_for(fut, timeout=max(0.0, timeout))
        finally:
            loop.remove_reader(self._fd)

    async def _recv_valid_frame(
        self, unit: int, expect_fc: int, sent_at: float, tx_id: int
    ) -> tuple[int, bytes]:
        """收一帧有效应答; 无效帧丢弃后继续等, 最晚应答时限到则 RtuTimeout。"""
        buf = bytearray()
        deadline = sent_at + self.response_deadline
        loop = asyncio.get_running_loop()
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                self._log("rtu_timeout", tx=tx_id, unit=unit, fc=expect_fc,
                          buffered=bytes(buf).hex(), deadline_ms=self.response_deadline * 1000)
                raise RtuTimeout(
                    f"no valid RTU reply within {self.response_deadline*1000:.0f} ms")
            try:
                chunk = await self._read_some(timeout=min(remaining, self.t15))
            except asyncio.TimeoutError:
                if not buf:
                    continue  # 还没收到任何字节, 继续等到最晚应答时限
                # t1.5 静默: 一帧收尾。残帧/无效帧丢弃后继续等
                self._check_or_discard(buf, unit, expect_fc, tx_id, reason="t15-idle")
                continue
            except OSError as exc:
                raise RtuUnavailable(f"serial read failed: {exc!r}") from exc
            if not chunk:
                continue
            buf.extend(chunk)
            frame, consumed = self._extract_frame(bytes(buf), unit, expect_fc, tx_id)
            if consumed:
                del buf[:consumed]
            if frame is not None:
                resp_unit, resp_pdu = frame
                if buf:
                    self._log("rtu_drop_extra", tx=tx_id, extra=bytes(buf).hex())
                self._log("rtu_rx", tx=tx_id, unit=resp_unit, fc=resp_pdu[0],
                          pdu=resp_pdu.hex())
                return resp_unit, resp_pdu

    def _extract_frame(
        self, data: bytes, unit: int, expect_fc: int, tx_id: int
    ) -> tuple[tuple[int, bytes] | None, int]:
        """从缓冲前部尝试取出一帧通过全部校验的应答。

        返回 (帧或 None, 消耗字节数)。CRC/站号/功能码/长度/回显任一不符
        都视为无效: 没有帧定界能力时按"首字节起的候选帧"丢弃后继续接收。
        """
        if len(data) < 4:  # 最短 RTU 帧: 站号 + FC + 异常码 + CRC2
            return None, 0
        fc = data[1]
        if fc & 0x80:
            expected_len = 5
        elif fc == FC_READ_HOLDING:
            if len(data) < 3:
                return None, 0
            expected_len = 3 + data[2] + 2
        elif fc == FC_WRITE_SINGLE:
            expected_len = 8
        else:
            # 未知功能码: 至少等 4 字节, 然后整段判废
            expected_len = max(4, len(data))
        if len(data) < expected_len:
            return None, 0
        candidate = data[:expected_len]
        valid, detail = self._validate(candidate, unit, expect_fc)
        if valid:
            return (candidate[0], candidate[1:-2]), expected_len
        self._log("rtu_invalid_frame", tx=tx_id, frame=candidate.hex(), reason=detail)
        return None, expected_len  # 通知调用方丢弃这段无效候选

    def _check_or_discard(self, buf: bytearray, unit: int, expect_fc: int,
                          tx_id: int, reason: str) -> None:
        frame, consumed = self._extract_frame(bytes(buf), unit, expect_fc, tx_id)
        if frame is None and buf:
            self._log("rtu_invalid_frame", tx=tx_id, frame=bytes(buf).hex(),
                      reason=f"{reason}/partial")
        if consumed:
            del buf[:consumed]

    def _validate(self, frame: bytes, unit: int, expect_fc: int) -> tuple[bool, str]:
        if len(frame) < 4:
            return False, "short"
        body, crc_bytes = frame[:-2], frame[-2:]
        crc_recv = crc_bytes[0] | (crc_bytes[1] << 8)
        if crc16(body) != crc_recv:
            return False, "crc"
        if frame[0] != (unit & 0xFF):
            return False, "unit"
        fc = frame[1]
        if fc & 0x80:
            if (fc & 0x7F) != expect_fc or len(frame) != 5:
                return False, "exception-shape"
            return True, "ok"
        if fc != expect_fc:
            return False, "fc"
        pdu = frame[1:-2]
        if fc == FC_READ_HOLDING:
            if len(pdu) < 2 or pdu[1] != len(pdu) - 2 or pdu[1] % 2 != 0:
                return False, "byte-count"
        elif fc == FC_WRITE_SINGLE:
            if len(pdu) != 5:
                return False, "write-shape"
        return True, "ok"

    async def _purge_late(self, tx_id: int) -> None:
        """超时后在 purge 窗口内排空迟到的整帧/残帧, 保证不串到下一笔。"""
        if self.purge <= 0 or self._fd is None:
            return
        loop = asyncio.get_running_loop()
        end = loop.time() + self.purge
        total = 0
        chunks: list[str] = []
        while loop.time() < end:
            try:
                data = await self._read_some(timeout=max(0.0, end - loop.time()))
            except asyncio.TimeoutError:
                break
            if data:
                total += len(data)
                chunks.append(data.hex())
        if total:
            self._log("rtu_purge_late", tx=tx_id, bytes=total, chunks=chunks)
