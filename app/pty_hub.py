"""虚拟串口线枢纽(容器内模拟一根 RS-485/RS-232 串口线)。

部署形态(docker-compose, profile=rtu):
    pty_hub 在共享卷上监听两个 AF_UNIX 字节流 socket, 并在进程内双向透传:
        /dev/rtu/gateway.sock  <--透传-->  /dev/rtu/slave.sock
    网关容器的 RtuUpstream 连接 gateway.sock(其串口路径配置为
    "unix:///dev/rtu/gateway.sock"), RTU 从站容器的 RtuSlave 连接
    slave.sock。两侧拿到的都是可靠全双工字节流, 语义等同一根串口线。

真实硬件部署不需要本模块: 把 RTU_SERIAL / RTU_SLAVE_SERIAL 直接指向
/dev/ttyUSB0 等真实串口设备(compose 里 devices 透传)即可。

选择 Unix domain socket 而非跨容器共享 PTY 设备节点: PTY slave 是
/proc 下的进程私有 fd, 无法经共享卷在容器间共享; 而 socket inode
属于文件系统, 可在共享卷上被多容器 connect。
"""

from __future__ import annotations

import asyncio
import os
import signal
from typing import Any

from .rtu import t15_seconds, t35_seconds


class PtyHub:
    """两个 Unix socket 之间的双向字节透传(虚拟串口线)。"""

    def __init__(self, gateway_sock: str, slave_sock: str, *, baudrate: int = 9600):
        self.gateway_sock = gateway_sock
        self.slave_sock = slave_sock
        self.baudrate = baudrate
        self._server: asyncio.AbstractServer | None = None
        self._gw_writer: asyncio.StreamWriter | None = None
        self._sl_writer: asyncio.StreamWriter | None = None
        self._gw_ready = asyncio.Event()
        self._sl_ready = asyncio.Event()
        self.stats = {"gw_to_slave": 0, "slave_to_gw": 0}

    def _cleanup_sockets(self) -> None:
        for p in (self.gateway_sock, self.slave_sock):
            if os.path.lexists(p):
                os.unlink(p)
            os.makedirs(os.path.dirname(p), exist_ok=True)

    async def start(self) -> None:
        self._cleanup_sockets()
        self._server_gw = await asyncio.start_unix_server(
            self._on_gateway, path=self.gateway_sock)
        self._server_sl = await asyncio.start_unix_server(
            self._on_slave, path=self.slave_sock)
        os.chmod(self.gateway_sock, 0o666)
        os.chmod(self.slave_sock, 0o666)

    async def _on_gateway(self, reader: asyncio.StreamReader,
                          writer: asyncio.StreamWriter) -> None:
        self._gw_writer = writer
        self._gw_ready.set()
        await self._pump(reader, self._get_slave_writer, "gw_to_slave")

    async def _on_slave(self, reader: asyncio.StreamReader,
                        writer: asyncio.StreamWriter) -> None:
        self._sl_writer = writer
        self._sl_ready.set()
        await self._pump(reader, self._get_gw_writer, "slave_to_gw")

    def _get_slave_writer(self) -> asyncio.StreamWriter | None:
        return self._sl_writer

    def _get_gw_writer(self) -> asyncio.StreamWriter | None:
        return self._gw_writer

    async def _pump(self, reader: asyncio.StreamReader, get_peer, counter: str) -> None:
        while True:
            data = await reader.read(4096)
            if not data:
                break
            peer = get_peer()
            if peer is not None:
                peer.write(data)
                await peer.drain()
                self.stats[counter] += len(data)

    async def wait_ready(self) -> None:
        await asyncio.gather(self._gw_ready.wait(), self._sl_ready.wait())

    async def serve_forever(self) -> None:
        await self.start()
        print(f"[pty-hub] virtual serial wire ready: "
              f"{self.gateway_sock} <--> {self.slave_sock} "
              f"(t35={t35_seconds(self.baudrate)*1000:.2f}ms "
              f"t15={t15_seconds(self.baudrate)*1000:.2f}ms @{self.baudrate})", flush=True)
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:
                pass
        await stop.wait()

    def close(self) -> None:
        for srv in (getattr(self, "_server_gw", None), getattr(self, "_server_sl", None)):
            if srv is not None:
                srv.close()
        for p in (self.gateway_sock, self.slave_sock):
            try:
                os.unlink(p)
            except OSError:
                pass

    def describe(self) -> dict[str, Any]:
        return {
            "gateway_socket": self.gateway_sock,
            "slave_socket": self.slave_sock,
            "baudrate_reference": self.baudrate,
            "t35_ms": round(t35_seconds(self.baudrate) * 1000, 3),
            "t15_ms": round(t15_seconds(self.baudrate) * 1000, 3),
            "stats": dict(self.stats),
        }


async def amain() -> None:
    gateway_sock = os.getenv("PTY_GATEWAY_SOCK", "/dev/rtu/gateway.sock")
    slave_sock = os.getenv("PTY_SLAVE_SOCK", "/dev/rtu/slave.sock")
    baudrate = int(os.getenv("PTY_BAUD_REFERENCE", "9600"))
    hub = PtyHub(gateway_sock, slave_sock, baudrate=baudrate)
    try:
        await hub.serve_forever()
    finally:
        hub.close()
        print("[pty-hub] stopped", flush=True)


if __name__ == "__main__":
    asyncio.run(amain())
