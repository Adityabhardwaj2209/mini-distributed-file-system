from __future__ import annotations

import hashlib
import json
import socket
import struct
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple


MAX_HEADER_BYTES = 256 * 1024
SOCKET_TIMEOUT_S = 10.0


class ProtocolError(Exception):
    pass


def sha256_file(path: str) -> str:
    hasher = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def recvall(sock: socket.socket, n: int) -> bytes:
    data = bytearray()
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ProtocolError("Socket closed while receiving data")
        data.extend(chunk)
    return bytes(data)


def send_frame(sock: socket.socket, header: Dict[str, Any], payload: bytes = b"") -> None:
    header_bytes = json.dumps(header, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(header_bytes) > MAX_HEADER_BYTES:
        raise ProtocolError("Header too large")
    sock.sendall(struct.pack("!II", len(header_bytes), len(payload)))
    sock.sendall(header_bytes)
    if payload:
        sock.sendall(payload)


def recv_frame(sock: socket.socket) -> Tuple[Dict[str, Any], bytes]:
    header_len, payload_len = struct.unpack("!II", recvall(sock, 8))
    if header_len <= 0 or header_len > MAX_HEADER_BYTES:
        raise ProtocolError(f"Invalid header length: {header_len}")
    header = json.loads(recvall(sock, header_len).decode("utf-8"))
    payload = recvall(sock, payload_len) if payload_len else b""
    if not isinstance(header, dict):
        raise ProtocolError("Header must be a JSON object")
    return header, payload


def dial(host: str, port: int, timeout_s: float = SOCKET_TIMEOUT_S) -> socket.socket:
    sock = socket.create_connection((host, port), timeout=timeout_s)
    sock.settimeout(timeout_s)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return sock


@dataclass(frozen=True)
class NodeAddr:
    host: str
    port: int

    @staticmethod
    def from_dict(d: Dict[str, Any]) -> "NodeAddr":
        return NodeAddr(host=str(d["host"]), port=int(d["port"]))

    def to_dict(self) -> Dict[str, Any]:
        return {"host": self.host, "port": self.port}

