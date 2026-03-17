from __future__ import annotations

import argparse
import os
import socket
import threading
import time
from pathlib import Path
from typing import Any, Dict, Tuple

from .common import NodeAddr, ProtocolError, dial, recv_frame, send_frame, sha256_bytes


HEARTBEAT_INTERVAL_S = 3.0


def safe_join(base: Path, name: str) -> Path:
    # prevent path traversal; store by basename only
    name = os.path.basename(name).strip()
    if not name:
        raise ValueError("invalid filename")
    return base / name


class NodeServer:
    def __init__(self, node_id: str, host: str, port: int, data_dir: Path, master: NodeAddr):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.data_dir = data_dir
        self.master = master
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def _register_replica(self, filename: str) -> None:
        try:
            s = dial(self.master.host, self.master.port, timeout_s=5.0)
            try:
                send_frame(s, {"type": "REGISTER", "filename": filename, "node_id": self.node_id})
                recv_frame(s)
            finally:
                s.close()
        except Exception:
            # best-effort
            pass

    def heartbeat_loop(self) -> None:
        while True:
            try:
                s = dial(self.master.host, self.master.port, timeout_s=5.0)
                try:
                    send_frame(
                        s,
                        {"type": "HEARTBEAT", "node_id": self.node_id, "host": self.host, "port": self.port},
                    )
                    recv_frame(s)
                finally:
                    s.close()
            except Exception:
                pass
            time.sleep(HEARTBEAT_INTERVAL_S)

    def _write_file_atomic(self, filename: str, data: bytes) -> None:
        final_path = safe_join(self.data_dir, filename)
        tmp_path = final_path.with_suffix(final_path.suffix + ".tmp")
        with open(tmp_path, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, final_path)

    def _read_file(self, filename: str) -> bytes:
        path = safe_join(self.data_dir, filename)
        with open(path, "rb") as f:
            return f.read()

    def handle(self, conn: socket.socket, addr: Tuple[str, int]) -> None:
        try:
            header, payload = recv_frame(conn)
            msg_type = header.get("type")

            if msg_type in ("PUT", "PUT_INTERNAL"):
                filename = str(header["filename"])
                expected_sha256 = header.get("sha256")
                if expected_sha256 and expected_sha256 != sha256_bytes(payload):
                    send_frame(conn, {"type": "ERROR", "error": "sha256_mismatch"})
                    return
                self._write_file_atomic(filename, payload)
                self._register_replica(filename)
                send_frame(conn, {"type": "OK"})
                return

            if msg_type == "GET":
                filename = str(header["filename"])
                data = self._read_file(filename)
                send_frame(conn, {"type": "GET_OK", "filename": filename, "sha256": sha256_bytes(data)}, data)
                return

            if msg_type == "REPAIR":
                filename = str(header["filename"])
                target = NodeAddr.from_dict(header["target"])
                try:
                    data = self._read_file(filename)
                except FileNotFoundError:
                    send_frame(conn, {"type": "ERROR", "error": "not_found"})
                    return
                try:
                    s = dial(target.host, target.port, timeout_s=5.0)
                    try:
                        send_frame(
                            s,
                            {"type": "PUT_INTERNAL", "filename": filename, "sha256": sha256_bytes(data)},
                            data,
                        )
                        recv_frame(s)
                    finally:
                        s.close()
                except Exception:
                    send_frame(conn, {"type": "ERROR", "error": "replicate_failed"})
                    return
                send_frame(conn, {"type": "OK"})
                return

            send_frame(conn, {"type": "ERROR", "error": f"unknown_type:{msg_type}"})
        except (ProtocolError, KeyError, ValueError, FileNotFoundError) as e:
            try:
                send_frame(conn, {"type": "ERROR", "error": str(e)})
            except Exception:
                pass
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def serve(self) -> None:
        threading.Thread(target=self.heartbeat_loop, daemon=True).start()

        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self.host, self.port))
        server.listen()
        print(f"[node {self.node_id}] listening on {self.host}:{self.port} data={self.data_dir}")

        while True:
            conn, addr = server.accept()
            t = threading.Thread(target=self.handle, args=(conn, addr), daemon=True)
            t.start()


def main() -> None:
    p = argparse.ArgumentParser(description="DFS storage node")
    p.add_argument("--master-host", default="127.0.0.1")
    p.add_argument("--master-port", type=int, default=9000)
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--data-dir", default=None)
    p.add_argument("--node-id", default=None)
    args = p.parse_args()

    node_id = args.node_id or f"node-{args.host}:{args.port}"
    data_dir = Path(args.data_dir or (Path(".") / "data" / f"node{args.port}"))
    server = NodeServer(
        node_id=node_id,
        host=args.host,
        port=args.port,
        data_dir=data_dir,
        master=NodeAddr(host=args.master_host, port=args.master_port),
    )
    server.serve()


if __name__ == "__main__":
    main()

