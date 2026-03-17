from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any, Dict, List

from .common import NodeAddr, ProtocolError, dial, recv_frame, send_frame, sha256_file


def allocate(master: NodeAddr, filename: str) -> List[Dict[str, Any]]:
    s = dial(master.host, master.port)
    try:
        send_frame(s, {"type": "ALLOCATE", "filename": filename})
        header, _ = recv_frame(s)
        if header.get("type") != "ALLOCATE_OK":
            raise RuntimeError(header.get("error") or "allocate_failed")
        return list(header["nodes"])
    finally:
        s.close()


def locate(master: NodeAddr, filename: str) -> List[Dict[str, Any]]:
    s = dial(master.host, master.port)
    try:
        send_frame(s, {"type": "LOCATE", "filename": filename})
        header, _ = recv_frame(s)
        if header.get("type") != "LOCATE_OK":
            raise RuntimeError(header.get("error") or "locate_failed")
        return list(header["nodes"])
    finally:
        s.close()


def upload(master: NodeAddr, local_path: Path, remote_name: str) -> None:
    try:
        data = local_path.read_bytes()
    except FileNotFoundError:
        raise SystemExit(
            f"Local file not found: {local_path} (cwd={Path.cwd()}). "
            "Use an absolute path or a correct relative path like .\\myfile.bin"
        )
    checksum = sha256_file(str(local_path))
    nodes = allocate(master, remote_name)
    if not nodes:
        raise RuntimeError("no_nodes_allocated")

    last_error: Exception | None = None
    ok = 0
    for n in nodes:
        addr = NodeAddr.from_dict(n)
        try:
            s = dial(addr.host, addr.port)
            try:
                send_frame(s, {"type": "PUT", "filename": remote_name, "sha256": checksum}, data)
                header, _ = recv_frame(s)
                if header.get("type") != "OK":
                    raise RuntimeError(header.get("error") or "put_failed")
                ok += 1
            finally:
                s.close()
        except Exception as e:
            last_error = e

    if ok == 0:
        raise RuntimeError(f"upload_failed: {last_error}")
    print(f"[client] uploaded {remote_name} to {ok}/{len(nodes)} nodes")


def download(master: NodeAddr, remote_name: str, out_path: Path) -> None:
    nodes = locate(master, remote_name)
    last_error: Exception | None = None
    for n in nodes:
        addr = NodeAddr.from_dict(n)
        try:
            s = dial(addr.host, addr.port)
            try:
                send_frame(s, {"type": "GET", "filename": remote_name})
                header, payload = recv_frame(s)
                if header.get("type") != "GET_OK":
                    raise RuntimeError(header.get("error") or "get_failed")
                out_path.write_bytes(payload)
                print(f"[client] downloaded {remote_name} from {addr.host}:{addr.port} -> {out_path}")
                return
            finally:
                s.close()
        except Exception as e:
            last_error = e
            continue
    raise RuntimeError(f"download_failed: {last_error}")


def main() -> None:
    p = argparse.ArgumentParser(description="DFS client")
    p.add_argument("--master-host", default="127.0.0.1")
    p.add_argument("--master-port", type=int, default=9000)
    sub = p.add_subparsers(dest="cmd", required=True)

    up = sub.add_parser("upload", help="upload a file")
    up.add_argument("--local-path", required=True)
    up.add_argument("--remote-name", required=True)

    dn = sub.add_parser("download", help="download a file")
    dn.add_argument("--remote-name", required=True)
    dn.add_argument("--out-path", required=True)

    args = p.parse_args()
    master = NodeAddr(host=args.master_host, port=args.master_port)

    if args.cmd == "upload":
        upload(master, Path(args.local_path), args.remote_name)
        return
    if args.cmd == "download":
        download(master, args.remote_name, Path(args.out_path))
        return
    raise SystemExit("unknown command")


if __name__ == "__main__":
    main()
