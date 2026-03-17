from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path


def wait_port(host: str, port: int, timeout_s: float = 10.0) -> None:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"timeout waiting for {host}:{port}")


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    tmp_root = root / ".tmp"
    tmp_root.mkdir(parents=True, exist_ok=True)
    host = "127.0.0.1"
    master_port = 9000
    node_ports = [9101, 9102, 9103]

    env = os.environ.copy()
    env["PYTHONPATH"] = str(root)

    procs: list[subprocess.Popen] = []
    try:
        procs.append(
            subprocess.Popen(
                [sys.executable, "-m", "dfs.master", "--host", host, "--port", str(master_port), "--replication", "2"],
                cwd=root,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
        )
        wait_port(host, master_port, timeout_s=10.0)

        for p in node_ports:
            data_dir = root / "data" / f"node{p}"
            procs.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        "-m",
                        "dfs.node",
                        "--master-host",
                        host,
                        "--master-port",
                        str(master_port),
                        "--host",
                        host,
                        "--port",
                        str(p),
                        "--data-dir",
                        str(data_dir),
                    ],
                    cwd=root,
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
            )
            wait_port(host, p, timeout_s=10.0)

        # give heartbeats time to register
        time.sleep(1.0)

        td = tmp_root / f"run-{int(time.time())}"
        td.mkdir(parents=True, exist_ok=True)
        try:
            src = td / "src.bin"
            dst = td / "dst.bin"
            src.write_bytes(os.urandom(256 * 1024))

            subprocess.check_call(
                [
                    sys.executable,
                    "-m",
                    "dfs.client",
                    "--master-host",
                    host,
                    "--master-port",
                    str(master_port),
                    "upload",
                    "--local-path",
                    str(src),
                    "--remote-name",
                    "src.bin",
                ],
                cwd=root,
                env=env,
            )

            subprocess.check_call(
                [
                    sys.executable,
                    "-m",
                    "dfs.client",
                    "--master-host",
                    host,
                    "--master-port",
                    str(master_port),
                    "download",
                    "--remote-name",
                    "src.bin",
                    "--out-path",
                    str(dst),
                ],
                cwd=root,
                env=env,
            )
            assert src.read_bytes() == dst.read_bytes(), "downloaded file mismatch"

            # basic failover: kill first node, ensure download still works
            procs[1].terminate()
            procs[1].wait(timeout=5)

            dst2 = td / "dst2.bin"
            subprocess.check_call(
                [
                    sys.executable,
                    "-m",
                    "dfs.client",
                    "--master-host",
                    host,
                    "--master-port",
                    str(master_port),
                    "download",
                    "--remote-name",
                    "src.bin",
                    "--out-path",
                    str(dst2),
                ],
                cwd=root,
                env=env,
            )
            assert src.read_bytes() == dst2.read_bytes(), "downloaded file mismatch after node failure"
        finally:
            # best-effort cleanup; keep artifacts if something has the directory open
            try:
                for p in td.glob("*"):
                    p.unlink(missing_ok=True)
                td.rmdir()
            except Exception:
                pass

        print("smoke_test: OK")
    finally:
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
        for p in reversed(procs):
            try:
                p.wait(timeout=5)
            except Exception:
                pass


if __name__ == "__main__":
    main()
