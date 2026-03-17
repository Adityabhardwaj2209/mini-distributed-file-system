from __future__ import annotations

import argparse
import random
import socket
import threading
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from .common import NodeAddr, ProtocolError, recv_frame, send_frame


HEARTBEAT_TIMEOUT_S = 12.0
REAPER_INTERVAL_S = 2.0


@dataclass
class NodeState:
    addr: NodeAddr
    node_id: str
    last_seen: float = field(default_factory=lambda: time.time())
    alive: bool = True


class MasterState:
    def __init__(self, replication: int):
        self.replication = replication
        self._lock = threading.RLock()
        self.nodes_by_id: Dict[str, NodeState] = {}
        self.files_to_nodes: Dict[str, Set[str]] = {}  # filename -> set(node_id)

    def upsert_node(self, node_id: str, addr: NodeAddr) -> None:
        with self._lock:
            st = self.nodes_by_id.get(node_id)
            if st is None:
                st = NodeState(addr=addr, node_id=node_id)
                self.nodes_by_id[node_id] = st
            else:
                st.addr = addr
                st.alive = True
            st.last_seen = time.time()

    def mark_dead_nodes(self) -> List[str]:
        now = time.time()
        dead: List[str] = []
        with self._lock:
            for node_id, st in self.nodes_by_id.items():
                if st.alive and (now - st.last_seen) > HEARTBEAT_TIMEOUT_S:
                    st.alive = False
                    dead.append(node_id)
        return dead

    def live_nodes(self) -> List[NodeState]:
        with self._lock:
            return [st for st in self.nodes_by_id.values() if st.alive]

    def choose_nodes_for_new_file(self) -> List[NodeState]:
        nodes = self.live_nodes()
        random.shuffle(nodes)
        return nodes[: min(self.replication, len(nodes))]

    def locate_file_nodes(self, filename: str) -> List[NodeState]:
        with self._lock:
            node_ids = list(self.files_to_nodes.get(filename, set()))
        out: List[NodeState] = []
        for node_id in node_ids:
            st = self.nodes_by_id.get(node_id)
            if st is not None and st.alive:
                out.append(st)
        random.shuffle(out)
        return out

    def register_replica(self, filename: str, node_id: str) -> None:
        with self._lock:
            self.files_to_nodes.setdefault(filename, set()).add(node_id)

    def remove_node_references(self, node_id: str) -> List[str]:
        affected: List[str] = []
        with self._lock:
            for filename, node_ids in self.files_to_nodes.items():
                if node_id in node_ids:
                    node_ids.remove(node_id)
                    affected.append(filename)
        return affected

    def files_needing_repair(self) -> List[str]:
        with self._lock:
            need: List[str] = []
            for filename, node_ids in self.files_to_nodes.items():
                live_count = 0
                for node_id in node_ids:
                    st = self.nodes_by_id.get(node_id)
                    if st is not None and st.alive:
                        live_count += 1
                if 0 < live_count < self.replication:
                    need.append(filename)
            return need

    def pick_repair_pair(self, filename: str) -> Optional[Tuple[NodeState, NodeState]]:
        sources = self.locate_file_nodes(filename)
        if not sources:
            return None
        sources_by_id = {s.node_id for s in sources}
        candidates = [n for n in self.live_nodes() if n.node_id not in sources_by_id]
        if not candidates:
            return None
        return sources[0], random.choice(candidates)


def handle_connection(conn: socket.socket, addr: Tuple[str, int], state: MasterState) -> None:
    try:
        header, payload = recv_frame(conn)
        msg_type = header.get("type")
        if msg_type == "HEARTBEAT":
            node_id = str(header["node_id"])
            host = str(header.get("host") or addr[0])
            port = int(header["port"])
            state.upsert_node(node_id=node_id, addr=NodeAddr(host=host, port=port))
            send_frame(conn, {"type": "OK"})
            return

        if msg_type == "ALLOCATE":
            filename = str(header["filename"])
            chosen = state.choose_nodes_for_new_file()
            if not chosen:
                send_frame(conn, {"type": "ERROR", "error": "no_live_nodes"})
                return
            send_frame(
                conn,
                {
                    "type": "ALLOCATE_OK",
                    "filename": filename,
                    "replication": state.replication,
                    "nodes": [n.addr.to_dict() | {"node_id": n.node_id} for n in chosen],
                },
            )
            return

        if msg_type == "LOCATE":
            filename = str(header["filename"])
            nodes = state.locate_file_nodes(filename)
            if not nodes:
                send_frame(conn, {"type": "ERROR", "error": "not_found"})
                return
            send_frame(
                conn,
                {
                    "type": "LOCATE_OK",
                    "filename": filename,
                    "nodes": [n.addr.to_dict() | {"node_id": n.node_id} for n in nodes],
                },
            )
            return

        if msg_type == "REGISTER":
            filename = str(header["filename"])
            node_id = str(header["node_id"])
            state.register_replica(filename=filename, node_id=node_id)
            send_frame(conn, {"type": "OK"})
            return

        send_frame(conn, {"type": "ERROR", "error": f"unknown_type:{msg_type}"})
    except (ProtocolError, KeyError, ValueError) as e:
        try:
            send_frame(conn, {"type": "ERROR", "error": str(e)})
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def repair_loop(state: MasterState) -> None:
    while True:
        dead = state.mark_dead_nodes()
        for node_id in dead:
            state.remove_node_references(node_id)

        # trigger repairs
        for filename in state.files_needing_repair():
            pair = state.pick_repair_pair(filename)
            if pair is None:
                continue
            source, target = pair
            try:
                with socket.create_connection((source.addr.host, source.addr.port), timeout=5.0) as s:
                    s.settimeout(10.0)
                    send_frame(
                        s,
                        {
                            "type": "REPAIR",
                            "filename": filename,
                            "target": target.addr.to_dict() | {"node_id": target.node_id},
                        },
                    )
                    recv_frame(s)  # ignore response
            except Exception:
                # best-effort; next loop will retry
                pass
        time.sleep(REAPER_INTERVAL_S)


def serve(host: str, port: int, replication: int) -> None:
    state = MasterState(replication=replication)
    threading.Thread(target=repair_loop, args=(state,), daemon=True).start()

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((host, port))
    server.listen()
    print(f"[master] listening on {host}:{port} (replication={replication})")

    while True:
        conn, addr = server.accept()
        t = threading.Thread(target=handle_connection, args=(conn, addr, state), daemon=True)
        t.start()


def main() -> None:
    p = argparse.ArgumentParser(description="DFS master (metadata + node registry)")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9000)
    p.add_argument("--replication", type=int, default=2)
    args = p.parse_args()
    if args.replication < 1:
        raise SystemExit("--replication must be >= 1")
    serve(args.host, args.port, args.replication)


if __name__ == "__main__":
    main()

