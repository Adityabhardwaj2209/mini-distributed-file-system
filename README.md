# Mini Distributed File System (Socket Programming)

This is a small, runnable distributed file system demo focused on:

- Upload / download files across nodes
- File replication (configurable replication factor)
- Fault tolerance (node heartbeats + client failover + master-driven replica repair)

Tech: Python (standard library), TCP sockets.

## Quick start (PowerShell)

On Windows, you can use the `py` launcher (or `python` if it’s on PATH).

Start a master:

```powershell
py -m dfs.master --host 127.0.0.1 --port 9000 --replication 2
```

Start a couple storage nodes (in separate terminals):

```powershell
py -m dfs.node --master-host 127.0.0.1 --master-port 9000 --host 127.0.0.1 --port 9101 --data-dir .\data\node9101
py -m dfs.node --master-host 127.0.0.1 --master-port 9000 --host 127.0.0.1 --port 9102 --data-dir .\data\node9102
py -m dfs.node --master-host 127.0.0.1 --master-port 9000 --host 127.0.0.1 --port 9103 --data-dir .\data\node9103
```

Upload a file:

```powershell
py -m dfs.client upload --master-host 127.0.0.1 --master-port 9000 --local-path .\myfile.bin --remote-name myfile.bin
```

Download a file:

```powershell
py -m dfs.client download --master-host 127.0.0.1 --master-port 9000 --remote-name myfile.bin --out-path .\downloaded.bin
```

## How it works (high level)

- Nodes send heartbeats to the master (`HEARTBEAT`) every few seconds.
- Client asks master where to place a file (`ALLOCATE`) or where to fetch it (`LOCATE`).
- Client uploads directly to `N` chosen nodes (`PUT`), where `N = replication factor`.
- If a node goes down, the client tries the next replica for downloads.
- The master detects dead nodes via heartbeat timeouts and triggers repair:
  - It instructs a surviving replica to copy the file to a new node (`REPAIR` → `REPLICATE`).

## Notes

- This is a learning/demo project: metadata is in-memory on the master and resets on restart.
- Filenames are treated as opaque keys; no directories, permissions, or chunking yet.
