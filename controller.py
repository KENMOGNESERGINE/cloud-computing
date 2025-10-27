import grpc
from concurrent import futures
import storage_pb2
import storage_pb2_grpc
import os, threading, time
from utils import ensure_folder, CHUNK_SIZE
from datetime import datetime

# ==== NEW IMPORTS ====
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, Response
import uvicorn
import threading

CLOUD_DIR = "./cloud_buckets"
ensure_folder(CLOUD_DIR)
REPLICATION_FACTOR = 2

metadata_lock = threading.Lock()
file_holders = {}     # filename -> set(node_id)
online_nodes = set()  # nodes currently online
download_logs = []    # list of dicts with download info
activity_logs = []    # chronological event log
file_metadata = {}    # filename -> {size, uploaded_by, created_at}

def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def log_event(event_type: str, message: str, **details):
    activity_logs.append({
        "time": now_str(),
        "type": event_type,
        "message": message,
        "details": details
    })

# ------------------------------
# gRPC CONTROLLER (same as yours)
# ------------------------------
class StorageController(storage_pb2_grpc.StorageServiceServicer):
    def __init__(self):
        self.replication_thread = threading.Thread(target=self.replication_monitor, daemon=True)
        self.replication_thread.start()

    def _bucket_path(self, node_id: str) -> str:
        bucket = os.path.join(CLOUD_DIR, node_id)
        ensure_folder(bucket)
        return bucket

    def RegisterNode(self, request, context):
        with metadata_lock:
            online_nodes.add(request.node_id)
            log_event("node.register", f"Node {request.node_id} registered online", node_id=request.node_id, online_count=len(online_nodes))
        print(f"[Controller] Node {request.node_id} registered online")
        return storage_pb2.Ack(ok=True, message=f"Node {request.node_id} registered")

    def DisconnectNode(self, request, context):
        with metadata_lock:
            online_nodes.discard(request.node_id)
            log_event("node.disconnect", f"Node {request.node_id} disconnected", node_id=request.node_id, online_count=len(online_nodes))
        print(f"[Controller] Node {request.node_id} disconnected")
        return storage_pb2.Ack(ok=True, message=f"Node {request.node_id} disconnected")

    def UploadFile(self, request_iterator, context):
        try:
            first = next(request_iterator)
        except StopIteration:
            return storage_pb2.FileUploadResponse(message="No chunks received")

        node_id, file_name = first.node_id, first.file_name
        with metadata_lock:
            online_nodes.add(node_id)
            log_event("file.upload.start", f"Receiving '{file_name}' from {node_id}", file=file_name, node=node_id, size=first.file_size, total_chunks=first.total_chunks)
        # Sanitize filename to avoid absolute paths or directory traversal
        safe_name = os.path.basename(first.file_name.replace("\\", "/"))

        bucket = self._bucket_path(node_id)
        dst_path = os.path.join(bucket, safe_name)

        with open(dst_path, "wb") as dst:
            dst.write(first.chunk_data)
            for chunk in request_iterator:
                dst.write(chunk.chunk_data)

        with metadata_lock:
            holders = file_holders.setdefault(safe_name, set())
            holders.add(node_id)
            file_metadata[safe_name] = {
                "size": first.file_size,
                "uploaded_by": node_id,
                "created_at": now_str()
            }

        self._replicate_now(safe_name)
        with metadata_lock:
            _holders_set = set(file_holders.get(safe_name, set()))
            _online_set = _holders_set & online_nodes
            _size = file_metadata.get(safe_name, {}).get("size", first.file_size)
            _holders_now = list(_holders_set)
            _online_now = list(_online_set)
        log_event(
            "file.upload",
            f"Stored '{file_name}' from {node_id}",
            file=file_name,
            uploaded_by=node_id,
            size=_size,
            holders=_holders_now,
            online_replicas=len(_online_now)
        )
        print(f"[Controller] Stored '{safe_name}' in {node_id}; holders={file_holders[safe_name]}")
        return storage_pb2.FileUploadResponse(message="Upload stored + replication attempted")

    def DownloadFile(self, request, context):
        file_name = os.path.basename(request.file_name.replace("\\", "/"))
        with metadata_lock:
            holders = file_holders.get(file_name, set()) & online_nodes
            if not holders:
                context.set_code(grpc.StatusCode.NOT_FOUND)
                context.set_details("No replicas online")
                return
            holder = next(iter(holders))

        path = os.path.join(self._bucket_path(holder), file_name)
        if not os.path.exists(path):
            return

        start_time, chunk_id = time.time(), 0
        total_chunks = (os.path.getsize(path) + CHUNK_SIZE - 1) // CHUNK_SIZE
        with open(path, "rb") as f:
            while True:
                data = f.read(CHUNK_SIZE)
                if not data:
                    break
                yield storage_pb2.FileChunk(chunk_id=chunk_id, total_chunks=total_chunks, data=data)
                chunk_id += 1

        elapsed = time.time() - start_time
        with metadata_lock:
            download_logs.append({
                "file": file_name,
                "from_node": holder,
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "chunks": total_chunks,
                "duration_sec": round(elapsed, 3)
            })
        log_event(
            "file.download",
            f"Downloaded '{file_name}' from {holder}",
            file=file_name,
            from_node=holder,
            chunks=total_chunks,
            duration_sec=round(elapsed, 3)
        )
        print(f"[Controller] Download logged: {file_name} from {holder}, {total_chunks} chunks, {elapsed:.2f}s")

    def ListFiles(self, request, context):
        with metadata_lock:
            visible = [f for f, holders in file_holders.items() if holders & online_nodes]
        return storage_pb2.FileListResponse(file_names=visible)

    def replication_monitor(self):
        while True:
            with metadata_lock:
                for file_name, holders in list(file_holders.items()):i
                active = holders & online_nodes
                if len(active) < REPLICATION_FACTOR:
                        need = REPLICATION_FACTOR - len(active)
                        candidates = list(online_nodes - holders)
                        if not candidates:
                            continue
                        src = next(iter(active))
                        src_path = os.path.join(self._bucket_path(src), file_name)
                        for nid in candidates[:need]:
                            dst_path = os.path.join(self._bucket_path(nid), file_name)
                            try:
                                with open(src_path, "rb") as s, open(dst_path, "wb") as d:
                                    d.write(s.read())
                                holders.add(nid)
                                print(f"[Controller] Replicated '{file_name}' from {src} → {nid}")
                                log_event(
                                    "replicate",
                                    f"Replicated '{file_name}' from {src} → {nid}",
                                    file=file_name,
                                    src=src,
                                    dst=nid,
                                    mode="background"
                                )
                            except Exception:
                                continue
            time.sleep(2)

    def _replicate_now(self, file_name: str):
        with metadata_lock:
            holders = file_holders.get(file_name, set()) & online_nodes
            if len(holders) >= REPLICATION_FACTOR:
                return
            candidates = list(online_nodes - holders)
            if not candidates:
                return
            src = next(iter(holders))
            src_path = os.path.join(self._bucket_path(src), file_name)
            for nid in candidates[:REPLICATION_FACTOR - len(holders)]:
                dst_path = os.path.join(self._bucket_path(nid), file_name)
                try:
                    with open(src_path, "rb") as s, open(dst_path, "wb") as d:
                        d.write(s.read())
                    file_holders[file_name].add(nid)
                    print(f"[Controller] Immediate replication '{file_name}' from {src} → {nid}")
                    log_event(
                        "replicate",
                        f"Replicated '{file_name}' from {src} → {nid}",
                        file=file_name,
                        src=src,
                        dst=nid,
                        mode="immediate"
                    )
                except Exception:
                    continue

# ------------------------------
# FASTAPI MONITORING DASHBOARD
# ------------------------------
app = FastAPI(title="Storage System Dashboard")

@app.get("/nodes")
def get_nodes():
    with metadata_lock:
        return {"online_nodes": list(online_nodes), "count": len(online_nodes)}

@app.get("/files")
def get_files():
    with metadata_lock:
        files = []
        for f, holders in file_holders.items():
            online = holders & online_nodes
            meta = file_metadata.get(f, {})
            files.append({
                "file": f,
                "size": meta.get("size"),
                "uploaded_by": meta.get("uploaded_by"),
                "created_at": meta.get("created_at"),
                "holders": list(holders),
                "online_holders": list(online),
                "replicas": len(holders),
                "online_replicas": len(online),
                "replication_ok": len(holders) >= REPLICATION_FACTOR
            })
        return {"replication_factor": REPLICATION_FACTOR, "files": files}

@app.get("/downloads")
def get_downloads():
    with metadata_lock:
        return {"downloads": download_logs}

@app.get("/events")
def get_events(limit: int = 200):
    with metadata_lock:
        return {"events": activity_logs[-limit:]}

@app.get("/state")
def get_state():
    with metadata_lock:
        files = []
        for f, holders in file_holders.items():
            online = holders & online_nodes
            meta = file_metadata.get(f, {})
            files.append({
                "file": f,
                "size": meta.get("size"),
                "uploaded_by": meta.get("uploaded_by"),
                "created_at": meta.get("created_at"),
                "holders": list(holders),
                "online_holders": list(online),
                "replicas": len(holders),
                "online_replicas": len(online),
                "replication_ok": len(holders) >= REPLICATION_FACTOR
            })
        return {
            "replication_factor": REPLICATION_FACTOR,
            "nodes": {"count": len(online_nodes), "list": list(online_nodes)},
            "files": files,
            "downloads": {"count": len(download_logs)}
        }

@app.get("/favicon.ico")
def favicon():
    return Response(status_code=204)

@app.get("/")
def dashboard():
    html = """
    <!doctype html>
    <html>
    <head>
        <meta charset=\"utf-8\" />
        <title>Storage System Dashboard</title>
        <style>
            body { font-family: Arial, sans-serif; margin: 20px; }
            h2 { margin-top: 30px; }
            table { border-collapse: collapse; width: 100%; margin: 8px 0; }
            th, td { border: 1px solid #ddd; padding: 6px 8px; font-size: 14px; }
            th { background: #f3f3f3; }
            .ok { color: #0a7; font-weight: bold; }
            .warn { color: #d70; font-weight: bold; }
            .badge { background: #eee; border-radius: 12px; padding: 2px 8px; font-size: 12px; }
            .meta { color: #666; font-size: 12px; }
            #lastUpdate { font-size: 12px; color: #666; }
            pre { background: #fafafa; padding: 8px; border: 1px solid #eee; }
        </style>
    </head>
    <body>
        <h1>Storage System Dashboard</h1>
        <div id=\"lastUpdate\"></div>

        <h2>Nodes <span id=\"nodeCount\" class=\"badge\"></span></h2>
        <ul id=\"nodes\"></ul>

        <h2>Files</h2>
        <table>
            <thead>
                <tr>
                    <th>File</th>
                    <th>Size</th>
                    <th>Uploaded By</th>
                    <th>Created</th>
                    <th>Replicas (Online)</th>
                    <th>Holders</th>
                    <th>Online Holders</th>
                    <th>Status</th>
                </tr>
            </thead>
            <tbody id=\"files\"></tbody>
        </table>

        <h2>Downloads <span id=\"dlCount\" class=\"badge\"></span></h2>
        <table>
            <thead>
                <tr>
                    <th>Time</th>
                    <th>File</th>
                    <th>From Node</th>
                    <th>Chunks</th>
                    <th>Duration (s)</th>
                </tr>
            </thead>
            <tbody id=\"downloads\"></tbody>
        </table>

        <h2>Events</h2>
        <table>
            <thead>
                <tr>
                    <th>Time</th>
                    <th>Type</th>
                    <th>Message</th>
                    <th>Details</th>
                </tr>
            </thead>
            <tbody id=\"events\"></tbody>
        </table>

        <script>
            async function refresh() {
                const [state, downloads, events] = await Promise.all([
                    fetch('/state').then(r => r.json()),
                    fetch('/downloads').then(r => r.json()),
                    fetch('/events?limit=300').then(r => r.json())
                ]);

                document.getElementById('lastUpdate').textContent = 'Last update: ' + new Date().toLocaleTimeString();

                // Nodes
                const nodes = document.getElementById('nodes');
                nodes.innerHTML = '';
                (state.nodes.list || []).sort().forEach(n => {
                    const li = document.createElement('li');
                    li.textContent = n;
                    nodes.appendChild(li);
                });
                document.getElementById('nodeCount').textContent = (state.nodes.count || 0) + ' online';

                // Files
                const filesTbody = document.getElementById('files');
                filesTbody.innerHTML = '';
                (state.files || []).forEach(f => {
                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td>${f.file}</td>
                        <td>${f.size ?? ''}</td>
                        <td>${f.uploaded_by ?? ''}</td>
                        <td>${f.created_at ?? ''}</td>
                        <td>${f.replicas} (${f.online_replicas})</td>
                        <td>${(f.holders || []).join(', ')}</td>
                        <td>${(f.online_holders || []).join(', ')}</td>
                        <td>${f.replication_ok ? '<span class="ok">OK</span>' : '<span class="warn">UNDER-REPLICATED</span>'}</td>
                    `;
                    filesTbody.appendChild(tr);
                });

                // Downloads
                const dlTbody = document.getElementById('downloads');
                dlTbody.innerHTML = '';
                (downloads.downloads || []).slice().reverse().forEach(d => {
                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td>${d.timestamp}</td>
                        <td>${d.file}</td>
                        <td>${d.from_node}</td>
                        <td>${d.chunks}</td>
                        <td>${d.duration_sec}</td>
                    `;
                    dlTbody.appendChild(tr);
                });
                document.getElementById('dlCount').textContent = (downloads.downloads || []).length + ' total';

                // Events
                const evTbody = document.getElementById('events');
                evTbody.innerHTML = '';
                (events.events || []).slice().reverse().forEach(e => {
                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td>${e.time}</td>
                        <td>${e.type}</td>
                        <td>${e.message}</td>
                        <td><pre>${JSON.stringify(e.details || {}, null, 2)}</pre></td>
                    `;
                    evTbody.appendChild(tr);
                });
            }

            refresh();
            setInterval(refresh, 2000);
        </script>
    </body>
    </html>
    """
    return HTMLResponse(content=html, status_code=200)

# ------------------------------
# RUN BOTH gRPC + WEB API
# ------------------------------
def serve_all():
    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    storage_pb2_grpc.add_StorageServiceServicer_to_server(StorageController(), grpc_server)
    grpc_server.add_insecure_port("[::]:50051")
    grpc_server.start()
    print("[Controller] gRPC running on :50051")

    # Run FastAPI in separate thread
    def run_api():
        uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)
    threading.Thread(target=run_api, daemon=True).start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        grpc_server.stop(0)

if __name__ == "__main__":
    serve_all()
