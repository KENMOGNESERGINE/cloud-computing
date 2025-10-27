import grpc
import storage_pb2
import storage_pb2_grpc
import os
import argparse
import time
from utils import chunk_file, ensure_folder, CHUNK_SIZE

NODE_DIR = "./node_data"
ensure_folder(NODE_DIR)

class StorageNode:
    def __init__(self, node_id: str, controller_addr: str = "localhost:50051"):
        self.node_id = node_id
        self.folder = os.path.join(NODE_DIR, node_id)
        ensure_folder(self.folder)
        self.channel = grpc.insecure_channel(controller_addr)
        self.stub = storage_pb2_grpc.StorageServiceStub(self.channel)
        try:
            ack = self.stub.RegisterNode(storage_pb2.NodeRequest(node_id=self.node_id))
            print(f"[Node {self.node_id}] {ack.message}")
        except grpc.RpcError as e:
            print(f"[Node {self.node_id}] Failed to register: {e.details()}")

    def _local_path(self, name: str) -> str:
        return os.path.join(self.folder, name)

    def create_file(self, name: str, size_bytes: int):
        path = self._local_path(name)
        with open(path, "wb") as f:
            f.write(os.urandom(size_bytes))
        print(f"[Node {self.node_id}] ✅ Created local file '{name}' ({size_bytes} bytes)")

    def upload_file(self, file_name: str):
        path = self._local_path(file_name)
        if not os.path.exists(path):
            print(f"[Node {self.node_id}] ❌ Local file not found: {file_name}")
            return

        chunks = list(chunk_file(path))
        total_chunks = len(chunks)

        def gen():
            for chunk_id, chunk_data in chunks:
                t0 = time.time()
                yield storage_pb2.FileUploadRequest(
                    node_id=self.node_id,
                    file_name=file_name,
                    file_size=os.path.getsize(path),
                    chunk_id=chunk_id,
                    total_chunks=total_chunks,
                    chunk_data=chunk_data
                )
                print(f"[Node {self.node_id}] ↑ chunk {chunk_id+1}/{total_chunks} prepared in {round(time.time()-t0,3)}s")

        t_start = time.time()
        try:
            resp = self.stub.UploadFile(gen())
            print(f"[Node {self.node_id}] ✅ Upload finished ({file_name}) in {round(time.time()-t_start,2)}s — {resp.message}")
        except grpc.RpcError as e:
            print(f"[Node {self.node_id}] ❌ Upload failed: {e.details()}")

    def download_file(self, file_name: str):
        try:
            cloud_files = self.stub.ListFiles(storage_pb2.Empty()).file_names
        except grpc.RpcError as e:
            print(f"[Node {self.node_id}] ❌ Failed to contact controller: {e.details()}")
            return

        if file_name not in cloud_files:
            print(f"[Node {self.node_id}] ❌ File not available online")
            return

        path = self._local_path(file_name)
        t_start = time.time()
        try:
            with open(path, "wb") as f:
                for chunk in self.stub.DownloadFile(storage_pb2.FileRequest(file_name=file_name)):
                    t0 = time.time()
                    f.write(chunk.data)
                    print(f"[Node {self.node_id}] ↓ chunk {chunk.chunk_id+1}/{chunk.total_chunks} in {round(time.time()-t0,3)}s")
            print(f"[Node {self.node_id}] ✅ Download finished ({file_name}) in {round(time.time()-t_start,2)}s")
        except grpc.RpcError as e:
            print(f"[Node {self.node_id}] ❌ Download failed: {e.details()}")

    def list_local_files(self):
        files = sorted(os.listdir(self.folder))
        if files:
            print(f"[Node {self.node_id}] Local files:")
            for f in files:
                print("  -", f)
        else:
            print(f"[Node {self.node_id}] No local file available")
        return files

    def list_cloud_files(self):
        try:
            resp = self.stub.ListFiles(storage_pb2.Empty())
            if resp.file_names:
                print(f"[Node {self.node_id}] ☁️ online files:")
                for f in sorted(resp.file_names):
                    print("  -", f)
            else:
                print(f"[Node {self.node_id}] ☁️ No files online")
            return resp.file_names
        except grpc.RpcError as e:
            print(f"[Node {self.node_id}] ❌ Failed to query cloud: {e.details()}")
            return []

    def disconnect_node(self):
        try:
            ack = self.stub.DisconnectNode(storage_pb2.NodeRequest(node_id=self.node_id))
            print(f"[Node {self.node_id}] {ack.message}")
        except grpc.RpcError as e:
            print(f"[Node {self.node_id}] Disconnect failed: {e.details()}")

# CLI
def run_cli(node: StorageNode):
    while True:
        print("\n=== Node Menu ===")
        print("1. Create File")
        print("2. Upload File")
        print("3. Download File")
        print("4. List Local Files")
        print("5. List Cloud Files")
        print("6. Exit")
        choice = input("Select an option: ").strip()
        if choice == "1":
            name = input("Filename: ").strip()
            size_kb = int(input("Size (KB): "))
            node.create_file(name, size_kb * 1024)
        elif choice == "2":
            name = input("Filename to upload: ").strip()
            node.upload_file(name)
        elif choice == "3":
            name = input("Filename to download: ").strip()
            node.download_file(name)
        elif choice == "4":
            node.list_local_files()
        elif choice == "5":
            node.list_cloud_files()
        elif choice == "6":
            print("[Node] Disconnecting from network...")
            node.disconnect_node()
            break
        else:
            print("❌ Invalid choice — try again")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Storage Node")
    parser.add_argument("--node", action="store_true")
    parser.add_argument("--node-id", type=str, required=True)
    args = parser.parse_args()
    if args.node:
        node = StorageNode(args.node_id)
        print(f"[Node {args.node_id}] Connecting... (controller at localhost:50051)")
        run_cli(node)
