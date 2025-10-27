# utils.py
import os
import hashlib

# 1 MB chunk size (adjust as desired)
CHUNK_SIZE = 1024 * 1024

def ensure_folder(path: str) -> None:
    """Create folder if it doesn't exist."""
    os.makedirs(path, exist_ok=True)

def chunk_file(file_path: str):
    """
    Yield (chunk_id, bytes) for the given file path.
    Chunk size is CHUNK_SIZE.
    """
    chunk_id = 0
    with open(file_path, "rb") as f:
        while True:
            data = f.read(CHUNK_SIZE)
            if not data:
                break
            yield chunk_id, data
            chunk_id += 1

def file_md5(path: str) -> str:
    """Return md5 hexdigest for file (useful for verifying)."""
    md5 = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            md5.update(chunk)
    return md5.hexdigest()
