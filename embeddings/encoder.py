# /// script
# requires-python = ">=3.12,<3.14"
# dependencies = ["onnxruntime==1.32.0", "tokenizers==0.22.2", "numpy==2.6.0"]
# ///
"""Optional CPU-only local encoder. No model dependency in the database."""
import hashlib
import json
import os
import signal
import subprocess
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from urllib.request import urlopen

import numpy as np
from onnxruntime import InferenceSession, SessionOptions
from tokenizers import Tokenizer

MODEL = "sentence-transformers/all-MiniLM-L6-v2"
REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
ROOT = Path(os.getenv("MODEL_DIR", "data/minilm"))
ROOT.mkdir(parents=True, exist_ok=True)


def asset(name, digest):
    path = ROOT / Path(name).name
    def verify(file):
        if hashlib.file_digest(file, "sha256").hexdigest() != digest:
            raise ValueError(f"Invalid model asset {name}")

    if path.exists():
        with path.open("rb") as src:
            verify(src)
        return str(path)
    if "--local" in sys.argv or "--pipe" in sys.argv:
        raise RuntimeError("Run encoder.py --download first to provision the local model")
    # Each downloader verifies its own copy before publishing it atomically.
    with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
        pending = Path(tmp) / path.name
        with urlopen(f"https://huggingface.co/{MODEL}/resolve/{REVISION}/{name}", timeout=120) as src, pending.open("w+b") as dst:
            while block := src.read(1 << 20):
                dst.write(block)
            dst.seek(0)
            verify(dst)
        pending.replace(path)
    return str(path)


tokenizer = Tokenizer.from_file(asset("tokenizer.json", "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037"))
tokenizer.enable_truncation(max_length=256)
tokenizer.enable_padding()
model_path = asset("onnx/model.onnx", "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452")
if "--download" in sys.argv:
    sys.exit(0)
opts = SessionOptions()
opts.intra_op_num_threads = 2
opts.inter_op_num_threads = 1
opts.enable_cpu_mem_arena = False
opts.add_session_config_entry("session.intra_op.allow_spinning", "0")
model = InferenceSession(model_path, sess_options=opts, providers=["CPUExecutionProvider"])


def encode(inputs):
    rows = tokenizer.encode_batch(inputs, add_special_tokens=True)
    ids = np.array([r.ids for r in rows], dtype=np.int64)
    mask = np.array([r.attention_mask for r in rows], dtype=np.int64)
    hidden = model.run(None, {"input_ids": ids, "attention_mask": mask, "token_type_ids": np.zeros_like(ids)})[0]
    vectors = (hidden * mask[:, :, None].astype(np.float32)).sum(axis=1)
    vectors /= np.maximum(np.linalg.norm(vectors, axis=1, keepdims=True), 1e-12)
    return [{"index": n, "embedding": row.tolist()} for n, row in enumerate(vectors)]


def local(database, query):
    """Offline pipe to the native library. No HTTP, bind, or cloud credentials."""
    binary = Path(__file__).resolve().parents[1] / "target" / "release" / "linkedflow"
    cmd = [str(binary), database]
    count = 0
    with subprocess.Popen(cmd + ["embed-stdio", MODEL], text=True, encoding="utf8",
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as worker:
        for line in worker.stdout:
            batch = json.loads(line)
            if not batch:
                break
            vectors = [item["embedding"] for item in encode(batch)]
            print(json.dumps(vectors), file=worker.stdin, flush=True)
            count += len(batch)
        worker.stdin.close()
        if worker.wait() != 0:
            raise RuntimeError("local indexing failed")
    if query:
        payload = {"q": query, "mode": "hybrid", "embeddingModel": MODEL,
                   "embedding": encode([query])[0]["embedding"]}
        subprocess.run(cmd + ["query"], input=json.dumps(payload), text=True, check=True)
    else:
        print(json.dumps({"added": count}))


if sys.argv[1:] == ["--pipe"]:
    # One private request per line. Bucket by length to reduce padding,
    # then restore source order before pairing vectors with entity IDs.
    for line in sys.stdin:
        texts = json.loads(line)
        if not isinstance(texts, list) or not 1 <= len(texts) <= 100:
            raise ValueError("invalid batch size")
        if not all(isinstance(t, str) and len(t) <= 4096 for t in texts):
            raise ValueError("invalid embedding input")
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        output = [None] * len(texts)
        for start in range(0, len(order), 8):
            indices = order[start:start + 8]
            for i, item in zip(indices, encode([texts[n] for n in indices]), strict=True):
                output[i] = item["embedding"]
        print(json.dumps(output, separators=(",", ":")), flush=True)
    sys.exit(0)


if len(sys.argv) >= 3 and sys.argv[1] == "--local":
    local(sys.argv[2], " ".join(sys.argv[3:]))
    sys.exit(0)


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def do_GET(self):
        if self.path != "/ready":
            self.send_error(404)
            return
        self.send_response(204)
        self.end_headers()

    def do_POST(self):
        try:
            size = int(self.headers.get("Content-Length", 0))
            if self.path != "/v1/embeddings" or not 0 < size <= 512 * 1024:
                raise ValueError()
            body = json.loads(self.rfile.read(size))
            items = body["input"]
            if body["model"] != MODEL or not isinstance(items, list) or not 1 <= len(items) <= 16:
                raise ValueError()
            if not all(isinstance(x, str) and len(x) <= 4096 for x in items):
                raise ValueError()
            payload = json.dumps({"data": encode(items)}).encode()
        except (ValueError, KeyError, TypeError, RecursionError):
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


# Open the listener only after loading the model. Finish an in-flight request
# before exiting on SIGTERM, without calling shutdown from the serving thread.
stopping = False


def stop(*_):
    global stopping
    stopping = True


signal.signal(signal.SIGTERM, stop)
with HTTPServer((os.getenv("ENCODER_HOST", "127.0.0.1"), 7486), Handler) as server:
    server.timeout = 0.5
    while not stopping:
        server.handle_request()
