"""Build a deterministic, parent-first OASST1 replay outside the source tree."""

import collections
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
from urllib.request import urlopen

REV = "fdf72ae0827c1cda404aff25b6603abec9e3399b"
URL = f"https://huggingface.co/datasets/OpenAssistant/oasst1/resolve/{REV}/2023-04-12_oasst_ready.messages.jsonl.gz"
SHA256 = "286a6e9a5a413b3272ae9c0b5a20d327983dea1c24342ae28cb244a6da65185c"
ENCODER = Path(__file__).resolve().parents[3] / "embeddings" / "encoder.py"


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def messages(source):
    if not source.exists():
        with urlopen(URL, timeout=120) as stream, source.open("xb") as dest:
            shutil.copyfileobj(stream, dest)
    if digest(source) != SHA256:
        raise ValueError("Unexpected OASST1 checksum. Remove the incomplete download.")
    children = collections.defaultdict(list)
    rows = {}
    with gzip.open(source) as lines:
        for item in map(json.loads, lines):
            if item["deleted"]:
                continue
            key = item["message_id"]
            parent = item.get("parent_id")
            children[parent].append(key)
            kind = "user" if item["role"] == "prompter" else "assistant"
            rows[key] = dict(id=key, parent=parent, tree=item["message_tree_id"],
                             date=item["created_date"], lang=item["lang"],
                             kind=kind, body=item["text"])
    ordered = []
    level = children[None]
    while level:
        ordered.extend(level)
        level = [kid for key in level for kid in children[key]]
    if len(ordered) != 87285:
        raise ValueError("Unexpected message count")
    selected = set(random.Random(2027).sample(ordered, 12000))
    return [dict(rows[k], vector=k in selected) for k in ordered]


def encode(rows, path):
    # Use identical batches for every engine. Save one dense matrix in replay order.
    cmd = ["uv", "run", "--offline", "--python", "3.12", str(ENCODER), "--pipe"]
    with path.open("xb") as dst, subprocess.Popen(
        cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        env=dict(os.environ, TOKENIZERS_PARALLELISM="false")
    ) as worker:
        for initial in (True, False):
            indices = [i for i, row in enumerate(rows) if row["vector"] == initial]
            for start in range(0, len(indices), 96):
                group = indices[start:start + 96]
                texts = [rows[i]["body"][:160] for i in group]
                print(json.dumps(texts), file=worker.stdin, flush=True)
                vectors = json.loads(worker.stdout.readline())
                for i, vector in zip(group, vectors, strict=True):
                    dst.seek(i * 384 * 4)
                    dst.write(struct.pack("<384f", *vector))
                if start % 4800 == 0:
                    print(f"Encoded {start + len(group)} of {len(indices)}", flush=True)
        worker.stdin.close()
        if worker.wait():
            raise RuntimeError("MiniLM encoding failed")


def main(root):
    os.umask(0o077)
    root.mkdir(exist_ok=True, parents=True)
    data = root / "input.jsonl"
    vectors = root / "matrix.f32"
    marker = root / "dataset.json"
    if any(path.exists() for path in [marker, data, vectors]):
        raise FileExistsError("Use a fresh dataset directory")
    rows = messages(root / "ready.messages.jsonl.gz")
    with data.open("x", encoding="utf-8") as f:
        for row in rows:
            print(json.dumps(row, ensure_ascii=False), file=f)
    encode(rows, vectors)
    manifest = dict(revision=REV, source_sha256=SHA256,
                    input_sha256=digest(data), matrix_sha256=digest(vectors),
                    events=len(rows), text_bytes=sum(len(r["body"].encode()) for r in rows))
    with marker.open("x") as f:
        print(json.dumps(manifest, indent=2), file=f)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: prepare.py DATA_DIRECTORY")
    main(Path(sys.argv[1]))
