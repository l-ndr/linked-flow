"""Score a fresh Linux replay with GNU time. Write local measurements only."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from prepare import REV, SHA256, digest


def disk(root):
    stats = [p.stat() for p in root.rglob("*") if p.is_file()]
    return dict(file_bytes=sum(s.st_size for s in stats),
                allocated_bytes=sum(s.st_blocks * 512 for s in stats))


def run(data, binary, scratch, dataset, repack):
    db = scratch / "store.lfdb"
    timing = scratch / "peak"
    phases = {}

    def measure(name, *command):
        print(name, flush=True)
        start = time.monotonic()
        proc = subprocess.run(["/usr/bin/time", "-f", "%M", "-o", timing, *command],
                              cwd=data, check=True, stdout=subprocess.PIPE, text=True)
        phases[name] = dict(wall_s=round(time.monotonic() - start, 4),
                            peak_rss_kib=int(timing.read_text()))
        return [json.loads(s) for s in proc.stdout.splitlines()]

    def store(db):
        space = json.loads(subprocess.check_output([binary / "lf", db, "space"]))
        stats = json.loads(subprocess.check_output([binary / "lf", db, "stats"]))
        tables = space["table_bytes"]
        return dict(**disk(db), version=stats["version"], vectors=stats["vectors"],
                    body_bytes=space["local_segment_bytes"], runs=stats["posting_trees"],
                    packed=stats["packed_trees"], posting_bytes=tables["postings"],
                    preview_bytes=tables["recent_previews"],
                    vector_bytes=tables["vectors"] + tables["binary_pages"])

    driver = binary / "oasst"
    lf = binary / "lf"
    loaded, checks = measure("load", driver, "load", db)
    fresh = store(db)
    measure("compact", lf, db, "compact")
    partial = store(db)
    added, = measure("complete", driver, "complete", db)
    measure("compact_full", lf, db, "compact")
    verified, = measure("verify", lf, db, "verify")
    full = store(db)
    if verified["verified"] != dataset["events"] or full["vectors"] != dataset["events"]:
        raise ValueError("Incomplete replay")
    queries = measure("query", driver, "query", db)
    result = dict(dataset=dataset, phases=phases, load=loaded, checks=checks, fresh=fresh,
                  initial_compacted=partial, enrichment=added, full=full, queries=queries)
    if repack:
        dest = scratch / "copy.lfdb"
        measure("repack", lf, db, "repack", dest)
        result["repacked"] = store(dest)
        copied = measure("query_copy", driver, "query", dest)
        compare(result, dict(dataset=dataset, queries=copied))
        print("Identical ranked entity IDs after repack")
    return result


def compare(a, b):
    if a["dataset"] != b["dataset"]:
        raise ValueError("Different input or embedding matrix")

    def rankings(result):
        return {q["operation"]: q["ordered"] for q in result["queries"]}

    if rankings(a) != rankings(b):
        raise ValueError("Ranked entity IDs differ")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("binaries", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--reference", type=Path)
    parser.add_argument("--repack", action="store_true")
    args = parser.parse_args()
    data = args.dataset.resolve()
    meta = json.loads((data / "dataset.json").read_text())
    dataset = dict(revision=REV, source_sha256=SHA256, events=87285, text_bytes=47485534)
    for file, key in [("input.jsonl", "input_sha256"), ("matrix.f32", "matrix_sha256")]:
        dataset[key] = digest(data / file)
    if dataset != meta:
        raise ValueError("Dataset manifest or checksum mismatch")
    if args.output.exists():
        parser.error("Select a new output file")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(dir=data) as tmp:
        result = run(data, args.binaries.resolve(), Path(tmp), dataset, args.repack)
    if args.reference:
        compare(json.loads(args.reference.read_text()), result)
        print("Identical ordered entity IDs for every search mode")
    with args.output.open("x") as out:
        print(json.dumps(result, indent=2), file=out)


if __name__ == "__main__":
    main()
