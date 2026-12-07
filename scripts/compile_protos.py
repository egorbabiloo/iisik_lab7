#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
scripts/compile_protos.py
Compiles all .proto contracts from protos/ into Python modules under generated/
and rewrites relative imports for package compatibility.
"""

import glob
import os
import re
import sys

from grpc_tools import protoc

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PROTOS_DIR = os.path.join(BASE_DIR, "protos")
OUT_DIR = os.path.join(BASE_DIR, "generated")


def compile_all() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    proto_files = sorted(glob.glob(os.path.join(PROTOS_DIR, "*.proto")))
    if not proto_files:
        raise RuntimeError(f"No .proto files found in {PROTOS_DIR}")

    args = [
        "grpc_tools.protoc",
        f"-I{PROTOS_DIR}",
        f"--python_out={OUT_DIR}",
        f"--grpc_python_out={OUT_DIR}",
        *proto_files,
    ]
    exit_code = protoc.main(args)
    if exit_code != 0:
        raise RuntimeError(f"protoc failed with exit code {exit_code}")

    # Convert top-level `import X_pb2 as ...` into `from . import X_pb2 as ...`
    for grpc_file in glob.glob(os.path.join(OUT_DIR, "*_pb2_grpc.py")):
        with open(grpc_file, "r", encoding="utf-8") as f:
            content = f.read()
        updated = re.sub(
            r"^import ([a-zA-Z0-9_]+_pb2) as ",
            r"from . import \1 as ",
            content,
            flags=re.MULTILINE,
        )
        if updated != content:
            with open(grpc_file, "w", encoding="utf-8") as f:
                f.write(updated)

    print(f"Compiled {len(proto_files)} .proto contracts into {OUT_DIR}")


if __name__ == "__main__":
    compile_all()
