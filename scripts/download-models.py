#!/usr/bin/env python3
"""Download the 384-dim multilingual embedding model into ./models/ once.

Uses local huggingface_hub if installed; otherwise runs inside a temporary
python:3.11-slim Docker container so `make models` works on any clean machine.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPO_ID = os.environ.get(
    "EMBED_MODEL_REPO",
    "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
)
MODEL_DIR_NAME = os.environ.get(
    "EMBED_MODEL_NAME",
    "paraphrase-multilingual-MiniLM-L12-v2",
)
TARGET_DIR = ROOT / "models" / MODEL_DIR_NAME


def is_downloaded(path: Path) -> bool:
    if not path.is_dir():
        return False
    has_config = (path / "config.json").is_file()
    has_weights = any(
        (path / f).is_file()
        for f in ("model.safetensors", "pytorch_model.bin")
    )
    return has_config and has_weights


def download_local() -> bool:
    try:
        from huggingface_hub import snapshot_download  # type: ignore
    except ImportError:
        return False

    print(f"[models] Downloading {REPO_ID} -> {TARGET_DIR} (local huggingface_hub)...")
    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    snapshot_download(
        repo_id=REPO_ID,
        local_dir=str(TARGET_DIR),
        ignore_patterns=["*.onnx", "*.ot", "*.h5", "openvino/*", "onnx/*"],
    )
    return True


def download_via_docker() -> None:
    print(f"[models] Downloading {REPO_ID} -> {TARGET_DIR} via Docker python:3.11-slim...")
    TARGET_DIR.mkdir(parents=True, exist_ok=True)
    py_cmd = (
        "pip install --no-cache-dir -q huggingface_hub && "
        "python -c \"from huggingface_hub import snapshot_download; "
        f"snapshot_download(repo_id='{REPO_ID}', local_dir='/out', "
        "ignore_patterns=['*.onnx', '*.ot', '*.h5', 'openvino/*', 'onnx/*'])\""
    )
    cmd = [
        "docker",
        "run",
        "--rm",
        "-v",
        f"{TARGET_DIR.resolve()}:/out",
        "python:3.11-slim",
        "sh",
        "-c",
        py_cmd,
    ]
    subprocess.run(cmd, check=True)


def main() -> int:
    if is_downloaded(TARGET_DIR):
        print(f"[models] Already present: {TARGET_DIR}")
        return 0

    if not download_local():
        download_via_docker()

    if not is_downloaded(TARGET_DIR):
        print(f"[models] ERROR: Model download incomplete in {TARGET_DIR}", file=sys.stderr)
        return 1

    print(f"[models] Ready: {TARGET_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
