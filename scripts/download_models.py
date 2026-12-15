"""Download the 384-dim multilingual embedding model into ./models (idempotent)."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODEL_REPO = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
MODEL_DIR = ROOT / "models" / "paraphrase-multilingual-MiniLM-L12-v2"


def is_model_present(model_dir: Path) -> bool:
    has_config = (model_dir / "config.json").is_file()
    has_weights = (model_dir / "model.safetensors").is_file() or (
        model_dir / "pytorch_model.bin"
    ).is_file()
    return has_config and has_weights


def download_model() -> None:
    if is_model_present(MODEL_DIR):
        print(f"[models] Already present at {MODEL_DIR}; skipping download.")
        return

    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    try:
        from huggingface_hub import snapshot_download
    except ImportError:
        print(
            "[models] ERROR: huggingface_hub is not installed. "
            "Install it with: pip install huggingface_hub",
            file=sys.stderr,
        )
        sys.exit(1)

    print(f"[models] Downloading {MODEL_REPO} -> {MODEL_DIR} ...")
    snapshot_download(
        repo_id=MODEL_REPO,
        local_dir=str(MODEL_DIR),
        ignore_patterns=["*.msgpack", "*.h5", "*.ot", "openvino/*", "onnx/*"],
    )
    print(f"[models] Download complete: {MODEL_DIR}")


if __name__ == "__main__":
    download_model()
