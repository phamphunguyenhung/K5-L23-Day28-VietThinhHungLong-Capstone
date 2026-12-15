"""Initialize .env and .llm.env from .env.example without overwriting existing files."""

from __future__ import annotations

import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_EXAMPLE = ROOT / ".env.example"
ENV_FILE = ROOT / ".env"
LLM_ENV_FILE = ROOT / ".llm.env"

NON_SECRET_EMPTY_KEYS = {"LLM_API_KEY", "LLM_MODEL"}


def _chmod_600(path: Path) -> None:
    if os.name != "nt":
        os.chmod(path, 0o600)


def init_env() -> None:
    if ENV_FILE.exists():
        print(f"[init-env] {ENV_FILE.name} already exists; skipping (idempotent).")
    else:
        if not ENV_EXAMPLE.exists():
            raise FileNotFoundError(f"Missing template: {ENV_EXAMPLE}")
        lines_out: list[str] = []
        for raw_line in ENV_EXAMPLE.read_text(encoding="utf-8").splitlines():
            stripped = raw_line.strip()
            if not stripped or stripped.startswith("#") or "=" not in raw_line:
                lines_out.append(raw_line)
                continue
            key, _, val = raw_line.partition("=")
            key_clean = key.strip()
            if val.strip() == "" and key_clean not in NON_SECRET_EMPTY_KEYS:
                lines_out.append(f"{key_clean}={secrets.token_hex(16)}")
            else:
                lines_out.append(raw_line)
        ENV_FILE.write_text("\n".join(lines_out) + "\n", encoding="utf-8")
        _chmod_600(ENV_FILE)
        print(f"[init-env] Created {ENV_FILE.name} with random 32-char hex secrets.")

    if LLM_ENV_FILE.exists():
        print(f"[init-env] {LLM_ENV_FILE.name} already exists; skipping.")
    else:
        template = (
            "# Provider API keys for LiteLLM (DO NOT COMMIT)\n"
            "# Example for OpenRouter / OpenAI / Anthropic:\n"
            "# OPENROUTER_API_KEY=\n"
            "# OPENAI_API_KEY=\n"
            "# ANTHROPIC_API_KEY=\n"
            "LLM_API_KEY=\n"
            "LLM_MODEL=\n"
        )
        LLM_ENV_FILE.write_text(template, encoding="utf-8")
        _chmod_600(LLM_ENV_FILE)
        print(f"[init-env] Created {LLM_ENV_FILE.name} template. Fill in your LLM API key.")


if __name__ == "__main__":
    init_env()
