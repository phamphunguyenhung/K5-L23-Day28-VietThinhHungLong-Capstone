#!/usr/bin/env python3
"""Day 28 Capstone - Security & Repository Hygiene Audit.

Checks:
1. Working tree, staged diff, and full git history for leaked secrets
   (sk-or-, sk-ant-, sk-proj-, AWS/Slack/GitHub/Google keys, JWTs, private keys, hardcoded passwords).
2. .env and .llm.env are gitignored and NOT tracked in git.
3. All docker-compose / compose YAML files bind published ports to 127.0.0.1.
4. Sandbox runner enforces strict container isolation flags.
5. Agent API and shared/auth.py enforce identical RBAC tool matrices, HS256 JWT, and HITL interrupt.
Exits non-zero if any issue is found.
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]

SECRET_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("OpenRouter key", re.compile(r"sk-or-[A-Za-z0-9_\-]{10,}")),
    ("Anthropic key", re.compile(r"sk-ant-[A-Za-z0-9_\-]{10,}")),
    ("OpenAI key", re.compile(r"sk-proj-[A-Za-z0-9_\-]{10,}")),
    ("Private key", re.compile(r"BEGIN (?:RSA |EC |OPENSSH |DSA |PGP )?PRIVATE KEY")),
    ("GitHub PAT", re.compile(r"ghp_[A-Za-z0-9]{20,}")),
    ("Google API key", re.compile(r"AIza[0-9A-Za-z_\-]{25,}")),
    ("AWS Access Key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("Slack Token", re.compile(r"\bxox[baprs]-[A-Za-z0-9\-]{10,}\b")),
    (
        "Hardcoded JWT",
        re.compile(r"eyJ[A-Za-z0-9_\-]{10,}\.eyJ[A-Za-z0-9_\-]{10,}\.[A-Za-z0-9_\-]{10,}"),
    ),
    (
        "Hardcoded password/secret",
        re.compile(
            r"""(?i)\b(?:password|passwd|jwt_secret|master_key|api_key)\s*[:=]\s*['"](?!\$\{)([^'"${}<>\s]{8,})['"]"""
        ),
    ),
]

SKIP_DIRS = {
    ".git",
    ".venv",
    "__pycache__",
    "node_modules",
    "models",
    "pgdata",
    "minio_data",
    "qdrant_data",
    "kafka_data",
    "clickhouse_data",
    ".work",
}

SKIP_FILES = {
    ".env",
    ".llm.env",
    "security_audit.py",
    "test_agent_api.py",
    "test_sandbox_runner.py",
    "SUBMISSION.md",
    "ACCEPTANCE.md",
}

TEXT_EXTENSIONS = {
    ".py", ".yml", ".yaml", ".json", ".md", ".txt", ".env", ".example",
    ".sh", ".ps1", ".sql", ".toml", ".ini", ".cfg", ".conf", ".dockerfile",
}


def run_git(args: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )


def scan_text(label: str, text: str, findings: list[str]) -> None:
    for line_no, line in enumerate(text.splitlines(), 1):
        for pat_name, pat in SECRET_PATTERNS:
            if pat.search(line):
                # Ignore obvious placeholder examples
                if any(ph in line.lower() for ph in ("changeme", "example", "placeholder", "your_", "<secret", "<key")):
                    continue
                findings.append(f"[{pat_name}] {label}:{line_no}")


def audit_working_tree(findings: list[str]) -> None:
    for path in ROOT_DIR.rglob("*"):
        if not path.is_file():
            continue
        if any(part in SKIP_DIRS for part in path.parts):
            continue
        if path.name in SKIP_FILES:
            continue
        if path.suffix.lower() not in TEXT_EXTENSIONS and path.name != "Dockerfile" and path.name != "Makefile":
            continue
        try:
            content = path.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        rel = path.relative_to(ROOT_DIR).as_posix()
        scan_text(f"working:{rel}", content, findings)


def audit_git_staged_and_history(findings: list[str]) -> None:
    if not (ROOT_DIR / ".git").exists():
        print("[WARN] No .git directory found; skipping git staged/history checks.")
        return

    # Check if repo has at least one commit
    head_check = run_git(["rev-parse", "--verify", "HEAD"])
    has_commits = head_check.returncode == 0

    # Staged diff
    staged = run_git(["diff", "--cached", "--unified=0"])
    if staged.returncode == 0 and staged.stdout:
        added_lines = "\n".join(
            ln[1:] for ln in staged.stdout.splitlines() if ln.startswith("+") and not ln.startswith("+++")
        )
        scan_text("git:staged", added_lines, findings)

    # Full history
    if has_commits:
        hist = run_git(["log", "--all", "-p", "--unified=0"])
        if hist.returncode == 0 and hist.stdout:
            current_file = "unknown"
            for ln in hist.stdout.splitlines():
                if ln.startswith("+++ b/"):
                    current_file = ln[6:]
                elif ln.startswith("+") and not ln.startswith("+++"):
                    if Path(current_file).name in SKIP_FILES:
                        continue
                    for pat_name, pat in SECRET_PATTERNS:
                        if pat.search(ln[1:]):
                            if any(ph in ln.lower() for ph in ("changeme", "example", "placeholder", "your_")):
                                continue
                            findings.append(f"[{pat_name}] git-history:{current_file}")

    # .env and .llm.env must be gitignored and untracked
    for env_name in (".env", ".llm.env"):
        ls = run_git(["ls-files", env_name])
        if ls.stdout.strip():
            findings.append(f"[Tracked secret file] {env_name} is tracked in git!")
        ign = run_git(["check-ignore", "-q", env_name])
        if ign.returncode != 0:
            findings.append(f"[Gitignore missing] {env_name} is NOT ignored by .gitignore!")


def audit_compose_ports(findings: list[str]) -> None:
    compose_files = [
        p for p in ROOT_DIR.glob("*compose*.y*ml") if p.is_file()
    ]
    if not compose_files:
        print("[WARN] No compose YAML files found at repo root.")
        return

    port_line_re = re.compile(r"""^\s*-\s*['"]?([^'"#\s]+)['"]?""")
    in_ports = False
    ports_indent = -1

    for cf in compose_files:
        rel = cf.relative_to(ROOT_DIR).as_posix()
        lines = cf.read_text(encoding="utf-8", errors="ignore").splitlines()
        for idx, line in enumerate(lines, 1):
            stripped = line.lstrip()
            if not stripped or stripped.startswith("#"):
                continue
            indent = len(line) - len(stripped)
            if stripped.startswith("ports:"):
                in_ports = True
                ports_indent = indent
                continue
            if in_ports:
                if indent <= ports_indent and not stripped.startswith("-"):
                    in_ports = False
                    continue
                m = port_line_re.match(line)
                if m:
                    spec = m.group(1)
                    if not spec.startswith("127.0.0.1:"):
                        findings.append(
                            f"[Unbound host port] {rel}:{idx} publishes '{spec}' without 127.0.0.1:"
                        )


def audit_sandbox_hardening(findings: list[str]) -> None:
    sandbox_file = ROOT_DIR / "services" / "sandbox-runner" / "app.py"
    if not sandbox_file.is_file():
        findings.append("[Sandbox missing] services/sandbox-runner/app.py not found")
        return
    src = sandbox_file.read_text(encoding="utf-8")
    required_markers = [
        ('"network_disabled": True', "network_disabled=True"),
        ('"network_mode": "none"', 'network_mode="none"'),
        ('"read_only": True', "read_only=True"),
        ('"cap_drop": ["ALL"]', 'cap_drop=["ALL"]'),
        ("no-new-privileges:true", "no-new-privileges:true"),
        ('"pids_limit":', "pids_limit"),
        ('"mem_limit":', "mem_limit"),
        ('"user": "65534:65534"', "non-root user 65534:65534"),
        ("noexec", "tmpfs noexec"),
        ("hmac.compare_digest", "constant-time token verification"),
    ]
    for marker, label in required_markers:
        if marker not in src:
            findings.append(f"[Sandbox hardening] services/sandbox-runner/app.py missing {label}")


def _extract_tool_roles_from_ast(py_path: Path) -> dict[str, set[str]] | None:
    tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
    for node in tree.body:
        target_name = None
        value_node = None
        if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            target_name = node.target.id
            value_node = node.value
        elif isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            target_name = node.targets[0].id
            value_node = node.value
        if target_name == "TOOL_ROLES" and isinstance(value_node, ast.Dict):
            result: dict[str, set[str]] = {}
            for k_node, v_node in zip(value_node.keys, value_node.values):
                if not isinstance(k_node, ast.Constant) or not isinstance(k_node.value, str):
                    continue
                roles: set[str] = set()
                if isinstance(v_node, ast.Set):
                    roles = {e.value for e in v_node.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)}
                elif isinstance(v_node, ast.Call) and v_node.args and isinstance(v_node.args[0], (ast.Set, ast.List, ast.Tuple)):
                    roles = {
                        e.value
                        for e in v_node.args[0].elts
                        if isinstance(e, ast.Constant) and isinstance(e.value, str)
                    }
                result[k_node.value] = roles
            return result
    return None


def audit_rbac_and_auth_parity(findings: list[str]) -> None:
    shared_auth = ROOT_DIR / "shared" / "auth.py"
    agent_app = ROOT_DIR / "services" / "agent-api" / "app.py"
    if not shared_auth.is_file() or not agent_app.is_file():
        findings.append("[Auth/RBAC] Missing shared/auth.py or services/agent-api/app.py")
        return

    shared_roles = _extract_tool_roles_from_ast(shared_auth)
    agent_roles = _extract_tool_roles_from_ast(agent_app)
    if shared_roles is None or agent_roles is None:
        findings.append("[Auth/RBAC] Could not parse TOOL_ROLES in shared/auth.py or services/agent-api/app.py")
    elif shared_roles != agent_roles:
        findings.append(
            f"[RBAC drift] TOOL_ROLES mismatch between shared/auth.py and services/agent-api/app.py: "
            f"shared={shared_roles} vs agent={agent_roles}"
        )

    src = agent_app.read_text(encoding="utf-8")
    for marker, label in (
        ('algorithms=["HS256"]', "HS256 algorithm pinning"),
        ('issuer=JWT_ISSUER', "JWT issuer verification"),
        ('"iss"', "required iss claim"),
        ("interrupt(", "HITL interrupt gate"),
        ("_redact_secrets(", "output secret redaction"),
        ("_wrap_untrusted_tool_output(", "untrusted tool data framing"),
    ):
        if marker not in src:
            findings.append(f"[Agent security] services/agent-api/app.py missing {label}")


def main() -> int:
    findings: list[str] = []
    audit_working_tree(findings)
    audit_git_staged_and_history(findings)
    audit_compose_ports(findings)
    audit_sandbox_hardening(findings)
    audit_rbac_and_auth_parity(findings)

    if findings:
        print(f"Security audit FAILED with {len(findings)} issue(s):")
        for f in findings:
            print(f"  - {f}")
        return 1

    print(
        "Security audit PASSED: 0 leaked secrets, .env/.llm.env ignored, "
        "compose ports bound to 127.0.0.1, sandbox hardened, RBAC/JWT/HITL verified."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
