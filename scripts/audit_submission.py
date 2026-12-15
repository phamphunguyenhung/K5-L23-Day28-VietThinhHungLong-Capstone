#!/usr/bin/env python3
"""Day 28 Capstone - Submission Readiness & Security Audit Script.

Audits all deliverables required by SUBMISSION.md:
  - Core docs & configs: README.md, TEAM.md, Makefile, compose.yaml, .env.example
  - Services, Dockerfiles, SQL init scripts, Airflow DAGs, YAML contracts
  - Acceptance & security test suites, evidence/, submission/REPORT.md
  - Docker compose hardening: 127.0.0.1 host bindings, mem_limit, healthchecks
  - Secret hygiene: .env / .llm.env gitignored & untracked, no leaked keys
  - Git history check: commits present and contributor distribution
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT_DIR = Path(__file__).resolve().parents[1]

REQUIRED_FILES = [
    "README.md",
    "TEAM.md",
    "Makefile",
    "compose.yaml",
    ".env.example",
    ".gitignore",
    "contracts/silver_contract.yaml",
    "infra/litellm/config.yaml",
    "infra/prometheus/prometheus.yml",
    "infra/prometheus/slo.yaml",
    "shared/auth.py",
    "tests/run_acceptance.py",
    "tests/run_hidden_variants.py",
    "tests/security_audit.py",
    "scripts/demo_e2e.py",
    "scripts/audit_submission.py",
    "docs/COLLABORATION_GUIDE.md",
    "submission/REPORT.md",
]

REQUIRED_SERVICES = [
    "agent-api",
    "mcp-data",
    "mcp-knowledge",
    "mcp-actions",
    "pipeline",
    "research-agent",
    "sandbox-runner",
]

SECRET_PATTERNS = [
    re.compile(r"sk-or-v1-[A-Za-z0-9]{16,}"),
    re.compile(r"sk-ant-[A-Za-z0-9\-_]{16,}"),
    re.compile(r"sk-proj-[A-Za-z0-9\-_]{16,}"),
    re.compile(r"-----BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY-----"),
]

EXCLUDED_SCAN_DIRS = {".git", "__pycache__", "models", ".venv", "node_modules"}
EXCLUDED_SCAN_FILES = {".env", ".llm.env", "SUBMISSION.md", "audit_submission.py"}


class AuditResult:
    def __init__(self) -> None:
        self.passes: list[str] = []
        self.warnings: list[str] = []
        self.failures: list[str] = []

    def ok(self, msg: str) -> None:
        self.passes.append(msg)
        print(f"  [PASS] {msg}")

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)
        print(f"  [WARN] {msg}")

    def fail(self, msg: str) -> None:
        self.failures.append(msg)
        print(f"  [FAIL] {msg}")


def check_required_files(res: AuditResult) -> None:
    print("\n1. Required Deliverables Check")
    for rel in REQUIRED_FILES:
        path = ROOT_DIR / rel
        if path.is_file() and path.stat().st_size > 0:
            res.ok(f"Exists: {rel}")
        else:
            res.fail(f"Missing or empty: {rel}")

    for svc in REQUIRED_SERVICES:
        app_py = ROOT_DIR / "services" / svc / "app.py"
        dockerfile = ROOT_DIR / "services" / svc / "Dockerfile"
        if app_py.is_file() and dockerfile.is_file():
            res.ok(f"Service complete: services/{svc}/(app.py, Dockerfile)")
        else:
            res.fail(f"Service incomplete: services/{svc}/")

    sql_files = list((ROOT_DIR / "infra" / "postgres" / "init").glob("*.sql"))
    if sql_files:
        res.ok(f"Postgres SQL init scripts found ({len(sql_files)} files)")
    else:
        res.fail("No SQL files in infra/postgres/init/")

    dag_files = list((ROOT_DIR / "infra" / "airflow" / "dags").glob("*.py"))
    if dag_files:
        res.ok(f"Airflow DAGs found ({len(dag_files)} files)")
    else:
        res.fail("No Airflow DAG .py files in infra/airflow/dags/")


def check_makefile_and_report(res: AuditResult) -> None:
    print("\n2. Makefile & Report Structure Check")
    makefile_txt = (ROOT_DIR / "Makefile").read_text(encoding="utf-8")
    for target in ("models:", "up:", "test:", "verify:", "stop:", "status:"):
        if target in makefile_txt:
            res.ok(f"Makefile target present: {target[:-1]}")
        else:
            res.fail(f"Makefile missing target: {target[:-1]}")

    report_path = ROOT_DIR / "submission" / "REPORT.md"
    if report_path.is_file():
        report_txt = report_path.read_text(encoding="utf-8")
        missing_sections = [str(i) for i in range(1, 12) if f"## {i}." not in report_txt]
        if not missing_sections:
            res.ok("submission/REPORT.md contains all sections 1..11")
        else:
            res.fail(f"submission/REPORT.md missing sections: {', '.join(missing_sections)}")
        if "[PENDING_RUNTIME_MEASUREMENT]" in report_txt:
            res.warn("submission/REPORT.md still has [PENDING_RUNTIME_MEASUREMENT] placeholders (populate after live run)")


def check_compose_hardening(res: AuditResult) -> None:
    print("\n3. Docker Compose Hardening Check (127.0.0.1, mem_limit, healthcheck)")
    compose_data = yaml.safe_load((ROOT_DIR / "compose.yaml").read_text(encoding="utf-8"))
    services = compose_data.get("services", {})
    if not services:
        res.fail("compose.yaml has no services")
        return

    res.ok(f"compose.yaml defines {len(services)} services")
    for name, svc in services.items():
        if not svc.get("mem_limit"):
            res.fail(f"compose service '{name}' missing mem_limit")
        for port in svc.get("ports", []):
            port_str = str(port)
            if not port_str.startswith("127.0.0.1:"):
                res.fail(f"compose service '{name}' port not bound to 127.0.0.1: {port_str}")
        if name != "register-cdc" and not svc.get("healthcheck"):
            res.warn(f"compose service '{name}' missing healthcheck")

    res.ok("Checked all compose port bindings and mem_limit entries")


def check_secrets_and_gitignore(res: AuditResult) -> None:
    print("\n4. Secret Hygiene & .gitignore Check")
    gitignore_txt = (ROOT_DIR / ".gitignore").read_text(encoding="utf-8")
    for pattern in (".env", ".llm.env"):
        if pattern in gitignore_txt:
            res.ok(f".gitignore excludes {pattern}")
        else:
            res.fail(f".gitignore does NOT exclude {pattern}")

    # Ensure .env and .llm.env are not tracked in git
    tracked_proc = subprocess.run(
        ["git", "ls-files", ".env", ".llm.env"],
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
    )
    if tracked_proc.stdout.strip():
        res.fail(f"Secret files tracked by git: {tracked_proc.stdout.strip()}")
    else:
        res.ok(".env and .llm.env are not tracked by git")

    leaked: list[str] = []
    for path in ROOT_DIR.rglob("*"):
        if not path.is_file():
            continue
        if any(part in EXCLUDED_SCAN_DIRS for part in path.parts):
            continue
        if path.name in EXCLUDED_SCAN_FILES:
            continue
        if path.suffix.lower() in {".png", ".svg", ".pyc", ".bin", ".safetensors", ".onnx"}:
            continue
        try:
            content = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        for pat in SECRET_PATTERNS:
            if pat.search(content):
                leaked.append(str(path.relative_to(ROOT_DIR)))
                break

    if leaked:
        res.fail(f"Potential secret pattern found in: {', '.join(leaked)}")
    else:
        res.ok("No leaked API key or private key patterns found in repo files")


def check_evidence_and_git(res: AuditResult) -> None:
    print("\n5. Evidence & Git History Check")
    ev_dir = ROOT_DIR / "evidence"
    ev_files = [p for p in ev_dir.rglob("*") if p.is_file() and p.name != ".gitkeep"]
    if ev_files:
        res.ok(f"evidence/ contains {len(ev_files)} artifact(s)")
    else:
        res.warn("evidence/ has no captured CP1-CP7 or 3x make test logs yet (run live tests before final submission)")

    git_proc = subprocess.run(
        ["git", "log", "--format=%an"],
        cwd=str(ROOT_DIR),
        capture_output=True,
        text=True,
    )
    if git_proc.returncode != 0:
        res.warn("Git repository has no commits yet (initial commit & team PRs still pending)")
        return

    authors: dict[str, int] = {}
    for line in git_proc.stdout.splitlines():
        name = line.strip()
        if name:
            authors[name] = authors.get(name, 0) + 1
    if len(authors) >= 5:
        res.ok(f"Git log shows {len(authors)} contributors: {authors}")
    else:
        res.warn(f"Git log currently has {len(authors)} contributor(s): {authors} (expected 5 team members)")


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit Day 28 Capstone submission readiness")
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Treat warnings (pending runtime evidence / git history) as failures.",
    )
    args = parser.parse_args()

    print("Day 28 Capstone - Submission Audit")
    print("=" * 60)
    res = AuditResult()
    check_required_files(res)
    check_makefile_and_report(res)
    check_compose_hardening(res)
    check_secrets_and_gitignore(res)
    check_evidence_and_git(res)

    print("\n" + "=" * 60)
    print(f"Summary: {len(res.passes)} passed, {len(res.warnings)} warnings, {len(res.failures)} failed")
    if res.failures:
        return 1
    if args.strict and res.warnings:
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
