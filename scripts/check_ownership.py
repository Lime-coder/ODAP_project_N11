"""
Strict Repo Guardrails — Enforces Folder Ownership & Secret Blocking.

Usage:
  Local check before committing / opening a PR:
      python scripts/check_ownership.py

  CI pull_request check:
      python scripts/check_ownership.py --branch feat/tv2-spark --base <sha> --head <sha>

  Scan all git-tracked files for forbidden/sensitive files:
      python scripts/check_ownership.py --check-secrets
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from shared.contracts import BRANCH_OWNERSHIP_RULES, FORBIDDEN_COMMIT_REGEXES


def run_git(*args: str) -> str:
    result = subprocess.run(
        ["git", *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {result.stderr.strip()}")
    return result.stdout.strip()


def get_current_branch() -> str:
    branch = run_git("branch", "--show-current")
    return branch or run_git("rev-parse", "--abbrev-ref", "HEAD")


def get_changed_files(base: str | None, head: str | None) -> list[str]:
    if base and head:
        out = run_git("diff", "--name-only", f"{base}...{head}")
        return [line.strip() for line in out.splitlines() if line.strip()]

    # Local mode: union of committed diff vs main (if main exists), staged, and unstaged
    files: set[str] = set()
    for cmd in (
        ("diff", "--name-only", "--cached"),
        ("diff", "--name-only"),
        ("ls-files", "--others", "--exclude-standard"),
    ):
        out = run_git(*cmd)
        files.update(line.strip() for line in out.splitlines() if line.strip())

    try:
        out = run_git("diff", "--name-only", "main...HEAD")
        files.update(line.strip() for line in out.splitlines() if line.strip())
    except RuntimeError:
        pass

    return sorted(files)


def check_forbidden_files(paths: list[str]) -> list[str]:
    compiled = [re.compile(pat, re.IGNORECASE) for pat in FORBIDDEN_COMMIT_REGEXES]
    violations: list[str] = []
    for path in paths:
        norm = path.replace("\\", "/")
        for rx in compiled:
            if rx.search(norm):
                violations.append(f"Forbidden/sensitive file staged or tracked: {norm}")
                break
    return violations


def check_branch_ownership(branch: str, changed_files: list[str]) -> list[str]:
    matched_prefix = None
    allowed_prefixes: tuple[str, ...] = ()
    for prefix, folders in BRANCH_OWNERSHIP_RULES.items():
        if branch.startswith(prefix):
            matched_prefix = prefix
            allowed_prefixes = folders
            break

    if not matched_prefix:
        print(f"[INFO] Branch '{branch}' is not a restricted TV feature branch; skipping folder lock.")
        return []

    violations: list[str] = []
    for path in changed_files:
        norm = path.replace("\\", "/")
        if not any(norm.startswith(folder) for folder in allowed_prefixes):
            violations.append(
                f"Branch '{branch}' may ONLY edit {list(allowed_prefixes)} — forbidden edit: {norm}"
            )
    return violations


def main() -> int:
    parser = argparse.ArgumentParser(description="Enforce folder ownership and secret blocking")
    parser.add_argument("--branch", default=None, help="Branch name (defaults to current git branch)")
    parser.add_argument("--base", default=None, help="Base commit SHA (CI mode)")
    parser.add_argument("--head", default=None, help="Head commit SHA (CI mode)")
    parser.add_argument("--check-secrets", action="store_true", help="Scan all git-tracked files")
    args = parser.parse_args()

    violations: list[str] = []

    if args.check_secrets:
        tracked = [f for f in run_git("ls-files").splitlines() if f.strip()]
        violations.extend(check_forbidden_files(tracked))
    else:
        branch = args.branch or get_current_branch()
        changed = get_changed_files(args.base, args.head)
        print(f"[CHECK] Branch: {branch} | Changed files: {len(changed)}")
        violations.extend(check_forbidden_files(changed))
        violations.extend(check_branch_ownership(branch, changed))

    if violations:
        print("\n[FAIL] Guardrail violations detected:")
        for v in violations:
            print(f"  - {v}")
        return 1

    print("[PASS] All ownership and secret guardrails passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
