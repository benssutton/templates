"""Repo-wide scanners, run as pinned Docker images (identical locally and in CI).

Set CICD_SARIF_DIR to also write SARIF files there (the GitHub workflow uploads them).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from cicd.common import ROOT, StepFailed, docker_run
from cicd.services import SERVICES, Service
from cicd.steps import tools

SKIP_DIRS = "target,node_modules,.venv,__pycache__,.git,.claude"  # top-level names (osv_targets)
# Trivy matches --skip-dirs against full paths, so nested dirs (e.g. <service>/target) need **.
TRIVY_SKIP = "**/target,**/node_modules,**/.venv,**/__pycache__,**/.git,**/.claude"


BIG_DIRS = ("target", "node_modules", ".venv")


def git_ignored(paths: list[str], root: Path) -> set[str]:
    done = subprocess.run(["git", "check-ignore", "--no-index", "--stdin", "-z"], cwd=root,
                          input="\0".join(paths).encode(), capture_output=True)
    if done.returncode not in (0, 1):  # 1 = nothing ignored
        raise StepFailed(f"git check-ignore failed: {done.stderr.decode().strip()}")
    return set(done.stdout.decode().split("\0"))


def hidden_dirs(root: Path | None = None) -> list[str]:
    """Build output and environments to mount empty in scanner containers. Skip lists do not
    stop a scanner's git status from reading them, which takes many minutes through the mount.
    Only directories that exist (Docker would create a missing one, root-owned on Linux) and
    that git ignores (so nothing committed is ever hidden)."""
    root = root or ROOT
    parents = ["", *(f"{s.path}/" for s in SERVICES)]
    found = [f"{p}{d}" for p in parents for d in BIG_DIRS if (root / p / d).is_dir()]
    ignored = git_ignored([f"{f}/" for f in found], root) if found else set()
    return sorted(f for f in found if f"{f}/" in ignored or f in ignored)


def _sarif(name: str) -> list[str]:
    d = os.environ.get("CICD_SARIF_DIR")
    return ["--format", "sarif", "--output", f"/src/{d}/{name}.sarif"] if d else []


def trivy_args() -> list[str]:
    # --offline-scan: Trivy never fetches pom.xml parents/BOMs from Maven Central (shared
    # runner IPs get 429-blocked, failing the whole scan). Nothing is lost: Java deps are
    # covered by OSV on Maven's fully resolved SBOM (osv()) and by the Java image scan
    # (images.py); secret/misconfig and other ecosystems' lockfiles need no remote calls.
    # No ~/.m2 mount either, so results don't depend on a warm local cache (local == CI).
    return ["fs", "--scanners", "vuln,secret,misconfig", "--offline-scan",
            "--severity", "HIGH,CRITICAL", "--exit-code", "1",
            "--skip-dirs", TRIVY_SKIP, "--timeout", "15m",
            "--skip-version-check", "--disable-telemetry",
            "--ignorefile", "/src/.trivyignore",
            *_sarif("trivy"), "/src"]


def trivy() -> None:
    docker_run(tools.TRIVY, trivy_args(), mounts={"cicd-trivy-cache": "/root/.cache"},
               hide=hidden_dirs())


def maven_sbom_args(service: Service) -> list[str]:
    """`mvn` (run in tools.MAVEN) writing <service>/target/bom.json: the resolved
    compile/runtime dependency tree, so OSV sees the versions Maven actually ships."""
    return ["mvn", "-B", "-q", "-f", f"/src/{service.path}/pom.xml",
            f"{tools.CYCLONEDX_MAVEN_PLUGIN}:makeBom", "-DoutputFormat=json", "-DoutputName=bom"]


def osv_args(sboms: list[str], targets: list[str]) -> list[str]:
    return ["scan", "source", "--recursive", "--config=/src/osv-scanner.toml",
            *(f"-L={s}" for s in sboms), *targets]


def osv_targets(root: Path = ROOT) -> list[str]:
    """Top-level repo entries, minus Maven services: osv-scanner v2.7.0 resolves pom.xml
    itself (parent fetch is flaky, BOM versions differ), so those are scanned by SBOM.
    Gitignored entries are dropped too: osv exits 127 when given one explicitly."""
    skip = {*SKIP_DIRS.split(","), *(s.path for s in SERVICES if s.language == "java")}
    names = [p.name for p in sorted(root.iterdir()) if p.name not in skip]
    ignored = git_ignored(names, root)
    return [f"/src/{n}" for n in names if n not in ignored]


def osv() -> None:
    sboms = []
    for service in (s for s in SERVICES if s.language == "java"):
        docker_run(tools.MAVEN, maven_sbom_args(service), mounts={"cicd-maven-cache": "/root/.m2"})
        sbom = Path(service.path, "target", "bom.json")
        if not (ROOT / sbom).is_file():
            raise StepFailed(f"SBOM not generated: {sbom}")
        sboms.append(f"/src/{sbom.as_posix()}")
    sbom_dirs = {f"{s.path}/target" for s in SERVICES if s.language == "java"}
    docker_run(tools.OSV, osv_args(sboms, osv_targets()),
               hide=[d for d in hidden_dirs() if d not in sbom_dirs])


def require_git_history(root: Path | None = None) -> None:
    """gitleaks and semgrep read /src/.git. In a git worktree .git is a file pointing at a
    host path the container can't see, so gitleaks scans 0 commits and passes silently."""
    root = root or ROOT
    if (root / ".git").is_file():
        raise StepFailed(f"{root} is a git worktree (.git is a file), so the scanner container "
                         "can't read its history; run `security` from the main checkout or a clone")


def gitleaks() -> None:
    require_git_history()
    docker_run(tools.GITLEAKS, ["detect", "--source", "/src", "--config", "/src/.gitleaks.toml",
                                "--redact", "--no-banner"], hide=hidden_dirs())


def _index_env() -> list[str]:
    """`git commit -a` and `git commit <path>` build the commit in a temporary index, named by
    GIT_INDEX_FILE: point the container at the same file, or it scans the wrong one."""
    index = os.environ.get("GIT_INDEX_FILE")
    if not index:
        return []
    path = (ROOT / index).resolve()
    if not path.is_relative_to(ROOT.resolve()):
        raise StepFailed(f"git index {path} is outside the repo, so the scanner cannot read it")
    return [f"GIT_INDEX_FILE=/src/{path.relative_to(ROOT.resolve()).as_posix()}"]


def gitleaks_staged() -> None:
    """Secrets in the commit being made (the pre-commit hook); `gitleaks` covers the history."""
    require_git_history()
    docker_run(tools.GITLEAKS, ["git", "--pre-commit", "--staged", "--config", "/src/.gitleaks.toml",
                                "--redact", "--no-banner", "/src"], env=_index_env(), hide=hidden_dirs())


def drop_suppressed_results(sarif: Path) -> None:
    """Remove results that carry a SARIF suppression (semgrep writes `nosemgrep` findings
    with `suppressions: [{"kind": "inSource"}]`): GitHub opens an alert for them anyway."""
    doc = json.loads(sarif.read_text(encoding="utf-8"))
    for run in doc.get("runs", []):
        run["results"] = [r for r in run.get("results", []) if not r.get("suppressions")]
    # Replace rather than rewrite in place: in CI the container wrote the file as root.
    tmp = sarif.with_suffix(".tmp")
    tmp.write_text(json.dumps(doc), encoding="utf-8")
    os.replace(tmp, sarif)


def semgrep() -> None:
    require_git_history()
    args = ["semgrep", "scan", "--config", "p/default", "--error", "--metrics=off",
            "--exclude", "target", "--exclude", "node_modules", "--exclude", ".claude"]
    d = os.environ.get("CICD_SARIF_DIR")
    if d:
        args += ["--sarif", f"--sarif-output=/src/{d}/semgrep.sarif"]
    try:
        docker_run(tools.SEMGREP, [*args, "/src"], hide=hidden_dirs())
    finally:
        # Also on failure: the workflow uploads the SARIF whatever the scan's result.
        sarif = ROOT / d / "semgrep.sarif" if d else None
        if sarif is not None and sarif.is_file():
            drop_suppressed_results(sarif)


STEPS = {"trivy": trivy, "osv": osv, "gitleaks": gitleaks, "semgrep": semgrep,
         "gitleaks-staged": gitleaks_staged}
HOOK_ONLY = {"gitleaks-staged"}  # run by name, not as part of a full `security` run


def run(names: list[str], fail_fast: bool = False) -> bool:
    ok = True
    for name in names or [n for n in STEPS if n not in HOOK_ONLY]:
        if name not in STEPS:
            print(f"unknown scanner {name!r}; known: {sorted(STEPS)}", file=sys.stderr)
            raise SystemExit(2)
        try:
            STEPS[name]()
            print(f"PASS  {name}")
        except StepFailed as exc:
            print(f"FAIL  {name}: {exc}")
            ok = False
            if fail_fast:
                break
    return ok
