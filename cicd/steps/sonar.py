"""Local SonarQube analysis (sonar/README.md). Runs the service's tests first for coverage."""

from __future__ import annotations

import os
import subprocess
import sys

from pathlib import Path

from cicd.common import PY, ROOT, StepFailed, run as sh
from cicd.services import Service
from cicd.steps import rust_steps, tools
from cicd.steps.java_steps import _mvnw

COMPOSE = ["docker", "compose", "-f", str(ROOT / "sonar" / "compose.yml")]


def _network() -> str:
    """Docker network of the running SonarQube: the scanner joins it and talks to sonarqube:9000."""
    cid = subprocess.run([*COMPOSE, "ps", "-q", "sonarqube"], capture_output=True, text=True).stdout.strip()
    if not cid:
        sys.exit("SonarQube is not running: docker compose -f sonar/compose.yml up -d")
    nets = subprocess.run(
        ["docker", "inspect", "-f", "{{range $n, $_ := .NetworkSettings.Networks}}{{$n}} {{end}}", cid],
        capture_output=True, text=True).stdout.split()
    if not nets:
        sys.exit(f"cannot find the Docker network of container {cid}")
    return nets[0]


def _build_output(service: Service) -> list[str]:
    """Scanner mounts that empty Rust's build output, keeping target/sonar (the coverage report).
    Java's target/ stays: the scanner reads its classes and JaCoCo report."""
    target = ROOT / service.path / "target"
    if service.language != "rust" or not target.is_dir():
        return []
    hidden = sorted(d.name for d in target.iterdir() if d.is_dir() and d.name != "sonar")
    return [arg for name in hidden for arg in ("--tmpfs", f"/usr/src/target/{name}")]


def scanner_command(service: Service, network: str) -> list[str]:
    """The `docker run` for the scanner. The token is forwarded by name (-e SONAR_TOKEN), never by value."""
    return ["docker", "run", "--rm", "--network", network,
            "-e", "SONAR_HOST_URL=http://sonarqube:9000", "-e", "SONAR_TOKEN",
            "-v", f"{ROOT / service.path}:/usr/src", *_build_output(service), tools.SONAR_SCANNER]


def to_container_lcov(text: str, service_dir: Path) -> str:
    """cargo-llvm-cov writes host paths; the scanner sees the service directory at /usr/src."""
    lines = []
    for line in text.splitlines():
        if line.startswith("SF:") and Path(line[3:]).is_relative_to(service_dir):
            line = "SF:/usr/src/" + Path(line[3:]).relative_to(service_dir).as_posix()
        lines.append(line)
    return "\n".join(lines) + "\n"


def _rust_coverage(service: Service, svc_dir: Path) -> None:
    """Run the tests, then write the report where sonar-project.properties reads it."""
    report = svc_dir / "target" / "sonar" / "lcov.info"
    report.unlink(missing_ok=True)  # a failed run must not leave stale coverage to be scanned
    rust_steps.test(service)
    raw = svc_dir / "lcov.info"
    if not raw.is_file():
        raise StepFailed(f"the test run wrote no coverage report: {raw}")
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(to_container_lcov(raw.read_text(encoding="utf-8"), svc_dir),
                      encoding="utf-8", newline="\n")


def run(service: Service) -> None:
    token = os.environ.get("SONARQUBE_TOKEN")
    if not token:
        sys.exit("SONARQUBE_TOKEN is not set (see sonar/README.md)")
    network = _network()  # fail fast, before the slow test run
    svc_dir = ROOT / service.path
    if service.language == "python":
        sh([PY, "-m", "pytest", "tests/", "--cov", "--cov-report=xml"], svc_dir)
    elif service.language == "java":
        sh([_mvnw(service), "-B", "verify"], svc_dir)
    elif service.language == "rust":
        _rust_coverage(service, svc_dir)
    sh(scanner_command(service, network), env=dict(os.environ, SONAR_TOKEN=token))
