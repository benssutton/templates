import json
import secrets
import shutil
import string
import subprocess
import tempfile
from pathlib import Path

import pytest

from cicd import services
from cicd.common import ROOT
from cicd.steps import security, tools

needs_docker = pytest.mark.skipif(shutil.which("docker") is None, reason="docker required")


@needs_docker
def test_gitleaks_flags_a_planted_secret():
    with tempfile.TemporaryDirectory() as d:
        # Random GitHub PAT built at runtime: AWS "...EXAMPLE" keys are on gitleaks'
        # built-in allowlist, and a literal token would get this file flagged.
        alphabet = string.ascii_letters + string.digits
        token = "ghp_" + "".join(secrets.choice(alphabet) for _ in range(36))
        (Path(d) / "x.env").write_text(f'GITHUB_TOKEN = "{token}"\n')
        out = subprocess.run(
            ["docker", "run", "--rm", "-v", f"{d}:/s", tools.GITLEAKS,
             "detect", "--no-git", "--source", "/s", "--no-banner"],
            capture_output=True, text=True)
        assert out.returncode != 0, out.stdout + out.stderr


def test_maven_sbom_uses_pinned_plugin_on_the_service_pom():
    args = security.maven_sbom_args(services.get("java"))
    assert args[:2] == ["mvn", "-B"]
    assert "/src/java-webservice-template/pom.xml" in args
    assert f"{tools.CYCLONEDX_MAVEN_PLUGIN}:makeBom" in args
    assert {"-DoutputFormat=json", "-DoutputName=bom"} <= set(args)


def test_osv_targets_leave_maven_poms_to_the_sbom():
    targets = security.osv_targets()
    assert "/src/java-webservice-template" not in targets
    assert "/src/.git" not in targets
    for s in services.SERVICES:
        if s.language != "java":
            assert f"/src/{s.path}" in targets
    assert "/src/requirements-dev.txt" in targets
    assert all((ROOT / t.removeprefix("/src/")).exists() for t in targets)


def test_osv_targets_drop_gitignored_entries():
    with tempfile.TemporaryDirectory() as d:
        root = Path(d)
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        (root / ".gitignore").write_text("cache/\n")
        for name in ("app", "cache", "lib"):
            (root / name).mkdir()
        assert security.osv_targets(root) == ["/src/.gitignore", "/src/app", "/src/lib"]


@needs_docker
def test_osv_fails_on_a_vulnerable_sbom_component():
    # Log4Shell (CVE-2021-44228) in a minimal CycloneDX SBOM, scanned with the step's args.
    bom = {"bomFormat": "CycloneDX", "specVersion": "1.5", "version": 1, "components": [
        {"type": "library", "group": "org.apache.logging.log4j", "name": "log4j-core",
         "version": "2.14.1", "purl": "pkg:maven/org.apache.logging.log4j/log4j-core@2.14.1"}]}
    with tempfile.TemporaryDirectory() as d:
        (Path(d) / "bom.json").write_text(json.dumps(bom))
        (Path(d) / "osv-scanner.toml").write_text("")
        args = security.osv_args(["/src/bom.json"], [])
        out = subprocess.run(["docker", "run", "--rm", "-v", f"{d}:/src", tools.OSV, *args],
                             capture_output=True, text=True)
        assert out.returncode == 1, out.stdout + out.stderr
        assert "GHSA-jfh8-c2jp-5v3q" in out.stdout


def test_trivy_fs_never_resolves_poms_against_maven_central(monkeypatch):
    # Maven Central 429s shared CI IPs; Java deps are covered by OSV's SBOM + the image scan.
    calls = []
    monkeypatch.setattr(security, "docker_run", lambda image, args, mounts=None, **_: calls.append((image, args, mounts)))
    security.trivy()
    [(image, args, mounts)] = calls
    assert image == tools.TRIVY and args[0] == "fs" and "--offline-scan" in args
    assert "/root/.m2" not in (mounts or {}).values()  # same result with a cold or warm cache


@pytest.mark.parametrize("step", ["gitleaks", "semgrep"])
def test_history_scanners_refuse_a_git_worktree(monkeypatch, tmp_path, step):
    # A worktree's .git is a file; the container can't follow it, so gitleaks would scan 0 commits.
    (tmp_path / ".git").write_text("gitdir: C:/elsewhere/.git/worktrees/x\n")
    monkeypatch.setattr(security, "ROOT", tmp_path)
    monkeypatch.setattr(security, "docker_run", lambda *a, **k: pytest.fail("scanner ran"))
    with pytest.raises(security.StepFailed, match="main checkout or a clone"):
        security.STEPS[step]()


def test_history_scanners_accept_a_git_directory(tmp_path):
    (tmp_path / ".git").mkdir()
    security.require_git_history(tmp_path)


def _result(rule: str, suppressed: bool) -> dict:
    result = {"ruleId": rule, "message": {"text": rule}}
    if suppressed:
        result["suppressions"] = [{"kind": "inSource"}]
    return result


def test_drop_suppressed_results_keeps_only_live_findings(tmp_path):
    # GitHub raises an alert for a SARIF result even when it carries a suppression
    # (semgrep's `nosemgrep`), so suppressed results must not be uploaded.
    sarif = tmp_path / "semgrep.sarif"
    sarif.write_text(json.dumps({"version": "2.1.0", "runs": [{"results": [
        _result("kept", suppressed=False), _result("nosem", suppressed=True)]}]}))
    security.drop_suppressed_results(sarif)
    [run] = json.loads(sarif.read_text())["runs"]
    assert [r["ruleId"] for r in run["results"]] == ["kept"]


@pytest.mark.parametrize("fails", [False, True])
def test_semgrep_sarif_omits_suppressed_results(monkeypatch, tmp_path, fails):
    # Filtered even when the scan fails, since CI uploads the SARIF with `if: always()`.
    (tmp_path / ".git").mkdir()
    (tmp_path / "sarif").mkdir()
    monkeypatch.setattr(security, "ROOT", tmp_path)
    monkeypatch.setenv("CICD_SARIF_DIR", "sarif")

    def fake_semgrep(image, args, mounts=None, **_):
        (tmp_path / "sarif" / "semgrep.sarif").write_text(json.dumps({"runs": [{"results": [
            _result("live", suppressed=False), _result("nosem", suppressed=True)]}]}))
        if fails:
            raise security.StepFailed("findings")

    monkeypatch.setattr(security, "docker_run", fake_semgrep)
    if fails:
        with pytest.raises(security.StepFailed):
            security.semgrep()
    else:
        security.semgrep()
    [run] = json.loads((tmp_path / "sarif" / "semgrep.sarif").read_text())["runs"]
    assert [r["ruleId"] for r in run["results"]] == ["live"]
