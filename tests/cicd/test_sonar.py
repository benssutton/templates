from cicd import services
from cicd.common import ROOT
import dataclasses

import pytest

from cicd.common import ROOT, StepFailed
from cicd.steps import sonar, tools


def test_scanner_command_mounts_the_service_and_pins_the_image():
    s = services.get("java")
    cmd = sonar.scanner_command(s, "net1")
    assert cmd[cmd.index("--network") + 1] == "net1"
    assert f"{ROOT / s.path}:/usr/src" in cmd
    assert cmd[-1] == tools.SONAR_SCANNER


def test_token_is_forwarded_by_name_not_value():
    cmd = sonar.scanner_command(services.get("python"), "n")
    assert "SONAR_TOKEN" in cmd
    assert not any(a.startswith("SONAR_TOKEN=") for a in cmd)


def test_every_service_has_a_properties_file_with_its_key():
    for s in services.SERVICES:
        props = (ROOT / s.path / "sonar-project.properties").read_text()
        assert f"sonar.projectKey={s.sonar_key}" in props


def test_lcov_paths_are_rewritten_for_the_scanner_container(tmp_path):
    inside = tmp_path / "src" / "app.rs"
    text = f"TN:\nSF:{inside}\nDA:1,1\nSF:/elsewhere/dep.rs\nend_of_record\n"
    assert sonar.to_container_lcov(text, tmp_path) == (
        "TN:\nSF:/usr/src/src/app.rs\nDA:1,1\nSF:/elsewhere/dep.rs\nend_of_record\n")


def _rust_run(monkeypatch, tmp_path, tests_write_report):
    """Run `sonar rust` with a stale report present; return the commands run."""
    from cicd.steps import rust_steps

    (tmp_path / "target" / "sonar").mkdir(parents=True)
    (tmp_path / "lcov.info").write_text("SF:stale\n")
    (tmp_path / "target" / "sonar" / "lcov.info").write_text("SF:stale\n")
    commands = []

    def fake_run(cmd, cwd=None, env=None):
        commands.append(cmd)
        if "llvm-cov" in cmd and tests_write_report:
            (tmp_path / "lcov.info").write_text(f"SF:{tmp_path / 'src' / 'a.rs'}\n")

    monkeypatch.setenv("SONARQUBE_TOKEN", "t")
    monkeypatch.setattr(sonar, "_network", lambda: "net")
    monkeypatch.setattr(sonar, "sh", fake_run)
    monkeypatch.setattr(rust_steps, "run", fake_run)
    monkeypatch.setattr(rust_steps, "_dir", lambda s: tmp_path)
    monkeypatch.setattr(sonar, "ROOT", tmp_path.parent)
    service = dataclasses.replace(services.get("rust"), path=tmp_path.name)
    sonar.run(service)
    return commands


def test_sonar_rust_runs_the_tests_and_hands_the_scanner_fresh_coverage(monkeypatch, tmp_path):
    commands = _rust_run(monkeypatch, tmp_path, tests_write_report=True)
    assert any("llvm-cov" in c for c in commands)
    assert commands[-1][-1] == tools.SONAR_SCANNER
    assert (tmp_path / "target" / "sonar" / "lcov.info").read_text() == "SF:/usr/src/src/a.rs\n"


def test_sonar_rust_never_scans_stale_coverage(monkeypatch, tmp_path):
    with pytest.raises(StepFailed):
        _rust_run(monkeypatch, tmp_path, tests_write_report=False)
    assert not (tmp_path / "target" / "sonar" / "lcov.info").exists()


def test_rust_scanner_reads_the_rewritten_report():
    text = (ROOT / "rust-webservice-template" / "sonar-project.properties").read_text(encoding="utf-8")
    assert "sonar.rust.lcov.reportPaths=target/sonar/lcov.info" in text
    assert "sonar.rust.clippy.enabled=false" in text


def test_rust_scanner_does_not_walk_the_build_output(monkeypatch, tmp_path):
    # Several sensors walk the whole tree; target/ is many GB. The report's folder stays.
    for name in ("debug", "llvm-cov-target", "sonar"):
        (tmp_path / "rust-webservice-template" / "target" / name).mkdir(parents=True)
    monkeypatch.setattr(sonar, "ROOT", tmp_path)
    cmd = sonar.scanner_command(services.get("rust"), "n")
    hidden = [cmd[i + 1] for i, a in enumerate(cmd) if a == "--tmpfs"]
    assert hidden == ["/usr/src/target/debug", "/usr/src/target/llvm-cov-target"]
    assert "--tmpfs" not in sonar.scanner_command(services.get("java"), "n")  # needs target/classes
