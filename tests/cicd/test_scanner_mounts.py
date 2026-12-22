"""Scanner containers get an empty mount over big ignored directories: a skip list does not
stop a scanner's git status from reading them, which takes minutes through the bind mount."""

import pytest

from cicd import common
from cicd.steps import images, security


def test_hidden_directories_are_mounted_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(common, "ROOT", tmp_path)
    cmd = common.docker_run_command("img", ["a"], hide=["svc/target"])
    assert cmd[cmd.index("--tmpfs") + 1] == "/src/svc/target"
    assert cmd[-2:] == ["img", "a"]


def test_only_existing_ignored_directories_are_hidden(tmp_path, monkeypatch):
    # Mounting a missing directory would make Docker create it, root-owned, on Linux.
    (tmp_path / "rust-webservice-template" / "target").mkdir(parents=True)
    (tmp_path / "python-webservice-template" / ".venv").mkdir(parents=True)
    monkeypatch.setattr(security, "git_ignored", lambda paths, root: set(paths))
    assert security.hidden_dirs(tmp_path) == [
        "python-webservice-template/.venv", "rust-webservice-template/target"]


def test_a_directory_git_tracks_is_never_hidden(tmp_path, monkeypatch):
    (tmp_path / "target").mkdir()
    monkeypatch.setattr(security, "git_ignored", lambda paths, root: set())
    assert security.hidden_dirs(tmp_path) == []


@pytest.fixture
def scans(monkeypatch):
    seen = {}

    def fake(image, args, mounts=None, env=None, hide=()):
        seen[image.split(":")[0]] = (args, list(hide))

    monkeypatch.setattr(security, "docker_run", fake)
    monkeypatch.setattr(images, "docker_run", fake)
    monkeypatch.setattr(security, "require_git_history", lambda: None)
    monkeypatch.setattr(security, "hidden_dirs", lambda root=None: [
        "java-webservice-template/target", "rust-webservice-template/target"])
    return seen


@pytest.mark.parametrize("name,image", [("trivy", "aquasec/trivy"), ("gitleaks", "zricethezav/gitleaks"),
                                        ("semgrep", "semgrep/semgrep")])
def test_tree_scanners_hide_build_output(scans, name, image):
    security.STEPS[name]()
    assert scans[image][1] == ["java-webservice-template/target", "rust-webservice-template/target"]


def test_osv_keeps_the_maven_sbom_visible(scans, monkeypatch):
    monkeypatch.setattr(security.Path, "is_file", lambda self: True)
    monkeypatch.setattr(security, "osv_targets", lambda: ["/src/x"])
    security.STEPS["osv"]()
    assert scans["ghcr.io/google/osv-scanner"][1] == ["rust-webservice-template/target"]


def test_trivy_does_not_phone_home(scans, monkeypatch):
    from cicd import services

    images.scan(services.get("rust"))
    for args in (security.trivy_args(), scans["aquasec/trivy"][0]):
        assert "--skip-version-check" in args and "--disable-telemetry" in args
