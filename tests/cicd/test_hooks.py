"""The git hooks must scan what is about to be committed and check what is about to be pushed."""

import re

import pytest

from cicd.common import ROOT, StepFailed
from cicd.steps import security

CONFIG = (ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
ENTRIES = re.findall(r"^\s*entry:\s*(.+)$", CONFIG, re.M)


def test_hooks_use_the_interpreter_configured_for_the_clone():
    # A bare `python` is the Microsoft Store stub on a stock Windows machine.
    assert ENTRIES
    for entry in ENTRIES:
        assert entry.startswith("""sh -c 'exec "$(git config --default python cicd.python)" run_CICD.py """), entry
    assert CONFIG.count("always_run: true") == len(ENTRIES)


def test_pre_commit_scans_the_index_and_pre_push_compares_with_origin_main():
    assert ENTRIES[0].endswith("security gitleaks-staged'")
    assert ENTRIES[1].endswith("changed fast'")  # --base defaults to origin/main


@pytest.fixture
def calls(monkeypatch):
    seen = []
    monkeypatch.setattr(security, "require_git_history", lambda: None)
    monkeypatch.setattr(security, "docker_run", lambda image, args, mounts=None, env=None, **_: seen.append((args, env)))
    monkeypatch.delenv("GIT_INDEX_FILE", raising=False)
    return seen


def test_gitleaks_staged_reads_the_index(calls):
    security.STEPS["gitleaks-staged"]()
    args, env = calls[0]
    assert args[:3] == ["git", "--pre-commit", "--staged"]
    assert "/src/.gitleaks.toml" in args and args[-1] == "/src"
    assert env == []


def test_gitleaks_staged_follows_gits_temporary_index(calls, monkeypatch):
    # `git commit -a` and `git commit <path>` build the commit in another index file.
    monkeypatch.setenv("GIT_INDEX_FILE", str(ROOT / ".git" / "index.lock"))
    security.STEPS["gitleaks-staged"]()
    assert calls[0][1] == ["GIT_INDEX_FILE=/src/.git/index.lock"]


def test_gitleaks_staged_refuses_an_index_it_cannot_see(calls, monkeypatch, tmp_path):
    monkeypatch.setenv("GIT_INDEX_FILE", str(tmp_path / "index"))
    with pytest.raises(StepFailed):
        security.STEPS["gitleaks-staged"]()
    assert not calls


def test_full_security_run_keeps_the_history_scan_only(monkeypatch):
    ran = []
    monkeypatch.setattr(security, "STEPS", {n: (lambda n=n: ran.append(n)) for n in security.STEPS})
    security.run([])
    assert "gitleaks" in ran and "gitleaks-staged" not in ran
