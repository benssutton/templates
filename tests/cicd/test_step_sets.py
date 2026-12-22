import pytest

from cicd.steps import java_steps, python_steps, rust_steps

MODULES = [python_steps, java_steps, rust_steps]


@pytest.mark.parametrize("mod", MODULES)
def test_sets_only_reference_defined_steps(mod):
    for set_name, steps in mod.SETS.items():
        for s in steps:
            assert s in mod.STEPS, f"{mod.__name__} set {set_name} references unknown step {s}"


@pytest.mark.parametrize("mod", MODULES)
def test_ci_is_superset_of_check_is_superset_of_fast(mod):
    s = mod.SETS
    assert set(s["fast"]) <= set(s["check"]) <= set(s["ci"])


def test_rust_ci_builds_scans_and_smokes():
    from cicd import services

    assert rust_steps.SETS["ci"] == [
        "fmt-check", "lint", "deny", "unused", "doc", "test", "coverage",
        "build-image", "scan-image", "k6-smoke",
    ]
    assert rust_steps.SETS["check"] == ["fmt-check", "lint", "deny", "unused", "doc", "test"]
    assert {"build-image", "scan-image", "k6-smoke", "k6-load"} <= set(rust_steps.STEPS)
    rust = services.get("rust")
    assert rust.compose_network == "rust-template_default"
    assert rust.ready is True  # promoted in R4 (Rust parity close-out)


@pytest.mark.parametrize("step", ["test", "coverage"])
def test_rust_test_steps_pass_smf_python(monkeypatch, tmp_path, step):
    # tests/it/smf_interop.rs needs SMF_PYTHON; default is the pipeline's interpreter.
    import sys

    from cicd import services

    calls = []
    monkeypatch.setattr(rust_steps, "run", lambda cmd, cwd, env=None: calls.append(env))
    monkeypatch.delenv("SMF_PYTHON", raising=False)
    monkeypatch.setattr(rust_steps, "_dir", lambda s: tmp_path)
    rust_steps.STEPS[step](services.get("rust"))
    assert calls[0]["SMF_PYTHON"] == sys.executable
    assert "PATH" in calls[0]  # the rest of the environment is kept

    monkeypatch.setenv("SMF_PYTHON", "/opt/other/python")
    calls.clear()
    rust_steps.STEPS[step](services.get("rust"))
    assert calls[0]["SMF_PYTHON"] == "/opt/other/python"


def _rust_commands(monkeypatch, tmp_path, step):
    from cicd import services

    monkeypatch.setattr(rust_steps, "_dir", lambda s: tmp_path)

    calls = []
    monkeypatch.setattr(rust_steps, "run", lambda cmd, cwd, env=None: calls.append((cmd, env)))
    rust_steps.STEPS[step](services.get("rust"))
    return calls


def test_rust_unused_dependencies_step(monkeypatch, tmp_path):
    assert _rust_commands(monkeypatch, tmp_path, "unused")[0][0] == ["cargo", "machete"]


def test_rust_doc_step_denies_warnings(monkeypatch, tmp_path):
    [(cmd, env)] = _rust_commands(monkeypatch, tmp_path, "doc")
    assert cmd == ["cargo", "doc", "--no-deps", "--all-features"]
    assert env["RUSTDOCFLAGS"] == "-D warnings"


def test_rust_test_step_also_runs_doctests(monkeypatch, tmp_path):
    # llvm-cov --all-targets does not run them.
    cmds = [cmd for cmd, _ in _rust_commands(monkeypatch, tmp_path, "test")]
    assert ["cargo", "test", "--doc", "--all-features"] in cmds


def test_ci_installs_the_cargo_tools_the_rust_job_runs():
    from cicd.common import ROOT

    workflow = (ROOT / ".github" / "workflows" / "service-rust.yml").read_text(encoding="utf-8")
    assert "tool: cargo-llvm-cov,cargo-deny,cargo-machete" in workflow


def test_rust_test_step_removes_the_previous_coverage_report_first(monkeypatch, tmp_path):
    (tmp_path / "lcov.info").write_text("stale")
    _rust_commands(monkeypatch, tmp_path, "test")
    assert not (tmp_path / "lcov.info").exists()


def test_rust_mutants_is_report_only_and_skips_ignored_directories(monkeypatch, tmp_path):
    # Without --gitignore=true the build copy includes target/, many GB.
    assert _rust_commands(monkeypatch, tmp_path, "mutants")[0][0] == [
        "cargo", "mutants", "--gitignore=true", "--", "--lib"]
    assert all("mutants" not in steps for steps in rust_steps.SETS.values())


def test_mutants_examine_only_modules_that_exist():
    import tomllib

    from cicd.common import ROOT

    crate = ROOT / "rust-webservice-template"
    config = tomllib.loads((crate / ".cargo" / "mutants.toml").read_text(encoding="utf-8"))
    for glob in config["examine_globs"]:
        assert list(crate.glob(glob)), glob
