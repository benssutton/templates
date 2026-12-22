"""An image named in more than one place in a service must carry one tag.

Dependabot bumps docker-compose.yml and Dockerfiles but never images named in test code, so
without this the tests drift onto older servers than the stack k6 runs against."""

import re

import pytest

from cicd.common import ROOT
from cicd.services import SERVICES

SOURCE_SUFFIXES = {".py", ".java", ".rs"}
BUILD_DIRS = {"target", "__pycache__", ".venv", "node_modules"}
COMPOSE_IMAGE = re.compile(r"^\s*image:\s*([\w./-]+):([\w.@:-]+)\s*$", re.M)
DOCKERFILE_FROM = re.compile(r"^FROM\s+([\w./-]+):([\w.@:-]+)", re.M)


def compose_pins(service_dir):
    text = (service_dir / "docker-compose.yml").read_text(encoding="utf-8")
    return dict(COMPOSE_IMAGE.findall(text))


def source_files_of_tests(service_dir):
    for path in service_dir.rglob("*"):
        parts = path.relative_to(service_dir).parts
        if path.suffix in SOURCE_SUFFIXES and {"tests", "test"} & set(parts) and not BUILD_DIRS & set(parts):
            yield path


@pytest.mark.parametrize("service", SERVICES, ids=lambda s: s.name)
def test_test_containers_match_compose(service):
    service_dir = ROOT / service.path
    drift, seen = [], set()
    for repo, tag in compose_pins(service_dir).items():
        # "repo:tag", or a ("repo", "tag") pair.
        ref = re.compile(rf'"{re.escape(repo)}(?::|",\s*")([\w.-]+)"')
        for path in source_files_of_tests(service_dir):
            for found in ref.findall(path.read_text(encoding="utf-8")):
                seen.add(repo)
                if found != tag:
                    drift.append(f"{path.relative_to(ROOT)}: {repo}:{found}, compose has {tag}")
    assert seen, "no test image pins found: the patterns above no longer match"
    assert not drift, "\n".join(drift)


@pytest.mark.parametrize("service", SERVICES, ids=lambda s: s.name)
def test_compose_matches_dockerfile_bases(service):
    service_dir = ROOT / service.path
    compose = compose_pins(service_dir)
    for repo, tag in DOCKERFILE_FROM.findall((service_dir / "Dockerfile").read_text(encoding="utf-8")):
        # JDK and JRE images share a repository, so compare only the same variant.
        if repo in compose and compose[repo].split("@")[0].rsplit("-", 1)[-1] == tag.split("@")[0].rsplit("-", 1)[-1]:
            assert compose[repo] == tag, f"{repo}: compose has {compose[repo]}, Dockerfile has {tag}"
