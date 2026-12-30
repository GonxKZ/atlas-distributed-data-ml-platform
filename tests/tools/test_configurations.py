"""Every configuration file that the repository has is checked, also the ones that a later package adds."""

from __future__ import annotations

from pathlib import Path

import pytest

from tools.ci import configurations

COMPOSE = "services:\n  one:\n    image: busybox:1.38@sha256:{digest}\n    mem_limit: 32m\n"


@pytest.fixture
def root(tmp_path: Path) -> Path:
    for name in ("infra/stack/kafka.yaml", "tests/stack/events/compose.yaml", "compose.yaml"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(COMPOSE.format(digest="0" * 64), encoding="utf-8")
    for name in ("infra/prometheus/prometheus.yml", "infra/prometheus/rules/stream.yml", "infra/prometheus/tests/stream.yml"):
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("{}\n", encoding="utf-8")
    return tmp_path


def test_each_kind_of_file_has_its_check(root: Path) -> None:
    orders = [" ".join(order).replace(f"{root}/", "") for order in configurations.checks(root)]
    assert orders == [
        "docker compose --file compose.yaml config --quiet",
        "docker compose --file infra/stack/kafka.yaml config --quiet",
        "docker compose --file tests/stack/events/compose.yaml config --quiet",
        "promtool check config infra/prometheus/prometheus.yml",
        "promtool check rules infra/prometheus/rules/stream.yml",
        "promtool test rules infra/prometheus/tests/stream.yml",
    ]


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        (COMPOSE.format(digest="0" * 64).replace("    mem_limit: 32m\n", ""), "one has no mem_limit"),
        ("services:\n  one: {image: 'busybox:1.38', mem_limit: 32m}\n", "one does not fix its image by digest"),
        ("services:\n  one: {image: 'a@sha256:" + "0" * 64 + "', mem_limit: 32m, ports: ['8080:80']}\n", "one publishes a port outside 127.0.0.1"),
        ("services:\n  one: {image: 'a@sha256:" + "0" * 64 + "', mem_limit: 32m, privileged: true}\n", "one is privileged"),
    ],
)
def test_a_service_keeps_the_rules_of_the_platform(root: Path, text: str, problem: str) -> None:
    assert configurations.problems(root) == []
    (root / "infra" / "stack" / "kafka.yaml").write_text(text, encoding="utf-8")
    assert configurations.problems(root) == [f"infra/stack/kafka.yaml: {problem}"]


def test_a_service_that_builds_its_image_or_changes_an_included_one_needs_no_digest(root: Path) -> None:
    text = "include: [x.yaml]\nservices:\n  one: {build: ., mem_limit: 32m}\n  two: {mem_limit: 32m}\n"
    (root / "compose.yaml").write_text(text, encoding="utf-8")
    assert configurations.problems(root) == []


def test_the_files_of_this_repository_keep_them_too() -> None:
    assert configurations.problems(Path(__file__).resolve().parents[2]) == []
