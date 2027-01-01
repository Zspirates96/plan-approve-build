"""Live contract probe for the stack-local Playwright MCP deployment.

The unit suite pins the Python injection behavior, but it cannot see the
Compose surface that actually runs the service. This module validates the
merged configuration produced by the repository's plain Compose files: one
``docker compose config`` (the same merge used by ``docker compose up -d``)
must keep the existing stack and add ``playwright_mcp`` with the required
headless / wildcard-host command and the documented host-port mapping.

The probe copies the two tracked Compose files into a temporary project and
supplies an empty ``.env`` because the base file declares ``env_file: .env``.
That keeps the check hermetic: it never starts containers, binds the test's
ephemeral port, or reads operator secrets. The module is marked ``local`` and
skips cleanly when the Docker CLI is unavailable.
"""

from __future__ import annotations

import json
import shutil
import socket
import subprocess
from pathlib import Path

import pytest

DOCKER = shutil.which("docker")
REPO_ROOT = Path(__file__).resolve().parents[2]

pytestmark = [
    pytest.mark.local,
    pytest.mark.skipif(DOCKER is None, reason="docker CLI not available"),
]

EXPECTED_SERVICES = {
    "postgres",
    "redis",
    "plan_approve_build",
    "dashboard",
    "queue_worker",
    "pipeline_mcp",
    "playwright_mcp",
}


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _compose_config(project_dir: Path) -> dict:
    assert DOCKER is not None, "docker CLI is required for the Compose contract probe"
    result = subprocess.run(
        [
            DOCKER,
            "compose",
            "--project-directory",
            str(project_dir),
            "config",
            "--format",
            "json",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    assert result.returncode == 0, (
        f"docker compose config failed (exit {result.returncode}):\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )
    return json.loads(result.stdout)


def _published_port_mappings(service: dict) -> set[str]:
    """Normalize Compose's JSON port entries to ``host:container`` strings."""
    mappings: set[str] = set()
    for port in service.get("ports") or []:
        if isinstance(port, dict):
            published = port.get("published")
            target = port.get("target")
            if published is not None and target is not None:
                mappings.add(f"{published}:{target}")
        else:
            mappings.add(str(port))
    return mappings


@pytest.fixture
def compose_project(tmp_path: Path) -> Path:
    """A temporary project containing the repository's two tracked files.

    The empty ``.env`` only satisfies the base file's ``env_file`` declaration;
    every value asserted below comes from the tracked Compose definitions or
    the explicitly controlled test environment.
    """
    for name in ("docker-compose.yml", "docker-compose.override.yml"):
        shutil.copy2(REPO_ROOT / name, tmp_path / name)
    (tmp_path / ".env").write_text("", encoding="utf-8")
    return tmp_path


def test_plain_compose_merge_runs_existing_stack_and_playwright(compose_project: Path):
    """Plain Compose discovery (no ``-f`` flags) merges the override.

    This is the configuration contract behind the deployment requirement that
    one ``docker compose up -d`` brings up the existing stack plus Playwright.
    """
    config = _compose_config(compose_project)
    services = config.get("services") or {}
    assert set(services) == EXPECTED_SERVICES
    assert "playwright_mcp" in services


def test_playwright_service_uses_required_headless_wildcard_command(compose_project: Path):
    """Pin the service's required runtime flags and official image.

    ``--allowed-hosts`` (plural) is the CLI's supported spelling; ``*`` is the
    required wildcard allowance. The command is checked as a list so a future
    shell-quoting refactor cannot silently change the argument boundaries.
    """
    config = _compose_config(compose_project)
    service = config["services"]["playwright_mcp"]
    assert service.get("image") == "mcr.microsoft.com/playwright/mcp:latest"
    command = service.get("command") or []
    assert isinstance(command, list)
    assert command == [
        "--headless",
        "--browser=chromium",
        "--port=8931",
        "--host=0.0.0.0",
        "--allowed-hosts=*",
        "--isolated",
    ]


def test_playwright_host_port_defaults_to_2028_and_honors_override(
    compose_project: Path, monkeypatch: pytest.MonkeyPatch
):
    """The documented default and operator override both map to container 8931.

    The override value is an ephemeral free port; the probe only renders
    Compose configuration and never publishes or binds it.
    """
    monkeypatch.delenv("PLAYWRIGHT_MCP_PORT", raising=False)
    default_config = _compose_config(compose_project)
    default_service = default_config["services"]["playwright_mcp"]
    assert "2028:8931" in _published_port_mappings(default_service)

    custom_port = _free_port()
    monkeypatch.setenv("PLAYWRIGHT_MCP_PORT", str(custom_port))
    custom_config = _compose_config(compose_project)
    custom_service = custom_config["services"]["playwright_mcp"]
    assert f"{custom_port}:8931" in _published_port_mappings(custom_service)