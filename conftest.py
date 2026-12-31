"""Test-suite bootstrap: pin the package under test to THIS checkout.

The project is a src-layout package that is usually installed editable into
whatever venv runs pytest. When the venv belongs to a DIFFERENT checkout
(e.g. the main repo's editable install, whose ``src`` sits on sys.path via a
``.pth`` file), ``import plan_approve_build`` would silently resolve to that
other checkout's code — and the tests here would exercise stale code instead
of the working tree. Prepending this checkout's ``src/`` makes the suite
hermetic: the tests always import the code they sit next to.
"""

import sys
from pathlib import Path

_SRC = str(Path(__file__).resolve().parent / "src")
if _SRC in sys.path:
    sys.path.remove(_SRC)
sys.path.insert(0, _SRC)

import pytest


@pytest.fixture(autouse=True)
def _pipeline_mcp_env(monkeypatch):
    """Default the runtime-injection env pair for every test.

    ``ensure_mcp_servers`` fails LOUDLY when ``PAB_MCP_URL`` /
    ``MCP_AUTH_TOKEN`` are unset (the reporting bus cannot be registered
    without both — opencode/mcp_config.py), and every node that provisions a
    worktree injects through it. Tests that pin the unset behavior remove
    the variable explicitly (``monkeypatch.delenv``); everything else gets
    a sane pair so provisioning behaves like a correctly-configured backend.
    """
    monkeypatch.setenv("PAB_MCP_URL", "http://pab-host:2027/mcp")
    monkeypatch.setenv("MCP_AUTH_TOKEN", "test-stack-token")