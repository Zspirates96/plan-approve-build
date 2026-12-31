"""Config drift guard + the runtime MCP injection unit pins (issue
pab-pipeline-mcp-2).

All server-free, three layers:

1. The DRIFT GUARD on the committed ``opencode.json``: strict JSON, and
   EXACTLY the five expected MCP entries — the pinned set IS the guard
   against the retired documentation-search sidecar (or anything else)
   coming back; the retired tool's name is deliberately absent from the
   whole tree (the removal sweep's zero-mention rule). The ``pipeline``
   entry keeps ``oauth: false``; the ``codegraph`` entry keeps the shape
   the root AGENTS.md convention relies on (``codemode: false`` -> the flat
   ``codegraph_codegraph_explore`` names).
2. The INJECTED entry shapes (:mod:`plan_approve_build.opencode.mcp_config`):
   the ``pipeline`` entry is the repo-mirrored remote shape carrying the
   operator URL + the bearer resolved by the CALLER from its environment
   (``MCP_AUTH_TOKEN``) — the runtime registry cannot interpolate host-side
   ``{env:…}`` placeholders (verified against opencode v2.6.x), and no
   secret lives in any pap artifact; the ``codegraph`` entry mirrors the
   repo's committed entry exactly.
3. The injection MECHANISM: :func:`ensure_mcp_servers`' failure contract
   (loud when the reporting bus would be missing, logged-only for codegraph,
   skip-with-log for an unset ``PAB_MCP_URL``/``MCP_AUTH_TOKEN``, http(s)-
   validated URL) + the two client routes' URL building / auth / envelope
   via ``httpx.MockTransport`` (the real client code runs).
"""

from __future__ import annotations

import base64
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from plan_approve_build.opencode.client import OpenCodeClient, OpenCodeError
from plan_approve_build.opencode.mcp_config import (
    CODEGRAPH_SERVER,
    PIPELINE_SERVER,
    codegraph_config,
    ensure_mcp_servers,
    pipeline_config,
)

_REPO = Path(__file__).resolve().parents[1]
_URL = "http://pab-host:2027/mcp"
_TOKEN = "stack-bearer-token"

# The five entries the committed opencode.json must carry. The pinned set is
# the removal sweep's guard: the retired documentation-search sidecar's name
# appears NOWHERE in the tree (the zero-mention rule) — so ANY entry coming
# back (the sidecar included) fails the exact-set assertion below.
_EXPECTED_SERVERS = {"aegra-docs", "docs-langchain", "playwright", "pipeline", "codegraph"}


def _committed_servers() -> dict:
    cfg = json.loads((_REPO / "opencode.json").read_text(encoding="utf-8"))
    return cfg["mcp"]["servers"]


def _ensure(client: Any, **kwargs: Any) -> str:
    """ensure_mcp_servers with the happy pair pre-filled (tests override)."""
    opts: dict[str, Any] = {"url": _URL, "token": _TOKEN}
    opts.update(kwargs)
    return ensure_mcp_servers(client, **opts)


# --------------------------------------------------------------------------
# 1. The drift guard on the committed opencode.json
# --------------------------------------------------------------------------


def test_opencode_json_strict_with_exactly_the_five_entries():
    """Strict-JSON parse + the exact entry set — the removal sweep's guard:
    the retired sidecar cannot silently return (any sixth entry fails the
    pinned set, and its name is deliberately absent from the repo)."""
    servers = _committed_servers()
    assert set(servers) == _EXPECTED_SERVERS


def test_committed_pipeline_entry_disables_oauth():
    """The committed pipeline entry keeps ``oauth: false`` — the bearer
    token IS the credential. The committed file's literal token is separate
    provisioning debt, out of this issue's scope; the INJECTED entry (below)
    carries the caller-resolved bearer, never a placeholder or a default."""
    pipeline = _committed_servers()[PIPELINE_SERVER]
    assert pipeline["type"] == "remote"
    assert pipeline["oauth"] is False


def test_committed_codegraph_entry_keeps_the_codemode_off_shape():
    """The committed codegraph entry: local, ``codegraph serve --mcp``,
    ``codemode: false`` — the flat tool names the root AGENTS.md convention
    addresses. The injected entry (below) mirrors exactly this shape."""
    codegraph = _committed_servers()[CODEGRAPH_SERVER]
    assert codegraph["type"] == "local"
    assert codegraph["command"] == ["codegraph", "serve", "--mcp"]
    assert codegraph["codemode"] is False


# --------------------------------------------------------------------------
# 2. The injected entry shapes
# --------------------------------------------------------------------------


def test_pipeline_entry_mirrors_the_repo_shape_with_the_caller_resolved_bearer():
    """The entry is the repo-mirrored remote shape; the Authorization header
    is EXACTLY the bearer the caller passed (resolved from MCP_AUTH_TOKEN by
    the backend) — the builder embeds ONLY what it is given. Verified
    constraint: the runtime registry does not interpolate ``{env:…}``
    (opencode v2.6.x) — a placeholder entry lands at ``needs_auth`` and the
    reporting guarantee dies silently."""
    # Two distinct tokens, two faithful headers: no placeholder, no default,
    # no baked-in secret.
    entry = pipeline_config(_URL, _TOKEN)
    assert entry == {
        "type": "remote",
        "url": _URL,
        "oauth": False,
        "headers": {"Authorization": f"Bearer {_TOKEN}"},
    }
    other = pipeline_config(_URL, "another-token")
    assert other["headers"]["Authorization"] == "Bearer another-token"
    # The serialized entry carries one Bearer and zero placeholder syntax.
    blob = json.dumps(entry)
    assert blob.count("Bearer") == 1
    assert "{env:" not in blob
    assert "${" not in blob
    # No known secret is baked into the module source (the token arrives
    # per call from the caller's environment).
    source = (
        _REPO / "src" / "plan_approve_build" / "opencode" / "mcp_config.py"
    ).read_text(encoding="utf-8")
    for secret in ("change-me", "pab96", _TOKEN):
        assert secret not in source


def test_codegraph_entry_mirrors_the_committed_repo_entry():
    """The injected codegraph entry EQUALS the committed repo entry — drift
    in either direction (a renamed command, a flipped codemode) fails."""
    assert codegraph_config() == _committed_servers()[CODEGRAPH_SERVER]


# --------------------------------------------------------------------------
# 3. ensure_mcp_servers — the failure contract (fake client, no server)
# --------------------------------------------------------------------------


class _FakeClient:
    """Records ``add_mcp_server`` calls; scripts PUT failures, the registry
    listing's shape, and a listing error (the unreachable server)."""

    def __init__(
        self,
        *,
        fail: set[str] = frozenset(),
        listing: Any = None,
        list_error: Exception | None = None,
    ):
        self.puts: list[tuple[str, dict]] = []
        self.fail = set(fail)
        self.listing = listing  # None -> derived from the successful puts
        self.list_error = list_error
        self.list_calls = 0

    def add_mcp_server(self, name: str, config: dict) -> None:
        self.puts.append((name, config))
        if name in self.fail:
            raise OpenCodeError(500, "mcp add failed (fake)")

    def list_mcp_servers(self) -> Any:
        self.list_calls += 1
        if self.list_error is not None:
            raise self.list_error
        if self.listing is not None:
            return self.listing
        return [{"name": n, "status": {"status": "connected"}} for n, _ in self.puts]


def test_happy_path_is_exactly_two_puts_and_no_listing():
    client = _FakeClient()
    outcome = _ensure(client)
    assert [name for name, _ in client.puts] == [PIPELINE_SERVER, CODEGRAPH_SERVER]
    assert client.list_calls == 0  # the happy path never re-checks
    bodies = dict(client.puts)
    assert bodies[PIPELINE_SERVER] == pipeline_config(_URL, _TOKEN)
    assert bodies[PIPELINE_SERVER]["headers"]["Authorization"] == f"Bearer {_TOKEN}"
    assert bodies[CODEGRAPH_SERVER] == codegraph_config()
    assert PIPELINE_SERVER in outcome and CODEGRAPH_SERVER in outcome


@pytest.mark.parametrize("url", [None, "", "   "])
def test_url_unset_skips_pipeline_codegraph_still_injects(url):
    """PAB_MCP_URL unset -> the pipeline entry is SKIPPED with a clear log
    (the outcome says so); the codegraph entry still injects; no crash."""
    client = _FakeClient()
    outcome = _ensure(client, url=url)
    assert [name for name, _ in client.puts] == [CODEGRAPH_SERVER]
    assert "skipped" in outcome and "PAB_MCP_URL" in outcome
    assert CODEGRAPH_SERVER in outcome


@pytest.mark.parametrize("token", [None, "", "   "])
def test_token_unset_skips_pipeline_codegraph_still_injects(token):
    """MCP_AUTH_TOKEN unset -> the same skip ladder: the runtime entry
    cannot carry the reporting bus without its bearer (and the registry
    cannot resolve a host-side placeholder to supply it), so the pipeline
    entry is skipped with a clear log; codegraph still injects."""
    client = _FakeClient()
    outcome = _ensure(client, token=token)
    assert [name for name, _ in client.puts] == [CODEGRAPH_SERVER]
    assert "skipped" in outcome and "MCP_AUTH_TOKEN" in outcome


def test_both_unset_names_both_in_the_skip():
    client = _FakeClient()
    outcome = ensure_mcp_servers(client, url=None, token=None)
    assert [name for name, _ in client.puts] == [CODEGRAPH_SERVER]
    assert "PAB_MCP_URL" in outcome and "MCP_AUTH_TOKEN" in outcome


def test_invalid_url_fails_loudly():
    """The URL is operator-set env, validated http(s): anything else is a
    loud, actionable error (not a confusing downstream failure)."""
    client = _FakeClient()
    with pytest.raises(RuntimeError, match="http"):
        ensure_mcp_servers(client, url="ftp://pab-host/mcp", token=_TOKEN)
    assert client.puts == []


def test_put_fails_pipeline_absent_raises_loudly_before_codegraph():
    """The loud case: the PUT failed AND the re-check confirms the entry is
    ABSENT — the agents would have no way to report, so provisioning fails
    here (actionable guidance + the URL) instead of the node burning its
    2h signal timeout. The codegraph PUT is never attempted (the node is
    failing anyway)."""
    client = _FakeClient(fail={PIPELINE_SERVER}, listing=[])
    with pytest.raises(RuntimeError) as excinfo:
        _ensure(client)
    message = str(excinfo.value)
    assert "cannot inject" in message
    assert _URL in message
    assert client.list_calls == 1  # the presence re-check ran
    assert [name for name, _ in client.puts] == [PIPELINE_SERVER]


def test_put_fails_pipeline_present_proceeds():
    """PUT failed but the entry is registered (drift/reinstall left it):
    log + proceed — the tools are there."""
    client = _FakeClient(
        fail={PIPELINE_SERVER},
        listing=[{"name": PIPELINE_SERVER, "status": {"status": "connected"}}],
    )
    outcome = _ensure(client)
    assert "pre-existing" in outcome
    assert [name for name, _ in client.puts] == [PIPELINE_SERVER, CODEGRAPH_SERVER]


def test_listing_shape_mapping_counts_as_present():
    """The presence check tolerates the name -> status mapping shape too
    (the envelope varies across OpenCode versions)."""
    client = _FakeClient(
        fail={PIPELINE_SERVER},
        listing={PIPELINE_SERVER: {"status": {"status": "failed"}}},
    )
    outcome = _ensure(client)
    assert "pre-existing" in outcome


def test_recheck_failure_is_loud_too():
    """PUT failed and the re-check failed too (the server is unreachable):
    presence is UNCONFIRMED — loud failure (the node's normal path), never
    a silent proceed."""
    client = _FakeClient(
        fail={PIPELINE_SERVER}, list_error=OpenCodeError(0, "connection refused")
    )
    with pytest.raises(RuntimeError, match="re-check"):
        _ensure(client)


def test_codegraph_failure_is_never_fatal():
    """A host without the codegraph binary (or any mcp-add hiccup) degrades:
    the outcome says so, provisioning proceeds — the agents fall back to
    grep (the OpenCode spawn failure shows as a ``failed`` status there)."""
    client = _FakeClient(fail={CODEGRAPH_SERVER})
    outcome = _ensure(client)
    assert CODEGRAPH_SERVER in outcome and "failed" in outcome
    assert PIPELINE_SERVER in outcome
    assert [name for name, _ in client.puts] == [PIPELINE_SERVER, CODEGRAPH_SERVER]


# --------------------------------------------------------------------------
# 3b. The client routes (URL building + auth + envelope, real client code)
# --------------------------------------------------------------------------


def _recording_client(seen: dict, payload: Any, status: int = 204) -> OpenCodeClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["raw_path"] = request.url.raw_path
        seen["auth"] = request.headers.get("authorization", "")
        seen["body"] = json.loads(request.content) if request.content else None
        if status == 204:
            return httpx.Response(204)
        return httpx.Response(status, json=payload)

    return OpenCodeClient(
        "http://mock-server", "pw", transport=httpx.MockTransport(handler)
    )


def test_add_mcp_server_puts_the_config_envelope_with_basic_auth():
    seen: dict = {}
    client = _recording_client(seen, None)
    assert client.add_mcp_server(PIPELINE_SERVER, pipeline_config(_URL, _TOKEN)) is None
    assert seen["method"] == "PUT"
    assert seen["raw_path"] == b"/api/experimental/mcp/pipeline"
    assert seen["body"] == {"config": pipeline_config(_URL, _TOKEN)}
    expected = "Basic " + base64.b64encode(b"opencode:pw").decode()
    assert seen["auth"] == expected


def test_add_mcp_server_url_encodes_the_name():
    """The name rides the path like the other path params — percent-encoded
    (a server name with a space must not break the route)."""
    seen: dict = {}
    client = _recording_client(seen, None)
    client.add_mcp_server("my server", {"type": "remote", "url": _URL})
    assert seen["raw_path"] == b"/api/experimental/mcp/my%20server"


def test_list_mcp_servers_unwraps_the_location_data_envelope():
    seen: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        return httpx.Response(
            200,
            json={
                "location": {"directory": "/repo"},
                "data": [{"name": PIPELINE_SERVER, "status": {"status": "connected"}}],
            },
        )

    client = OpenCodeClient(
        "http://mock-server", "pw", transport=httpx.MockTransport(handler)
    )
    listing = client.list_mcp_servers()
    assert seen["method"] == "GET"
    assert seen["path"] == "/api/mcp"
    assert listing == [{"name": PIPELINE_SERVER, "status": {"status": "connected"}}]


def test_list_mcp_servers_raises_on_non_2xx():
    seen: dict = {}
    client = _recording_client(seen, {"message": "boom"}, status=500)
    with pytest.raises(OpenCodeError) as excinfo:
        client.list_mcp_servers()
    assert excinfo.value.status == 500