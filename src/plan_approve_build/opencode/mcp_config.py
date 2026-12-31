"""Runtime MCP injection: the agent toolchain every issue's provisioning
guarantees (issue pab-pipeline-mcp-2).

**Why this exists**: an agent stage's result is the signal it reports through
the pipeline MCP server — an OpenCode server WITHOUT the ``pipeline`` entry
registered gives its agents no way to report at all (the stage would burn its
whole timeout and escalate). The old story required a manual
``opencode mcp add … --global`` on every server machine before the first run
and silently rotted on every reinstall/restart/URL change. This module makes
the registration the SYSTEM's job: the backend injects the entries at
provisioning time — at every ``ensure_worktree`` call (every agent node of
every issue, first run AND retries), against the server that node is about to
run an agent on — via the OpenCode MCP API (``PUT
/api/experimental/mcp/{server}``: "add an MCP server at runtime or replace an
existing one", verified against the published OpenAPI; ``GET /api/mcp`` is the
verification probe).

**The injected set is fixed** (no env knob): ``pipeline`` (the reporting bus,
remote) + ``codegraph`` (code intelligence, local). Replace semantics — the
PUT runs on EVERY call, so drift, reinstalls, and restarts self-heal at the
next node with zero operator action (~2 PUTs per agent node, milliseconds
against stages that wait up to 2h).

**Secrets never touch pap**: the pipeline entry's Authorization header
carries the ``{env:PAB_MCP_TOKEN}`` placeholder — OpenCode resolves it
host-side from the OpenCode server's OWN environment (the manual op: set
``PAB_MCP_TOKEN`` there to the stack's ``MCP_AUTH_TOKEN``; docs/setup.md §2).
The URL (``PAB_MCP_URL``, the backend's env) is operator-set and validated
http(s).

**Failure contract** (enforced by :func:`ensure_mcp_servers`):

- PUT fails AND ``pipeline`` confirmed absent (re-check via ``list_mcp_servers``)
  -> LOUD, actionable error: failing at provisioning beats a 2h
  ``AgentSignalTimeout`` (the node's normal failure path turns it into the
  stage_error escalation with the message as feedback).
- PUT fails but ``pipeline`` present -> log + proceed (the tools are there).
- Server unreachable (the re-check itself fails) -> loud failure (the node's
  normal failure path).
- ``codegraph`` entry failure -> logged only, NEVER fatal: a host without the
  binary degrades (the OpenCode spawn fails -> ``failed`` status -> sessions
  proceed without the tools; agents fall back to grep) — consistent with the
  repo's own ``opencode.json``, which ships the codegraph entry enabled
  unconditionally.
- ``PAB_MCP_URL`` unset -> the pipeline entry is SKIPPED with a clear log
  (codegraph still injects); the docs make setting it mandatory for the
  reporting guarantee.
"""

from __future__ import annotations

import logging
import re
from typing import Any

log = logging.getLogger("plan_approve_build.opencode.mcp_config")

# The injected server names — fixed set, no opt-out (self-healing injection
# owns the agent toolchain on the servers pap drives: an operator who deletes
# a runtime entry gets it re-added at the next issue — that is the feature).
PIPELINE_SERVER = "pipeline"
CODEGRAPH_SERVER = "codegraph"

# The pipeline entry's Authorization header: the placeholder, NEVER the token
# (the secret is resolved host-side by OpenCode from the OpenCode server's
# environment — PAB_MCP_TOKEN there must equal MCP_AUTH_TOKEN on the stack).
_TOKEN_PLACEHOLDER = "Bearer {env:PAB_MCP_TOKEN}"

_URL_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)


def pipeline_config(url: str) -> dict:
    """The ``pipeline`` MCP entry (remote) — mirrors the repo's committed
    ``opencode.json`` entry, with the ``{env:…}`` placeholder instead of a
    literal token. No ``codemode`` key: the server default, exactly like the
    committed entry (the prompts/AGENTS.md address the tools by their
    ``pipeline_<tool>`` names — mirroring the committed config preserves
    today's behavior)."""
    return {
        "type": "remote",
        "url": url,
        "oauth": False,
        "headers": {"Authorization": _TOKEN_PLACEHOLDER},
    }


def codegraph_config() -> dict:
    """The ``codegraph`` MCP entry (local) — mirrors the repo's committed
    entry. ``codemode: false`` is what guarantees the flat
    ``codegraph_codegraph_explore`` names the root AGENTS.md convention uses
    (Code Mode would put them behind a catalog lookup)."""
    return {
        "type": "local",
        "command": ["codegraph", "serve", "--mcp"],
        "disabled": False,
        "codemode": False,
    }


def _server_names(listing: Any) -> set[str]:
    """The server names in a ``list_mcp_servers`` payload — tolerant of the
    envelope shapes the API has been seen with: a list of entries (each
    carrying ``name``/``id``, or a bare string) or a name -> status-entry
    mapping (the entry itself is irrelevant for the presence check; a
    ``servers`` sub-key is unwrapped first)."""
    if isinstance(listing, dict):
        inner = listing.get("servers")
        if isinstance(inner, (dict, list)):
            return _server_names(inner)
        return {str(key) for key in listing}
    if isinstance(listing, list):
        names: set[str] = set()
        for item in listing:
            if isinstance(item, dict):
                for key in ("name", "id"):
                    value = item.get(key)
                    if value:
                        names.add(str(value))
                        break
            elif isinstance(item, str) and item:
                names.add(item)
        return names
    return set()


def _pipeline_registered(client: Any) -> bool:
    """Whether the server's MCP registry currently carries ``pipeline`` (the
    presence re-check behind the failure contract). Raises when the server is
    unreachable — the caller treats that as a loud failure too (presence
    UNCONFIRMED is not "present")."""
    return PIPELINE_SERVER in _server_names(client.list_mcp_servers())


def ensure_mcp_servers(client: Any, *, url: str | None) -> str:
    """Inject the agent toolchain (``pipeline`` + ``codegraph``) into one
    OpenCode server — called at the TOP of every ``ensure_worktree`` (before
    the already-set-up early returns, deliberately: mid-issue restarts,
    config drift, and reinstalls heal at the next node — a resumed agent
    re-gets its tools with zero operator action).

    ``url`` is ``PAB_MCP_URL`` — the address the OpenCode servers use to reach
    the pipeline MCP host (operator-set, validated http(s); unset -> the
    pipeline entry is skipped with a clear log). PUT-per-call = replace
    semantics: the current env URL is re-asserted every issue, so a changed
    PAB_MCP_URL converges at the next run.

    Returns a short outcome string for the provisioning log (the failure
    contract above decides what raises and what only warns).
    """
    url = (url or "").strip()
    outcomes: list[str] = []

    if url:
        if not _URL_SCHEME_RE.match(url):
            raise RuntimeError(
                f"PAB_MCP_URL must be an http(s) URL — the address the "
                f"OpenCode servers use to reach the pipeline MCP host "
                f"(e.g. http://<stack-host>:2027/mcp) — got: {url!r}"
            )
        try:
            client.add_mcp_server(PIPELINE_SERVER, pipeline_config(url))
            outcomes.append(PIPELINE_SERVER)
        except Exception as exc:  # noqa: BLE001 — the contract decides below
            try:
                present = _pipeline_registered(client)
            except Exception as check_exc:  # noqa: BLE001
                raise RuntimeError(
                    f"cannot inject the pipeline MCP server into the OpenCode "
                    f"server ({exc}), and the registry re-check failed too "
                    f"({check_exc}) — the server may be unreachable, and the "
                    f"agents would be unable to report: check the server "
                    f"URL/password (opencode serve prints a new one on every "
                    f"restart) and that the pipeline MCP host ({url}) is "
                    f"reachable"
                ) from check_exc
            if not present:
                raise RuntimeError(
                    f"cannot inject the pipeline MCP server into the OpenCode "
                    f"server ({exc}) and the entry is absent — the agents "
                    f"would be unable to report their stage results: check "
                    f"the server URL/password and that the pipeline MCP host "
                    f"({url}) is reachable"
                ) from exc
            log.warning(
                "pipeline MCP injection failed (%s) but the entry is already "
                "registered — proceeding",
                exc,
            )
            outcomes.append(f"{PIPELINE_SERVER} (pre-existing)")
    else:
        log.info(
            "PAB_MCP_URL is unset — skipping the pipeline MCP injection "
            "(agent stages cannot report without it; the codegraph entry "
            "still injects)"
        )
        outcomes.append(f"{PIPELINE_SERVER} skipped (PAB_MCP_URL unset)")

    try:
        client.add_mcp_server(CODEGRAPH_SERVER, codegraph_config())
        outcomes.append(CODEGRAPH_SERVER)
    except Exception as exc:  # noqa: BLE001 — never fatal by contract
        log.warning(
            "codegraph MCP injection failed — proceeding without it (the "
            "agents degrade to grep; install codegraph on the server host or "
            "check `opencode mcp list`): %s",
            exc,
        )
        outcomes.append(f"{CODEGRAPH_SERVER} failed (non-fatal)")

    return "; ".join(outcomes)
