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
PUT runs on EVERY call, so drift, reinstalls, restarts, and token rotation
self-heal at the next node with zero operator action (~2 PUTs per agent node,
milliseconds against stages that wait up to 2h).

**The bearer token (verified constraint, opencode v2.6.x)**: the pipeline
entry's ``Authorization`` header carries the stack's bearer, resolved by the
CALLER from its own environment (``MCP_AUTH_TOKEN`` — the same secret the
pipeline MCP server gates on and the backend process already carries via
``.env``). The runtime registry does NOT resolve host-side ``{env:…}``
placeholders: against a real ``opencode serve`` v2.6.7, every placeholder
syntax (``{env:VAR}``, ``${env:VAR}``, ``${VAR}``, ``$env:VAR``) rides
through raw and the entry lands at ``needs_auth`` (HTTP 401 from the MCP
host), while a literal header connects; the config-patch route
(``experimental.config.update``) does not accept ``mcp`` fields at all
(``Config.Patch`` whitelists ``shell``/``agents``/``experimental.mcp_apps``).
Placeholder interpolation is a CONFIG-FILE feature (``ConfigVariable.substitute``
runs on config text at load) — the runtime path bypasses it. So the runtime
injector carries the literal, with a deliberately narrow exposure:

- the token appears in NO pap artifact — source, git, the store, the
  dashboard, or any config file on any disk: the runtime registry is
  MEMORY-ONLY (verified: PUT leaves no config file behind; entries live
  "until restart", and a restart rotates the serve password anyway — the
  next issue re-injects with the current token, which also makes rotation
  self-healing);
- it crosses the wire only on the backend→OpenCode API call — the SAME
  authenticated channel that already carries the OpenCode server password
  (Basic auth) — and lands only in the OpenCode server's process memory;
- the documented manual pattern (config-file entry + ``PAB_MCP_TOKEN`` in
  the OpenCode server's environment, ``{env:…}`` placeholder) remains for
  hand registration and interactive sessions (docs/setup.md §2).

The URL (``PAB_MCP_URL``, the backend's env) is operator-set and validated
http(s). Both values come from the caller's environment: unset URL OR unset
token → LOUD failure (:class:`RuntimeError` naming what is missing, BEFORE
any PUT) — the injection cannot produce a reporting bus without both, and a
stage without the bus cannot report at all, so provisioning must not proceed
(the node's normal failure path turns it into the stage_error escalation).

**Failure contract** (enforced by :func:`ensure_mcp_servers`):

- ``PAB_MCP_URL`` OR ``MCP_AUTH_TOKEN`` unset → LOUD, actionable error
  before any PUT (fail at provisioning, never a silent skip: a run whose
  agents cannot report would otherwise burn its whole signal timeout).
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

_URL_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)


def pipeline_config(url: str, token: str) -> dict:
    """The ``pipeline`` MCP entry (remote) — mirrors the repo's committed
    ``opencode.json`` shape; the ONLY difference is the credential: the
    bearer is the literal value the caller resolved from its environment
    (``MCP_AUTH_TOKEN``), because the runtime registry does not interpolate
    ``{env:…}`` placeholders (see the module docstring). No ``codemode``
    key: the server default, exactly like the committed entry (the
    prompts/AGENTS.md address the tools by their ``pipeline_<tool>`` names —
    mirroring the committed config preserves today's behavior)."""
    return {
        "type": "remote",
        "url": url,
        "oauth": False,
        "headers": {"Authorization": f"Bearer {token}"},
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


def ensure_mcp_servers(client: Any, *, url: str | None = None, token: str | None = None) -> str:
    """Inject the agent toolchain (``pipeline`` + ``codegraph``) into one
    OpenCode server — called at the TOP of every ``ensure_worktree`` (before
    the already-set-up early returns, deliberately: mid-issue restarts,
    config drift, and reinstalls heal at the next node — a resumed agent
    re-gets its tools with zero operator action).

    ``url`` is ``PAB_MCP_URL`` and ``token`` is ``MCP_AUTH_TOKEN`` — both the
    backend's environment: the URL is the address the OpenCode servers use
    to reach the pipeline MCP host (operator-set, validated http(s)), the
    token the bearer the runtime entry carries (the runtime registry cannot
    resolve host-side placeholders — module docstring). EITHER unset → LOUD
    failure (:class:`RuntimeError` naming what is missing, before any PUT):
    the reporting bus cannot be registered without both, so provisioning
    fails here instead of running agents that cannot report. PUT-per-call =
    replace semantics: the current env values are re-asserted every issue,
    so a changed URL or a rotated token converges at the next run.

    Returns a short outcome string for the provisioning log (the failure
    contract above decides what raises and what only warns).
    """
    url = (url or "").strip()
    token = (token or "").strip()
    outcomes: list[str] = []

    missing = [
        name
        for name, value in (("PAB_MCP_URL", url), ("MCP_AUTH_TOKEN", token))
        if not value
    ]
    if missing:
        # LOUD, before ANY PUT: the runtime entry needs the literal bearer
        # AND the URL — a silent skip would run agents that cannot report
        # (the old behavior burned the whole signal timeout before the
        # stage_error escalation; failing at provisioning is immediate and
        # the message says exactly what to set and where).
        raise RuntimeError(
            f"the pipeline MCP server cannot be injected — "
            f"{' + '.join(missing)} unset in the backend environment: the "
            f"runtime entry carries the bearer as a literal (the registry "
            f"cannot interpolate host-side placeholders) and the URL is the "
            f"address the OpenCode servers use to reach the pipeline MCP "
            f"host — without both, agent stages have no way to report. Set "
            f"{' and '.join(missing)} where the backend runs (the API "
            f"service's environment in docker-compose) and restart"
        )
    if not _URL_SCHEME_RE.match(url):
        raise RuntimeError(
            f"PAB_MCP_URL must be an http(s) URL — the address the "
            f"OpenCode servers use to reach the pipeline MCP host "
            f"(e.g. http://<stack-host>:2027/mcp) — got: {url!r}"
        )
    try:
        client.add_mcp_server(PIPELINE_SERVER, pipeline_config(url, token))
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