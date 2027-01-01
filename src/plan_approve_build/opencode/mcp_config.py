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
remote) + ``codegraph`` (code intelligence, local) + ``playwright`` (browser
automation, remote — the stack-local Playwright MCP service the PAB backend
runs, issue playwright-mcp-3). Replace semantics — the PUT runs on EVERY call,
so drift, reinstalls, restarts, and token rotation self-heal at the next node
with zero operator action (~3 PUTs per agent node, milliseconds against stages
that wait up to 2h).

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

**The readiness gate — registered is not available** (the reporting-channel
guarantee, issue thread-3 post-mortem): a 204 from the registry PUT proves the
ENTRY landed, never that the OpenCode server's MCP client is CONNECTED to the
host — against a real stack a ~5s deploy blip recreated the pipeline MCP
container, the server's client exhausted its reconnect budget (3 attempts in
3.4s, then silence), and every later injection "succeeded" while the sessions
created against it resolved WITHOUT the ``pipeline_*`` tools (a session's tool
catalog is snapshotted at creation and never refreshed). So the injector no
longer stops at the PUT: after it lands, :func:`_wait_pipeline_ready` polls
``GET /api/mcp`` (every :data:`MCP_READY_POLL_SECS`) until the ``pipeline``
entry reports ``connected``, and only then proceeds. A stuck entry is STICKY
— verified live against opencode v2.6.7: no passive recovery when the bus
comes back, and a SAME-CONFIG replace-PUT provokes nothing. Each
:data:`MCP_GATE_WINDOW_SECS` window that ends without ``connected`` therefore
fires the revival lever (:func:`_force_reconnect` — ``POST
/api/experimental/mcp/{name}/connect``, verified to force a fresh dial:
``failed``/``disabled`` → ``connected`` in under a second, a safe no-op on a
connected entry), at most :data:`MCP_GATE_LEVER_ATTEMPTS` times — and EVERY
lever gets one full window of observation time (the default budget is
windows x (levers + 1), ~90s: each re-dial gets a window to prove itself
before the gate raises). NO status is a terminal refusal: ``needs_auth``/``disabled``
ride the same cadence (the self-healing philosophy extends — a disconnected
entry is re-connected; a genuine token mismatch survives the levers and is
diagnosed at the end). Budget exhausted (~90s by default) →
:class:`McpBusUnavailable` — LOUD, diagnosed (the observed status + the
entry's error detail ride the message: ``needs_auth`` names the token mismatch,
``failed``/``pending``/absent name the reachability/reconnect failure) — so a
stage fails at provisioning with the diagnosis instead of burning its whole
signal timeout on a reporting path that never existed. The gate runs on EVERY
injection (provisioning, the pre-creation re-assert, a channel restart).

**Failure contract** (enforced by :func:`ensure_mcp_servers`):

- ``PAB_MCP_URL`` OR ``MCP_AUTH_TOKEN`` unset → LOUD, actionable error
  before any PUT (fail at provisioning, never a silent skip: a run whose
  agents cannot report would otherwise burn its whole signal timeout).
- PUT fails AND ``pipeline`` confirmed absent (re-check via ``list_mcp_servers``)
  -> LOUD, actionable error: failing at provisioning beats a 2h
  ``AgentSignalTimeout`` (the node's normal failure path turns it into the
  stage_error escalation with the message as feedback).
- PUT fails but ``pipeline`` present -> log + proceed TO THE READINESS GATE
  (present is not available: the gate decides whether the entry is actually
  CONNECTED).
- Server unreachable (the re-check itself fails) -> loud failure (the node's
  normal failure path).
- Readiness gate: the entry never reaches ``connected`` within the gate's
  budget (windows x (levers + 1), ~90s by default) → :class:`McpBusUnavailable`
  (loud, diagnosed — the same escalation shape as the missing-PUT failures).
- ``codegraph`` entry failure -> logged only, NEVER fatal: a host without the
  binary degrades (the OpenCode spawn fails -> ``failed`` status -> sessions
  proceed without the tools; agents fall back to grep) — consistent with the
  repo's own ``opencode.json``, which ships the codegraph entry enabled
  unconditionally. The gate never applies to codegraph (same posture:
  degraded, not broken).
- ``playwright`` entry failure -> logged only, NEVER fatal (codegraph's
  posture, NOT pipeline's): the browser service runs on the PAB host, so its
  URL (``PAB_PLAYWRIGHT_MCP_URL``) is operator-set and validated http(s).
  Unset -> warn + skip the PUT; invalid or a failed PUT -> warn + proceed;
  the agents fall back to non-browser probes. The readiness gate never
  applies to it either. ONLY ``pipeline`` is mandatory — it is the reporting
  bus every stage's result rides.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

log = logging.getLogger("plan_approve_build.opencode.mcp_config")

# The injected server names — fixed set, no opt-out (self-healing injection
# owns the agent toolchain on the servers pap drives: an operator who deletes
# a runtime entry gets it re-added at the next issue — that is the feature).
PIPELINE_SERVER = "pipeline"
CODEGRAPH_SERVER = "codegraph"
PLAYWRIGHT_SERVER = "playwright"

_URL_SCHEME_RE = re.compile(r"^https?://", re.IGNORECASE)

# The readiness gate's cadence (module docstring): poll the registry every
# MCP_READY_POLL_SECS; each MCP_GATE_WINDOW_SECS window that ends without the
# pipeline entry ``connected`` fires the revival lever ONCE, at most
# MCP_GATE_LEVER_ATTEMPTS times — and EVERY lever gets one full window of
# observation time (the default budget is windows x (levers + 1): each
# re-dial gets a window to prove itself before the gate raises). The default
# total (~90s = 30x3) covers a stack restart's boot window (the pipeline MCP
# container answers /health seconds after recreate; the entry's own dial takes
# ~1-2s, observed) while staying far below any stage's signal timeout — a
# gate failure is an immediate, diagnosed escalation, never a burn.
#
# The lever's shape is EMPIRICAL (live experiments against opencode v2.6.7,
# tests/live): a ``failed`` entry is STICKY — the client does not recover
# passively when the bus comes back, and a SAME-CONFIG replace-PUT is a
# no-op (the connection state is untouched). ``POST
# /api/experimental/mcp/{name}/connect`` forces a fresh dial: it revives
# ``failed``/``disabled`` entries in under a second and is a safe no-op on a
# connected entry. :func:`_force_reconnect` implements it — no fallback by
# design (a build without the route degrades to the diagnosed gate timeout,
# never a silent proceed).
MCP_READY_POLL_SECS = 5.0
MCP_GATE_WINDOW_SECS = 30.0
MCP_GATE_LEVER_ATTEMPTS = 2


class McpBusUnavailable(RuntimeError):
    """The pipeline MCP reporting bus is not CONNECTED on an OpenCode server
    (the readiness gate's verdict — registered is not available). Raised at
    injection time with the diagnosis (observed status + the entry's error
    detail) so the stage fails at provisioning with an actionable message
    instead of burning its signal timeout on a reporting path that never
    existed. Tagged ``error_class = "opencode"``: the escalation's "continue"
    retries in a FRESH session — once the bus is back, the new catalog
    resolves with the tools (a session's catalog never refreshes in place)."""

    error_class = "opencode"


def _entry_status(entry: Any) -> str | None:
    """The connection status string inside one registry entry, tolerant of
    the shapes the API has been seen with: ``{"status": {"status": "...",
    "error": ...}}`` (opencode v2.6.x — the live-injection test's shape), a
    bare ``{"status": "..."}`` string, or a bare string entry. ``None`` when
    the entry carries no readable status (presence alone proves nothing —
    the gate demands ``connected``)."""
    if isinstance(entry, dict):
        status = entry.get("status")
        if isinstance(status, dict):
            value = status.get("status")
            return str(value) if value else None
        if isinstance(status, str) and status:
            return status
        return None
    if isinstance(entry, str) and entry:
        return entry
    return None


def _entry_error(entry: Any) -> str | None:
    """The entry's error/detail text (``status.error`` / ``status.message``)
    when it carries one — the diagnosis rides the gate's failure message."""
    if isinstance(entry, dict) and isinstance(entry.get("status"), dict):
        status = entry["status"]
        for key in ("error", "message"):
            value = status.get(key)
            if value:
                return str(value)[:200]
    return None


def _pipeline_entry(listing: Any) -> tuple[str | None, Any]:
    """``(status, entry)`` for the ``pipeline`` entry in a
    ``list_mcp_servers`` payload — ``(None, None)`` when the entry is absent
    or the shape carries no readable status. Tolerant of the two observed
    listing shapes (a list of ``{name, status}`` entries — or bare strings —
    and a name -> entry mapping; a ``servers`` sub-key is unwrapped first),
    mirroring :func:`_server_names`."""
    if isinstance(listing, dict):
        inner = listing.get("servers")
        if isinstance(inner, (dict, list)):
            return _pipeline_entry(inner)
        for key, value in listing.items():
            if str(key) == PIPELINE_SERVER:
                return _entry_status(value), value
        return None, None
    if isinstance(listing, list):
        for item in listing:
            if isinstance(item, dict):
                name = item.get("name") or item.get("id")
                if str(name or "") == PIPELINE_SERVER:
                    return _entry_status(item), item
            elif isinstance(item, str) and item == PIPELINE_SERVER:
                return None, item
    return None, None


def pipeline_connection(client: Any, *, location: str) -> tuple[bool, str | None, str | None]:
    """``(usable, status, detail)`` for the ``pipeline`` entry in one OpenCode
    server's ``location`` registry: ``usable`` is True ONLY at ``connected``
    (the entry absent, or ``pending``/``failed``/``needs_auth``/``disabled``,
    means the agent's report calls cannot land). ``location`` (the worktree
    directory the agent session runs in) is REQUIRED — the runtime MCP
    registry is LOCATION-scoped, so the server's DEFAULT location says
    nothing about what the session actually resolves
    (opencode/client.py ``_mcp_scoped``). ``status``/``detail`` ride the
    caller's diagnostics (the gate's failure message, the channel monitor's
    logs). Raises when the registry itself is unreadable (the server is down)
    — callers decide whether that is a blip (keep polling) or a failure."""
    status, entry = _pipeline_entry(client.list_mcp_servers(location=location))
    return status == "connected", status, _entry_error(entry)


def _bus_diagnosis(status: str | None, detail: str | None, url: str, location: str) -> str:
    """The gate failure's actionable message: the OBSERVED state (never a
    generic timeout) — ``needs_auth`` is the token mismatch (the report's
    "auth failures look identical to downtime"), the rest the
    reachability/reconnect failure. ``location`` (the worktree directory the
    session would run in) is STAMPED in: the registry is location-scoped, so
    WHERE the entry was checked is part of the diagnosis."""
    where = f" at location '{location}'" if location else ""
    if status == "needs_auth":
        return (
            "the pipeline MCP reporting bus is registered on the OpenCode "
            f"server{where} but NOT connected after the readiness wait — "
            "status 'needs_auth': the bearer the runtime entry carries is "
            "being rejected (HTTP 401 from the MCP host). The backend's "
            "MCP_AUTH_TOKEN and the MCP service's token do not match — "
            "align them (the same MCP_AUTH_TOKEN secret on both sides, "
            "docker-compose / .env) and retry. A session created against "
            "this state has no working reporting tools, so this fails here "
            "instead of burning the stage's signal timeout."
        )
    observed = (
        f"last observed status: {status!r}"
        if status
        else "the entry is absent from the server's registry"
    )
    extra = f" ({detail})" if detail else ""
    return (
        f"the pipeline MCP reporting bus is not connected on the OpenCode "
        f"server{where} after the readiness wait — {observed}{extra}. The "
        f"server cannot reach the pipeline MCP host ({url}), or its MCP "
        f"client gave up reconnecting: check that the pipeline MCP service "
        f"is up (its /health answers unauthenticated) and that PAB_MCP_URL "
        f"is reachable FROM the OpenCode server. A session created against "
        f"this state cannot call its submit tools, so this fails here "
        f"instead of burning the stage's signal timeout."
    )


def _force_reconnect(client: Any, *, location: str) -> None:
    """The revival lever: make the OpenCode server RE-DIAL the pipeline MCP
    in ``location`` (the worktree the session runs in — the lever must re-dial
    the entry the SESSION resolves, not the server's default location).

    ``POST /api/experimental/mcp/pipeline/connect`` — verified live against
    opencode v2.6.7: a ``failed`` entry never recovers on its own, and a
    same-config replace-PUT leaves the connection state untouched, but
    ``/connect`` forces a fresh dial (``failed``/``disabled`` → ``connected``
    in under a second; a safe no-op on an already-connected entry). No
    fallback by design — best effort only: a lever that fails (a build
    without the route, a server blip) never masks the polling verdict (the
    gate's deadline decides)."""
    try:
        client.connect_mcp_server(PIPELINE_SERVER, location=location)
        log.info(
            "pipeline MCP not connected — forced a fresh connection "
            "(POST /api/experimental/mcp/pipeline/connect, location %s)",
            location,
        )
    except Exception as exc:  # noqa: BLE001 — the polling verdict stands
        log.warning(
            "pipeline MCP revival failed (%s) — the wait continues on the "
            "polling verdict",
            exc,
        )


def _wait_pipeline_ready(client: Any, *, url: str, timeout: float, location: str) -> None:
    """The readiness gate: poll ``GET /api/mcp`` FOR ``location`` (the
    worktree directory the agent session runs in) until the ``pipeline``
    entry reports ``connected`` (see the module docstring — registered is not
    available, and the registry is LOCATION-scoped: the gate must check the
    location the session resolves, never the server's default). The cadence:
    a read every :data:`MCP_READY_POLL_SECS`; each :data:`MCP_GATE_WINDOW_SECS`
    window that ends without ``connected`` fires the revival lever
    (:func:`_force_reconnect` — a ``failed`` entry is sticky and passive
    reading can never heal it, verified live) at most
    :data:`MCP_GATE_LEVER_ATTEMPTS` times — every lever gets one full window
    of observation time. NO status is terminal: ``needs_auth``/``disabled``
    ride the same cadence (a disconnected entry is re-connected; a genuine
    token mismatch survives the levers and is diagnosed at the end). Raises
    :class:`McpBusUnavailable` (the diagnosis: the last observed status +
    the entry's error detail + the host URL + the location) when ``timeout``
    expires without ``connected``."""
    started = time.monotonic()
    deadline = started + max(0.0, float(timeout))
    next_lever = started + MCP_GATE_WINDOW_SECS
    levers = 0
    while True:
        try:
            usable, status, detail = pipeline_connection(client, location=location)
        except Exception as exc:  # noqa: BLE001 — a registry blip is not yet a verdict
            usable, status, detail = False, None, f"registry read failed: {exc}"
        if usable:
            return
        now = time.monotonic()
        if now >= next_lever and levers < MCP_GATE_LEVER_ATTEMPTS:
            _force_reconnect(client, location=location)
            levers += 1
            next_lever += MCP_GATE_WINDOW_SECS
        if time.monotonic() >= deadline:
            raise McpBusUnavailable(_bus_diagnosis(status, detail, url, location))
        time.sleep(min(MCP_READY_POLL_SECS, max(0.0, deadline - time.monotonic())))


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


def playwright_config(url: str) -> dict:
    """The ``playwright`` MCP entry (remote) — the stack-local browser
    automation server (issue playwright-mcp-3). Same remote shape as the
    pipeline entry, but WITHOUT credentials: the Playwright MCP service is
    unauthenticated, and the wildcard host allowance (``--allowed-hosts=*``)
    plus the headless browser are controlled-network conveniences, not a
    security boundary (docs/setup.md). No bearer, no headers — the URL IS the
    whole entry."""
    return {
        "type": "remote",
        "url": url,
        "oauth": False,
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


def _pipeline_registered(client: Any, *, location: str) -> bool:
    """Whether the server's MCP registry FOR ``location`` currently carries
    ``pipeline`` (the presence re-check behind the failure contract — scoped
    to the location the session runs in, like every other MCP read). Raises
    when the server is unreachable — the caller treats that as a loud failure
    too (presence UNCONFIRMED is not "present")."""
    return PIPELINE_SERVER in _server_names(client.list_mcp_servers(location=location))


def ensure_mcp_servers(
    client: Any,
    *,
    url: str | None = None,
    token: str | None = None,
    playwright_url: str | None = None,
    location: str,
    ready_timeout: float | None = None,
) -> str:
    """Inject the agent toolchain (``pipeline`` + ``codegraph`` +
    ``playwright``) into one OpenCode server's ``location`` runtime MCP set —
    called at every ``ensure_worktree`` AFTER the issue's worktree is
    resolved/created (the entry must land in the WORKTREE's location — the
    directory the agent session runs in — never the server's default), and
    again immediately before every FRESH agent session is created (the
    pre-creation re-assert — :func:`
    plan_approve_build.nodes.agents.run_stage_agent`: the session's catalog
    resolves at creation, so it must resolve against a verified-CONNECTED
    entry in THAT location).

    ``location`` (the absolute worktree directory) is REQUIRED: the OpenCode
    runtime MCP registry is LOCATION-scoped, so an injection (or a gate
    read) against the server's default location says nothing about what the
    issue's worktree sessions resolve — the exact split that once hid
    ``pipeline`` from every agent session while the registry read
    ``connected``.

    ``url`` is ``PAB_MCP_URL`` and ``token`` is ``MCP_AUTH_TOKEN`` — both the
    backend's environment: the URL is the address the OpenCode servers use
    to reach the pipeline MCP host (operator-set, validated http(s)), the
    token the bearer the runtime entry carries (the runtime registry cannot
    resolve host-side placeholders — module docstring). EITHER unset → LOUD
    failure (:class:`RuntimeError` naming what is missing, before any PUT):
    the reporting bus cannot be registered without both, so provisioning
    fails here instead of running agents that cannot report. An empty
    ``location`` fails the same way (the caller's contract, not an env knob).
    PUT-per-call = replace semantics: the current env values are re-asserted
    every issue, so a changed URL or a rotated token converges at the next
    run.

    ``playwright_url`` is ``PAB_PLAYWRIGHT_MCP_URL`` — the address the
    OpenCode servers use to reach the stack-local Playwright MCP service. It
    is OPTIONAL and best effort (codegraph's posture, NOT pipeline's): unset
    → warn + skip the PUT, invalid (not http(s)) → warn + skip, a failed PUT
    → warn + proceed. The agents fall back to non-browser probes; provisioning
    NEVER fails on it.

    After the pipeline entry lands, the READINESS GATE runs before the
    codegraph PUT (a failing pipeline gate must not waste the codegraph PUT,
    same shape as the absent-entry ladder): :func:`_wait_pipeline_ready`
    polls ``location``'s registry until the entry reports ``connected`` —
    registered is not available, AND the check is scoped to the location the
    session resolves (module docstring) — and raises :class:`McpBusUnavailable`
    with the diagnosis (observed status + error detail + host URL + location)
    when it never does. ``ready_timeout`` overrides the gate's budget
    (seconds; the test seam — ``None`` = the full cadence: windows x (levers
    + 1), ~90s by default).

    Returns a short outcome string for the provisioning log (the failure
    contract above decides what raises and what only warns).
    """
    url = (url or "").strip()
    token = (token or "").strip()
    playwright_url = (playwright_url or "").strip()
    location = (location or "").strip()
    outcomes: list[str] = []

    if not location:
        # LOUD, before ANY PUT: location is the CALLER's contract (the
        # worktree directory the agent session runs in), not an env knob. The
        # runtime MCP registry is LOCATION-scoped — an injection (or a gate
        # read) against the server's default location lands/reads where no
        # agent session resolves it (the pipeline-blind-session failure).
        raise RuntimeError(
            "ensure_mcp_servers requires 'location' — the absolute worktree "
            "directory the agent session runs in. The OpenCode runtime MCP "
            "registry is LOCATION-scoped: injecting without it (or against "
            "the server's default location) registers the entry where no "
            "session resolves it, so the agents would be unable to report. "
            "Every provisioning / pre-creation / restart injection passes "
            "the issue's worktree directory."
        )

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
    pre_existing = False
    try:
        client.add_mcp_server(
            PIPELINE_SERVER, pipeline_config(url, token), location=location
        )
    except Exception as exc:  # noqa: BLE001 — the contract decides below
        try:
            present = _pipeline_registered(client, location=location)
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
            "registered — the readiness gate decides whether it is "
            "CONNECTED",
            exc,
        )
        pre_existing = True

    # The readiness gate — registered is not available (module docstring).
    # It runs BEFORE the codegraph PUT: a pipeline gate failure must not
    # waste the codegraph PUT, the same shape as the absent-entry ladder.
    _wait_pipeline_ready(
        client,
        url=url,
        timeout=(
            MCP_GATE_WINDOW_SECS * (MCP_GATE_LEVER_ATTEMPTS + 1)
            if ready_timeout is None
            else max(0.0, float(ready_timeout))
        ),
        location=location,
    )
    outcomes.append(
        f"{PIPELINE_SERVER} (pre-existing, connected)"
        if pre_existing
        else f"{PIPELINE_SERVER} (connected)"
    )

    try:
        client.add_mcp_server(CODEGRAPH_SERVER, codegraph_config(), location=location)
        outcomes.append(CODEGRAPH_SERVER)
    except Exception as exc:  # noqa: BLE001 — never fatal by contract
        log.warning(
            "codegraph MCP injection failed — proceeding without it (the "
            "agents degrade to grep; install codegraph on the server host or "
            "check `opencode mcp list`): %s",
            exc,
        )
        outcomes.append(f"{CODEGRAPH_SERVER} failed (non-fatal)")

    # Playwright — best effort (issue playwright-mcp-3): the stack-local
    # browser automation server. Unlike codegraph (a LOCAL binary the
    # OpenCode server spawns) this is a REMOTE service on the PAB host, so
    # its URL is operator-set (PAB_PLAYWRIGHT_MCP_URL). Missing / invalid /
    # unreachable -> warn and continue (the agents fall back to non-browser
    # probes) — NEVER fatal, codegraph's posture and NOT pipeline's (only
    # the reporting bus is mandatory). No readiness gate: like codegraph, the
    # entry degrades instead of breaking the run.
    if not playwright_url:
        log.warning(
            "playwright MCP injection skipped — PAB_PLAYWRIGHT_MCP_URL is unset "
            "in the backend environment: the agents degrade to non-browser "
            "probes. Set it to the Playwright MCP service's HTTP(S) address "
            "(reachable FROM every OpenCode server that hosts agent sessions, "
            "e.g. http://127.0.0.1:2028/mcp for a co-located stack)"
        )
        outcomes.append(
            f"{PLAYWRIGHT_SERVER} skipped (PAB_PLAYWRIGHT_MCP_URL unset)"
        )
    elif not _URL_SCHEME_RE.match(playwright_url):
        log.warning(
            "playwright MCP injection skipped — PAB_PLAYWRIGHT_MCP_URL must be "
            "an http(s) URL (e.g. http://127.0.0.1:2028/mcp); got: %r — the "
            "agents degrade to non-browser probes",
            playwright_url,
        )
        outcomes.append(f"{PLAYWRIGHT_SERVER} skipped (invalid URL)")
    else:
        try:
            client.add_mcp_server(
                PLAYWRIGHT_SERVER, playwright_config(playwright_url), location=location
            )
            outcomes.append(PLAYWRIGHT_SERVER)
        except Exception as exc:  # noqa: BLE001 — never fatal by contract
            log.warning(
                "playwright MCP injection failed — proceeding without it (the "
                "agents degrade to non-browser probes; check that the "
                "Playwright MCP service is up and PAB_PLAYWRIGHT_MCP_URL is "
                "reachable FROM the OpenCode server): %s",
                exc,
            )
            outcomes.append(f"{PLAYWRIGHT_SERVER} failed (non-fatal)")

    return "; ".join(outcomes)