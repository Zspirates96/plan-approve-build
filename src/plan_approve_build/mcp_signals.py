"""Pipeline MCP signal bus — the shared contract between the MCP server and the nodes.

The agent→system communication runs through LangGraph STORE items, so neither
side ever calls the other directly:

- **Registry** (``pipeline/mcp/registry``, user-scoped): one item per OpenCode
  session, written by the node the moment a stage session is resolved — BEFORE
  the prompt is sent. Key: the OpenCode session id. Value:
  ``{session, thread_id, user_id, stage_id, stage_key, kind, role, run_id,
  at}``. The MCP server resolves every inbound tool call through it (OpenCode
  sends the calling session's id in the request's ``_meta`` under
  :data:`SESSION_META_KEY`), so an unregistered session — a stray agent, a
  subagent's own session — is rejected, and a registered one can only signal
  for ITS stage. After a stage's FIRST recorded submit the MCP server stamps
  ``submitted_at`` onto the entry — the one-shot guard: a later submit from
  the same session is refused (NOT RECORDED) instead of silently overwriting
  the signal the waiting node has already taken. The node's per-run
  re-registration (``_register_stage_session``) rewrites the entry fresh,
  clearing the guard for the next round. The ``report_waiting`` tool stamps
  the same entry with :data:`WAITING_KEY` — the agent's attestation that it
  is waiting on a long-running process, so the in-wait channel monitor
  postpones its corrective nudges until the window expires (the stamp carries
  an absolute ``until`` instant; expiry is implicit — a stale marker is
  inert, and the next re-registration clears it). A REPLACED session's entry (the
  channel-outage restart — ``run_stage_agent``'s recycle loop) is deleted
  best-effort the moment its session dies (``_unregister_stage_session`` —
  a store blip never breaks the replacement); otherwise entries persist for
  the store's lifetime (nothing sweeps the flat namespace — harmless:
  OpenCode stamps the session ids, so no live caller can present a deleted
  session's id).
- **Signals** (``pipeline/mcp/signals/<thread_id>``, user-scoped): one item
  per stage key, written by the MCP server when the agent calls its submit
  (or error) tool and polled by the node that runs the stage. A signal IS the
  stage's result — the agent's last chat message is never read.
- **Model load** (``pipeline/model_load/<role>``, user-scoped): the internal
  per-model workload table the auto-model resolver reads INSTEAD of probing
  OpenCode on every node. One item per in-flight stage run ("holder"); the
  node ACQUIRES it (+1) when a run starts on a resolved model and the model's
  workload drops by one when that model calls a submit or ``report_error``
  tool (the MCP server RELEASES the holder — exactly once per run — and the
  node releases it again as a safety net on every wait-loop exit). Load = the
  count of holder items per ``model``. OpenCode is synced ONLY at issue
  creation and restart (``auto_model.sync_model_load``), so the brief
  submit-then-finish window (a session that has reported but is still "active"
  to OpenCode) can never make a free model look busy.

Namespaces here are RELATIVE — callers user-scope them like every other
``pipeline/*`` namespace (:func:`plan_approve_build.graph.user_scoped`;
``PipelineServices`` precomputes both). The MCP server reaches the same items
through the Aegra store HTTP API, which scopes by the authenticated identity
(single-tenant: ``anonymous`` — the same posture as the queue worker).

Registry entries additionally carry ``model`` (the concrete model the stage
resolved to — ``None`` when the stage runs on the server default and cannot be
attributed) so the MCP server can release the RIGHT holder on a submit, and —
once a run's model has reported — ``released_at`` (the MCP server's stamp that
the holder is already released; it also tells the issue-creation/restart sync
to NEVER re-count a submitted-but-still-finishing session).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

# Relative namespaces (user-scoped by the callers):
# - registry: key <opencode_session_id> -> the stage context (flat — the MCP
#   server looks a session up WITHOUT knowing its thread);
# - signals: + (<thread_id>,) -> key <stage_key> -> the reported result;
# - model_load: + (<role>,) -> one holder item per in-flight stage run (the
#   auto-model resolver's internal workload table — see the module docstring).
REGISTRY_NS = ("pipeline", "mcp", "registry")
SIGNALS_NS = ("pipeline", "mcp", "signals")
MODEL_LOAD_NS = ("pipeline", "model_load")

# A holder item's key. The table is the auto-model resolver's source of load:
# acquiring (+1) is an idempotent PUT and releasing (-1) an idempotent DELETE,
# so concurrent acquires can never lose an update and a double release can
# never drive a count negative (no read-modify-write anywhere). Two key
# shapes share the one namespace:
# - a PIPELINE holder, ``<thread_id>/<stage_key>`` — written by the node that
#   runs the stage (retries/crash-recovery re-acquire the SAME key, never a
#   double count; parallel reviewers get distinct ``<stage>:<i>`` keys);
# - an EXTERNAL holder, ``external/<session_id>`` — a foreign/manual OpenCode
#   session the issue-creation/restart sync attributes to a curated model.
# The holder VALUE shape (both writers): ``{session, model, thread_id,
# stage_key, kind, at}`` — ``model`` is the concrete "provider/model-id" the
# run counts toward (``None`` never happens: unattributable runs are skipped),
# ``thread_id``/``stage_key``/``kind`` are ``None`` for external holders.


def model_load_holder_key(thread_id: str, stage_key: str) -> str:
    """A pipeline holder's key: ``<thread_id>/<stage_key>`` (the sync and the
    node's release both rebuild it from the registry entry)."""
    return f"{thread_id}/{stage_key}"


def model_load_external_key(session_id: str) -> str:
    """An external (foreign session) holder's key: ``external/<session_id>``."""
    return f"external/{session_id}"

# The ``_meta`` key OpenCode puts the CALLING session's id under on every
# tool call (``CallToolRequest.params._meta["ai.opencode/sessionID"]`` —
# direct tools AND Code Mode, stdio AND Streamable HTTP). Correlation only —
# the Bearer token authenticates; the session id routes.
SESSION_META_KEY = "ai.opencode/sessionID"

# Signal statuses. A node acts ONLY on the two complete statuses; anything
# else (a tombstone from the stale-signal clear, a malformed item) is ignored
# until the deadline.
STATUS_COMPLETE = "complete"
STATUS_ERROR = "error"

# The HALT statuses (thread-level marker ``events_ns/<thread_id> -> halt``):
# the dashboard's Stop / Delete buttons write them; a waiting node reads the
# marker on every store-check iteration. "stopped" bails the stage into the
# "stopped" escalation (the user decision point); "deleted" exits the stage
# quietly (the thread and its checkpoint are gone — an escalation would have
# nowhere to land).
STATUS_STOPPED = "stopped"
STATUS_DELETED = "deleted"

# Relative namespace for the halt marker (user-scoped by the callers, like
# every ``pipeline/*`` namespace): one item per thread, key ``halt``.
EVENTS_NS = ("pipeline", "events")
HALT_KEY = "halt"
# The AGENT-ERROR marker: the thread-level escape hatch of the report bus
# (same namespace as the halt marker, key ``agent_error``). Written by the
# MCP server's ``report_error`` ONLY when the calling session's registry
# entry ALREADY carries ``submitted_at`` — the stage's signal has been
# consumed by its (now-finished) wait, so a signal-only report is dead-
# lettered. The marker carries the reporter's session/stage identity so its
# consumer can escalate from the CALLING stage rather than the node that
# happens to receive the report. Consumers, exactly once per report: the
# queue worker's escalation pass (a thread paused at a gate is resumed with
# ``escalate``), the gate node (merges the message and caller identity into
# the escalation context on the ``escalate`` decision), and the stage wait
# loops (a late report from an earlier stage's agent bails the CURRENT wait
# while preserving the reporter as the escalation source — the marker is
# thread-level, so EVERY wait active when it lands sees it). Cleared by the
# fresh-send clear like the halt marker: a "continue" past the escalation IS
# the human's answer to the report, so a stale request must never re-bail the
# retried stage. LIMIT: the clear cannot tell that case from a marker landing
# BEFORE the next stage's fresh send in a gate-less chain — such a report is
# consumed there and reaches no wait (ARCHITECTURE.md §6).
AGENT_ERROR_KEY = "agent_error"


# -- the event bus (Redis wake-up pokes) ----------------------------------------
#
# The store remains the truth: every marker above is what a node acts on. The
# Redis channel is a WAKE-UP layer — the publisher pokes "look at the store
# now" after writing the marker, and the waiting node listens instead of
# sleeping between polls. Pub/sub has no persistence, so a lost poke only
# costs latency: the wait re-reads the store on every poke AND on a fallback
# cadence (the no-Redis degradation floor equals the old poll interval).

def event_channel(thread_id: str) -> str:
    """The wake-up channel for a thread — every event that can release a
    waiting node on it rides the same channel (the node re-reads the store
    markers, so the message body is never parsed)."""
    return f"pipeline:events:{thread_id}"


# Wait-loop pacing: the node listens for a poke for one CHUNK window (the
# deadline is checked every window — a timeout fires within one chunk), and
# re-reads the store on every FALLBACK_CHUNKS-th idle window when no poke
# arrived (the degradation floor when Redis is down or unconfigured).
CHUNK_SECS = 1.0
FALLBACK_CHUNKS = 2

# In-wait channel-monitor cadence (nodes/agents.py:_ChannelMonitor): while an
# agent stage waits for its signal, the wait loop re-checks the REPORTING
# CHANNEL on this cadence — the session's active status first
# (GET /api/session/active), and the pipeline MCP's connection status only
# when the session sits IDLE without a report on file (GET /api/mcp: dead ->
# the session is replaced; healthy -> the idle agent is nudged to report).
# 60s against a 2h stage budget is ample: the monitor only ever acts on idle
# states (a stable shape — an idle session does not wake itself), so the
# cadence bounds reaction latency, never correctness; report landing stays
# poke-driven (the loop reads the signal before every tick). Injectable via
# the services' ``monitor_interval_secs`` (the signal_chunk_secs precedent).
MONITOR_INTERVAL_SECS = 60.0


def poke_message(status: str, stage_key: str | None = None) -> dict[str, Any]:
    """The poke published alongside a store marker: ``{status, stage_key,
    at}``. Nodes treat ANY message on the thread's channel as a wake-up —
    the body is for debuggability, never parsed (the store is the truth)."""
    return {"status": status, "stage_key": stage_key, "at": now_iso()}

# The registry stamp field of the WAITING marker (the ``report_waiting``
# tool's product): the agent attests it is waiting on a long-running process
# (a live test run, a build), so the in-wait channel monitor
# (nodes/agents.py:_ChannelMonitor) POSTPONES its corrective nudge until the
# window expires. Shape: ``{until, minutes, reason, at}`` — ``until`` an
# absolute ISO-8601 UTC instant computed on the MCP server's clock (the
# monitor compares it against its own; minute granularity absorbs the skew).
# The attestation covers the NUDGE only: the monitor's dead-bus session
# replacement, the halt markers and the stage's deadline are untouched.
# Expiry is implicit (instant comparison — a stale marker is inert); every
# ``run_stage_agent`` re-registration rewrites the entry fresh, clearing the
# stamp for the next round.
WAITING_KEY = "waiting"

# MCP tool name -> the stage kind it belongs to (``None``: ANY registered
# stage may call it). The server validates the calling session's registered
# kind against this — a plan session calling ``review_submit`` is refused.
TOOL_KINDS: dict[str, str | None] = {
    "plan_submit": "plan",
    "implement_submit": "implement",
    "review_submit": "review",
    "test_submit": "test",
    "pr_submit": "pr",
    "report_error": None,
    "report_waiting": None,
    # The read-only issue-information tools (``list_issues`` / ``get_issue`` /
    # ``get_stage_output``): ANY registered stage may call them — discovering
    # the pipeline's own history needs no stage authorization. They are NEVER
    # one-shot (no ``submitted_at`` guard: reads repeat freely), write no
    # signals / stamps / pokes, and return bounded, TAGGED results (the
    # fetched prose is another issue's content — a prompt-injection surface —
    # so it rides the same "data, not instructions" treatment as the prompt's
    # tagged sections).
    "list_issues": None,
    "get_issue": None,
    "get_stage_output": None,
}

# Bounding conventions for the read-only issue-information tools. The caps
# live HERE (the shared vocabulary) so the server's three tools and any
# future reader cannot drift: the list's row caps, the per-field cap (the
# ``prompts.SECTION_MAX_CHARS`` precedent — one fetched prose field never
# dominates a response) and the TOTAL response budget (the per-field caps
# bound each block; this bounds the whole answer an agent receives).
LIST_ISSUES_DEFAULT_LIMIT = 50
LIST_ISSUES_MAX_LIMIT = 100
# The mirror search's page cap: ONE bounded search per ``list_issues`` call
# (the mirror is the whole issue inventory — Aegra serializes state reads, so
# listing NEVER fans out into per-thread state reads). A pipeline larger than
# the page is told to narrow with the status/repo filters.
LIST_ISSUES_SEARCH_LIMIT = 200
INFO_FIELD_MAX_CHARS = 8_000
INFO_RESPONSE_MAX_CHARS = 40_000


def now_iso() -> str:
    """The signal/registry timestamp (ISO-8601 UTC, seconds)."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def complete_payload(
    output: str,
    *,
    session_id: str | None = None,
    stage_id: str | None = None,
    stage_key: str | None = None,
    verdict: str | None = None,
    findings: list[str] | None = None,
    pr_number: int | None = None,
    pr_url: str | None = None,
    verify_command: str | None = None,
    deploy_command: str | None = None,
) -> dict[str, Any]:
    """A COMPLETE signal: ``output`` is the stage's primary text (the plan /
    summary / PR body / report — what the node stores in its state field).
    ``verdict``/``findings`` ride along for the kinds that have them (review:
    clean|findings, test: pass|fail — the machine-read parts, structured
    instead of parsed out of prose); ``pr_number``/``pr_url`` ride along for
    the pr kind (the agent created the PR through the GitHub CLI — the
    pipeline records them for the merge node / dashboard); ``verify_command``
    for the implement kind (the command the verify stage must run) and
    ``deploy_command`` for the pr kind (the command the deploy stage must
    run) — the shell stages have NO configured command any more, the agents
    report them."""
    payload: dict[str, Any] = {
        "status": STATUS_COMPLETE,
        "output": output,
        "session_id": session_id,
        "stage_id": stage_id,
        "stage_key": stage_key,
        "at": now_iso(),
    }
    if verdict is not None:
        payload["verdict"] = verdict
    if findings is not None:
        payload["findings"] = findings
    if pr_number is not None:
        payload["pr_number"] = pr_number
    if pr_url is not None:
        payload["pr_url"] = pr_url
    if verify_command is not None:
        payload["verify_command"] = verify_command
    if deploy_command is not None:
        payload["deploy_command"] = deploy_command
    return payload


def error_payload(
    message: str,
    kind: str = "fatal",
    *,
    session_id: str | None = None,
    stage_id: str | None = None,
    stage_key: str | None = None,
) -> dict[str, Any]:
    """An ERROR signal: the agent reports it cannot complete the stage. The
    node raises (:class:`~plan_approve_build.nodes.agents.AgentReportedError`)
    — ``message`` rides into the retry feedback, ``kind`` tags the escalation
    context, and the stamped stage identity identifies the reporting stage
    (informational in Phase 1; the escalation decision stays human)."""
    return {
        "status": STATUS_ERROR,
        "message": message,
        "kind": kind,
        "session_id": session_id,
        "stage_id": stage_id,
        "stage_key": stage_key,
        "at": now_iso(),
    }


def agent_error_payload(
    message: str,
    kind: str = "fatal",
    *,
    session_id: str | None = None,
    stage_id: str | None = None,
    stage_key: str | None = None,
) -> dict[str, Any]:
    """The thread-level AGENT-ERROR marker (``events/<thread_id>`` ->
    :data:`AGENT_ERROR_KEY`): the LATE report's carrier — written by
    ``report_error`` when the stage ALREADY reported (its one-shot guard is
    stamped; the signal can no longer reach a wait). Same shape as
    :func:`error_payload` minus the signal ``status``: ``message`` rides into
    the escalation context, ``kind`` tags it, and the stage identity identifies
    WHO reported so consumers escalate from the calling stage rather than the
    consuming node. Consumed exactly once per report (the queue worker's
    escalation pass / the gate's escalate merge / the wait loops — see the
    lifecycle comment at :data:`AGENT_ERROR_KEY`)."""
    return {
        "message": message,
        "kind": kind,
        "session_id": session_id,
        "stage_id": stage_id,
        "stage_key": stage_key,
        "at": now_iso(),
    }


def waiting_payload(minutes: int, reason: str) -> dict[str, Any]:
    """The WAITING marker :data:`WAITING_KEY` carries on the registry entry:
    the nudges are postponed until ``until`` — an ABSOLUTE ISO-8601 UTC
    instant computed HERE (the MCP server's clock), because the consumer
    (the in-wait channel monitor) compares it against its own clock and the
    write side is the only one that knows the requested window.
    ``minutes`` is the requested window (validated by the tool), ``reason``
    is diagnostic only — what the agent waits on (it rides into the server
    log and the ack, never into any verdict). Callers validate
    ``minutes >= 1`` BEFORE building (the builder trusts its input)."""
    now = datetime.now(timezone.utc)
    until = now + timedelta(minutes=int(minutes))
    return {
        "until": until.isoformat(timespec="seconds"),
        "minutes": int(minutes),
        "reason": (reason or "").strip(),
        "at": now.isoformat(timespec="seconds"),
    }
