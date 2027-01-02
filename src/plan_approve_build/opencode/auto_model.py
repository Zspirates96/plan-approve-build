"""The auto-model resolver: system-chosen ("auto") model selection.

When a stage's ``work.model`` is the ``"auto"`` sentinel, the SYSTEM picks
the model — not the user. The choice comes from the Settings-curated ORDERED
priority list (``pipeline/meta`` -> ``models``; first entry = most priority /
most used):

1. Empty list -> the server's own default (:func:`resolve_auto_model`
   returns ``None``; the UI hides the "auto" option then).
2. Exactly one model -> it, NO probes (nothing to choose — issue point 9).
3. More than one, in order:
   a. LOAD read from the INTERNAL holder table (``pipeline/model_load``) —
      the count of in-flight runs pinned to each model on the stage's role.
      The table is maintained by the pipeline itself (the node acquires a
      holder when a run starts on a resolved model; the MCP server and the
      node release it when that model calls a submit / ``report_error``
      tool) — NOT by probing OpenCode. Every ``work.model`` form is
      normalized to the ``provider/model-id`` attribution key
      (:func:`resolved_model_ref`) at acquire / registry-stamp time, so a
      dict pin counts and releases EXACTLY like a string pin — only a
      server-default run (``None``) stays unattributed. That is the fix for
      the submit-window race: after a model submits its node output its
      "active" for a brief moment while the turn finishes, and the old
      per-node probe read it as busy; the table releases the model the
      INSTANT it reports, so the next node sees it free. A curated model is
      IDLE when no holder counts it.
   b. Idle models (no holder): AVAILABILITY probe on the idle set
       (``POST /api/experimental/generate/text`` with a tiny prompt —
       ``GET /api/model`` lists REGISTERED models, which does NOT mean
       usable). The probe runs whenever the idle set is NON-EMPTY — even for
       EXACTLY ONE idle model: the first usable model in priority order wins
       (more than one idle model is probed CONCURRENTLY). An idle model
       whose probe fails is skipped for this resolution; if every idle
       probe fails, the fallback below still chooses a model.
   c. FALLBACK (no usable idle model — every model in use, or every idle
      model's availability probe failed): the model with the FEWEST holders
      wins; equal load is broken by priority order. This is the least-loaded
      choice, applied silently so the stage can proceed.

"Load" is therefore the integer count of in-flight pipeline runs (plus
sync-seeded foreign sessions) pinned to each curated model — not token
throughput, latency, or CPU. The resolver re-evaluates it FROM THE TABLE on
every agent-node execution and makes NO OpenCode state probe per resolution.

The table is re-synced with OpenCode ONLY at the two points — issue creation
and worker restart (:func:`sync_model_load`). "Issue creation" means the
thread's FIRST agent run of a FRESH-START cycle: the guard fires while both
``state.sessions`` and ``state.stage_models`` are empty, and an escalation
``restart`` wipes both — so a restarted pipeline re-arms the guard and
re-syncs on its first agent run. Between syncs the pipeline tracks state
through the MCP tool calls the model makes, so a foreign session
starting/stopping mid-issue is only noticed at the next sync (a bounded,
self-healing drift).

The availability probe and the sync target the stage's ROLE server ONLY
(``services.client_for(role)`` — the server that will host the session:
plan/implement/review/pr -> dev, test -> test). Deploy/verify are shell stages
(no agent), so the resolver never runs for them and the production server is
never probed.

EVERY probe is best effort: a probing failure degrades gracefully — the
model simply stays a candidate / counts as unusable for THIS resolution
(availability) and is reconsidered at the next one ("will be back online
later"). :func:`resolve_auto_model` never raises: auto selection must not
introduce a new failure mode for stages.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any

from plan_approve_build.mcp_signals import (
    model_load_external_key,
    model_load_holder_key,
    now_iso,
)

# The sentinel a stage's ``work.model`` carries to ask the system to pick.
AUTO_MODEL = "auto"

# The availability probe: a tiny one-shot generation (the reply text is
# ignored — success is all that matters). The timeout caps a hung provider
# (a timed-out model counts as unusable THIS resolution; the next resolution
# probes again).
PROBE_PROMPT = "ping"
MODEL_PROBE_TIMEOUT_SECS = 30.0


def is_auto_model(model: Any) -> bool:
    """True when the stage's model option is the ``"auto"`` sentinel
    (string, stripped, case-insensitive — anything else, including a
    ``{providerID, id}`` object, is not)."""
    return isinstance(model, str) and model.strip().lower() == AUTO_MODEL


def _ref_of(model: Any) -> str | None:
    """A session's ``model`` object ({providerID, id}) -> "provider/id", or
    None when it carries no explicit model (server-default session — cannot
    be attributed to a curated model)."""
    if not isinstance(model, dict):
        return None
    provider = model.get("providerID") or model.get("provider")
    model_id = model.get("id") or model.get("model")
    if not provider or not model_id:
        return None
    return f"{provider}/{model_id}"


def _ordered_models(services: Any) -> list[str]:
    """The Settings priority list as clean strings, deduped defensively
    (keep the FIRST occurrence — the earlier position IS the priority)."""
    raw = getattr(services, "auto_models", None) or []
    ordered: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, str):
            continue
        text = item.strip()
        if text and text not in seen:
            seen.add(text)
            ordered.append(text)
    return ordered


def resolves_by_load(services: Any) -> bool:
    """True when the resolver would make a LOAD-BASED choice for an "auto"
    stage on this services config — i.e. more than one curated model (the
    empty list and the single model short-circuit with no choice to make, so
    neither consults the load table). The issue-creation sync in
    :func:`~plan_approve_build.nodes.agents.run_stage_agent` uses this to skip
    the OpenCode probe when there is nothing for it to inform."""
    return len(_ordered_models(services)) >= 2


def _active_session_refs(client: Any) -> dict[str, str | None]:
    """``{session_id: model_ref}`` for every session OpenCode reports ACTIVE on
    this server (the sync's probe — ``GET /api/session/active`` + a per-session
    ``GET /api/session/{id}`` to read the pinned model, which the active
    listing does not carry). ``model_ref`` is the session's ``"provider/id"``
    or ``None`` (no explicit model — cannot be attributed); a session that
    cannot be read carries ``None``. An UNREACHABLE server raises through (the
    caller degrades and leaves the table untouched)."""
    active = client.list_active_sessions()
    refs: dict[str, str | None] = {}
    for sid in active or {}:
        try:
            sess = client.get_session(sid)
        except Exception:  # noqa: BLE001 — an unreadable session contributes nothing
            refs[str(sid)] = None
            continue
        refs[str(sid)] = _ref_of(sess.get("model"))
    return refs


def _in_use_counts(client: Any, ordered: list[str]) -> dict[str, int]:
    """Active-session counts per curated model on the stage's server.

    Kept as the sync probe's degradation-contract reference; the resolver now
    reads the internal holder table instead (:func:`_load_counts`). Best
    effort: an unreachable server (or a session that cannot be read) means "no
    in-use information" — every model simply stays a candidate."""
    try:
        refs = _active_session_refs(client)
    except Exception:  # noqa: BLE001 — probing never fails the stage
        return {}
    wanted = set(ordered)
    counts: dict[str, int] = {}
    for ref in refs.values():
        if ref and ref in wanted:
            counts[ref] = counts.get(ref, 0) + 1
    return counts


def _clean_model(model: Any) -> str | None:
    """A value as a clean, non-empty ``"provider/model-id"`` string, else
    ``None``. The registry / holder ``model`` fields are always that string or
    ``None`` by the time they are read back — a dict pin is normalised at
    stamp/acquire time by :func:`resolved_model_ref`, so this string cleaner
    never has to interpret one (an unrecognised shape still reads as ``None``)."""
    if isinstance(model, str) and model.strip():
        return model.strip()
    return None


def resolved_model_ref(model: Any) -> str | None:
    """The resolved stage model as the load table's attribution key — a clean
    ``"provider/model-id"`` string — or ``None`` when there is NO explicit
    model to attribute (a server-default run). Accepts every form ``work.model``
    allows: a ``"provider/model-id"`` string (already the key), a
    ``{providerID, id}`` object (:func:`_ref_of` normalises it to the same
    string — the load table counts by provider/id, and the MCP release gates on
    a non-empty model), or ``None``. This is what makes an explicit dict pin
    count toward load EXACTLY like a string pin — the old in-use probe read each
    session's pinned model (normalising a dict the same way) and attributed
    both; only the server-default run stays unattributed."""
    if isinstance(model, dict):
        return _ref_of(model)
    return _clean_model(model)


def _load_counts(services: Any, role: str) -> dict[str, int]:
    """Per-model workload from the INTERNAL holder table — the resolver's load
    source (NO OpenCode state probe). Load = the count of holder items under
    the role's namespace whose ``model`` matches. Best effort: no store / no
    namespace / a search blip -> ``{}`` (every model stays an idle candidate —
    the availability probe and the least-loaded fallback still choose)."""
    store = getattr(services, "store", None)
    ns = getattr(services, "model_load_ns", None)
    if store is None or ns is None:
        return {}
    try:
        items = store.search(tuple(ns) + (role,), limit=500)
    except Exception:  # noqa: BLE001 — a store blip reads as "no load information"
        return {}
    counts: dict[str, int] = {}
    for item in items or []:
        value = getattr(item, "value", None)
        if not isinstance(value, dict):
            continue
        model = _clean_model(value.get("model"))
        if model:
            counts[model] = counts.get(model, 0) + 1
    return counts


def _probe_one(client: Any, model: str) -> bool:
    """Usability of ONE idle model: a short one-shot generation against it.
    ANY error (OpenCodeError — incl. 404/422/502/503 — OpenCodeTimeout,
    transport failure) marks it unusable for THIS resolution."""
    try:
        client.generate_text(
            PROBE_PROMPT, model=model, timeout=MODEL_PROBE_TIMEOUT_SECS
        )
        return True
    except Exception:  # noqa: BLE001 — unusable for this resolution; reconsidered next time
        return False


def _usable_in_priority_order(client: Any, idle: list[str]) -> list[str]:
    """Availability-probe the idle candidates CONCURRENTLY (wall time is ~one
    probe, not N — the ``run_parallel`` pattern) and return the USABLE ones
    in PRIORITY order (the caller takes the first). Exactly one candidate is
    probed inline (nothing to parallelize); an unusable candidate falls through
    to the least-loaded selection."""
    if len(idle) == 1:
        return list(idle) if _probe_one(client, idle[0]) else []
    with ThreadPoolExecutor(max_workers=len(idle)) as executor:
        futures = {model: executor.submit(_probe_one, client, model) for model in idle}
        return [model for model in idle if futures[model].result()]


def resolve_auto_model(services: Any, role: str) -> str | None:
    """Resolve the stage's ``"auto"`` model.

    Returns a concrete ``"provider/model-id"``, or ``None`` for the server's
    own default when no model is curated. Selection never raises."""
    ordered = _ordered_models(services)
    if not ordered:
        # Nothing curated: the server's own default (the UI hides "auto"
        # then — issue point 8; defensive here either way).
        return None
    if len(ordered) == 1:
        # No choice to make — NO probes (issue point 9).
        return ordered[0]
    # (a) LOAD from the internal holder table — NO OpenCode state probe (the
    # table is synced only at issue creation / restart; reading it here is what
    # makes a model that just reported free IMMEDIATELY, before its OpenCode
    # session finishes going idle).
    counts = _load_counts(services, role)
    idle = [m for m in ordered if m not in counts]
    if idle:
        # (b) Availability probe on the idle set (registered != usable). It
        # runs whenever the idle set is NON-EMPTY — even for EXACTLY ONE idle
        # model. More than one idle model is probed CONCURRENTLY; the first
        # usable model in priority order wins.
        client = services.client_for(role)
        usable = _usable_in_priority_order(client, idle)
        if usable:
            return usable[0]
    # (c) Fallback: no usable idle model — every model is in use, or every
    # idle model's probe failed. Fewest holders wins; equal load is broken by
    # priority order. No availability probe runs here.
    return min(ordered, key=lambda m: (counts.get(m, 0), ordered.index(m)))


# -- the sync (issue creation / restart): rebuild the table from OpenCode ------


def _registry_entry(store: Any, registry_ns: Any, session_id: str) -> dict | None:
    """The session's MCP registry entry (``None`` when absent or unreadable —
    a store blip reads as "unregistered", never as a crash)."""
    try:
        item = store.get(tuple(registry_ns), session_id)
    except Exception:  # noqa: BLE001 — unreadable: treat as unregistered
        return None
    value = getattr(item, "value", None) if item is not None else None
    return value if isinstance(value, dict) else None


def _store_put(store: Any, namespace: Any, key: str, value: dict) -> None:
    """Best-effort holder write (a store blip never fails the sync)."""
    try:
        store.put(tuple(namespace), key, value)
    except Exception:  # noqa: BLE001 — best effort
        pass


def _store_delete(store: Any, namespace: Any, key: str) -> None:
    """Best-effort holder delete (a store without ``delete`` simply skips)."""
    try:
        delete = getattr(store, "delete", None)
        if callable(delete):
            delete(tuple(namespace), key)
    except Exception:  # noqa: BLE001 — best effort
        pass


def sync_model_load(services: Any, role: str) -> None:
    """Re-anchor ONE role's holder table from OpenCode — the ONLY points the
    resolver's load is synced with OpenCode (issue creation: the thread's first
    agent run; worker restart). :func:`resolve_auto_model` otherwise reads the
    table and never probes, so this is the sole place the submit-window race
    could reappear — and it is guarded against by skipping ``released_at``
    entries.

    Rebuilds the role's holders from the server's ACTIVE sessions joined with
    the MCP registry:

    - a registered stage session (role matches) becomes its PIPELINE holder
      ``<thread_id>/<stage_key>`` — UNLESS the entry is already stamped
      ``released_at`` (the model reported; re-counting a submitted-but-still-
      finishing session would re-introduce the very race this fixes);
    - an unregistered (foreign / manual) session becomes an EXTERNAL holder
      ``external/<sid>`` attributed by its pinned model (a session without an
      explicit model is not attributed — it counts for nobody).

    Holder items whose session is no longer active are pruned (finished
    orphans; released items are already gone via the release paths).

    Best effort and NEVER raises (the ``_in_use_counts`` degradation contract):
    an unreachable server leaves the table UNTOUCHED, a store blip degrades to
    "no change", and a sync failure must never fail the stage that triggered
    it (issue creation) or wedge dispatch (restart)."""
    store = getattr(services, "store", None)
    load_ns = getattr(services, "model_load_ns", None)
    registry_ns = getattr(services, "mcp_registry_ns", None)
    client_for = getattr(services, "client_for", None)
    if store is None or load_ns is None or registry_ns is None or client_for is None:
        return
    role_ns = tuple(load_ns) + (role,)
    try:
        client = client_for(role)
        refs = _active_session_refs(client)
    except Exception:  # noqa: BLE001 — unreachable server: leave the table untouched
        return
    # 1. Re-place a holder for every ACTIVE session (join with the registry).
    for sid, ref in refs.items():
        entry = _registry_entry(store, registry_ns, sid)
        if entry is not None and entry.get("released_at"):
            continue  # already reported — never re-count (the race this fixes)
        if (
            entry is not None
            and entry.get("role") == role
            and entry.get("thread_id")
            and entry.get("stage_key")
        ):
            model = ref or _clean_model(entry.get("model"))
            if not model:
                continue  # unattributable (server default): never counted
            key = model_load_holder_key(str(entry["thread_id"]), str(entry["stage_key"]))
            value = {
                "session": sid,
                "model": model,
                "thread_id": str(entry["thread_id"]),
                "stage_key": str(entry["stage_key"]),
                "kind": entry.get("kind"),
                "at": now_iso(),
            }
        else:
            # Foreign / manual session (or a registry entry this role cannot
            # use as a pipeline holder): attribute by the pinned model.
            if not ref:
                continue  # unattributable: contributes nothing
            key = model_load_external_key(sid)
            value = {
                "session": sid,
                "model": ref,
                "thread_id": None,
                "stage_key": None,
                "kind": None,
                "at": now_iso(),
            }
        _store_put(store, role_ns, key, value)
    # 2. Prune holders whose session is no longer active (finished orphans).
    active_ids = set(refs)
    try:
        existing = store.search(role_ns, limit=500)
    except Exception:  # noqa: BLE001 — a search blip skips the prune
        existing = []
    for item in existing or []:
        value = getattr(item, "value", None)
        if not isinstance(value, dict):
            continue
        session = value.get("session")
        if session is not None and str(session) not in active_ids:
            _store_delete(store, role_ns, item.key)
