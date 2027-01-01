"""Unit tests for the auto-model resolver and the "auto" sentinel's
graph-level behavior.

The resolver (``plan_approve_build.opencode.auto_model``) picks the model
when a stage's ``work.model`` is the ``"auto"`` sentinel: the Settings
priority list drives the choice, and LOAD comes from the INTERNAL holder
table (``pipeline/model_load``) — the resolver makes NO OpenCode state probe
per resolution. Only the AVAILABILITY probe (``generate/text``) runs, and
only against idle models. The table is seeded by the node's acquire / the
MCP server's release, and synced with OpenCode ONLY at issue creation /
restart (:func:`sync_model_load`) — so a model that has reported is free
immediately, even while its OpenCode session is still "active".

The in-use tests are therefore TABLE-DRIVEN: they seed holder items (via
``seed_model_load_holder``) instead of scripting running sessions, and assert
the resolver picks accordingly AND makes no ``/api/session/active`` call. The
foreign-session attribution and the unreachable-server cases live in the SYNC
tests. The least-loaded fallback stays silent. Everything runs over
``mock_services()`` — its three role URLs are distinct (``http://mock-dev`` /
``http://mock-test`` / ``http://mock-production``) over ONE mock instance, so
the host-aware ``mock.requests`` log shows WHERE a probe landed.
"""

from __future__ import annotations

from datetime import datetime

import httpx
from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import Command

from mock_opencode import mock_services, model_load_holders, seed_model_load_holder
from plan_approve_build.graph import build_graph
from plan_approve_build.opencode.auto_model import (
    AUTO_MODEL,
    is_auto_model,
    resolve_auto_model,
    resolved_model_ref,
    sync_model_load,
)
from plan_approve_build.opencode.client import OpenCodeClient
from plan_approve_build.opencode.servers import ServerInfo, ServerRegistry
from plan_approve_build.opencode.services import PipelineServices
from plan_approve_build.pipeline_schema import PipelineConfig

ISSUE = "Add rate limiting to /api/build"


def _initial(issue: str = ISSUE) -> dict:
    return {
        "issue": issue,
        "repo": "demo",  # workspace-relative; the mock workspace is /repo
        "plan": "",
        "gate": None,
        "feedback": None,
        "round": 0,
        "status": "planning",
    }


def _auto_config(model: str | None = AUTO_MODEL, name: str = "auto-c"):
    """plan -> gate1 with the plan stage's ``work.model`` (unset when None)."""
    plan: dict = {"id": "plan", "kind": "plan"}
    if model is not None:
        plan["work"] = {"model": model}
    return PipelineConfig.model_validate(
        {
            "name": name,
            "stages": [plan, {"id": "gate1", "kind": "gate"}],
        }
    )


def _foreign_running(mock, sid: str, provider: str, model_id: str) -> None:
    """A FOREIGN session RUNNING on the role server, pinned to a model —
    the in-use probe attributes it (the model counts as busy). The session
    record carries the model the way the real API's session object does."""
    mock.sessions[sid] = {
        "prompts": [],
        "responses": [],
        "env": {},
        "model": {"providerID": provider, "id": model_id},
    }
    mock.mark_running(sid)


def _unreachable_services(auto_models: list[str]) -> PipelineServices:
    """Services whose every client fails on TRANSPORT (the role server is
    unreachable): both probes degrade, the resolver must not raise."""

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    registry = ServerRegistry(
        {
            role: ServerInfo(role=role, url=f"http://mock-{role}", workspace="/repo")
            for role in ("dev", "test", "production")
        }
    )
    services = PipelineServices(
        registry=registry,
        client_factory=lambda info: OpenCodeClient(
            info.url, None, transport=httpx.MockTransport(handler)
        ),
    )
    services.auto_models = auto_models
    return services


# --------------------------------------------------------------------------
# The sentinel itself
# --------------------------------------------------------------------------


def test_is_auto_model():
    assert is_auto_model("auto")
    assert is_auto_model("  AUTO ")  # stripped + case-insensitive
    assert not is_auto_model("opencode/model-a")
    assert not is_auto_model(None)
    assert not is_auto_model({"providerID": "opencode", "id": "model-a"})


def test_resolved_model_ref_normalises_every_pin_form():
    """The load table's attribution key: a ``"provider/model-id"`` string AND a
    ``{providerID, id}`` dict pin both normalise to the SAME string (the old
    in-use probe attributed both — reading a dict's provider/id); only a
    server-default run (``None``) or an unattributable shape stays ``None``."""
    assert resolved_model_ref("opencode/m1") == "opencode/m1"
    assert resolved_model_ref("  opencode/m1 ") == "opencode/m1"
    assert resolved_model_ref({"providerID": "opencode", "id": "m1"}) == "opencode/m1"
    # The alternate key spellings the client vocabulary accepts.
    assert resolved_model_ref({"provider": "strata", "model": "qwen4"}) == "strata/qwen4"
    # Server default / unattributable -> None (never counted, never released).
    assert resolved_model_ref(None) is None
    assert resolved_model_ref({"id": "m1"}) is None  # no provider
    assert resolved_model_ref({"providerID": "opencode"}) is None  # no id
    assert resolved_model_ref("") is None
    assert resolved_model_ref("   ") is None


# --------------------------------------------------------------------------
# Resolver: the choice rules (issue points 8/9/10 + the probe gating)
# --------------------------------------------------------------------------


def test_empty_list_resolves_to_server_default():
    """Nothing curated -> (None, None): the server's own default, NO probes
    (the UI hides "auto" then — issue point 8)."""
    services, mock, gh = mock_services()
    services.auto_models = []
    assert resolve_auto_model(services, "dev") is None
    assert mock.requests == []
    assert mock.model_probes == []


def test_single_model_no_probes():
    """Exactly one selected model -> it, NO in-use probe and NO availability
    probe (issue point 9 — nothing to choose)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/only-one"]
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/only-one"
    assert mock.requests == []
    assert mock.model_probes == []


def test_multiple_idle_first_usable_in_priority_order_wins():
    """More than one selected, all idle -> the availability probe runs on
    EVERY idle model (concurrently) and the FIRST usable in priority order
    wins (issue points 3/5)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b", "opencode/c"]
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/a"  # priority order
    # >1 idle -> every idle model probed (completion order is nondeterministic
    # under the concurrent probes — the SET is the contract).
    assert sorted(mock.model_probes) == ["opencode/a", "opencode/b", "opencode/c"]


def test_busy_top_priority_skipped_single_idle_probed_and_wins():
    """The top-priority model is busy (a holder counts it) -> the next idle
    model wins. The idle set is probed even when it holds EXACTLY ONE model;
    a usable probe result selects it regardless of priority. The resolver
    reads the internal table — it makes NO ``/api/session/active`` probe."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    seed_model_load_holder(services.store, "opencode/a")  # a is in use
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/b"
    # No OpenCode state probe; the availability probe ran on the single idle model.
    assert not any("/api/session/active" in r for r in mock.requests)
    assert mock.model_probes == ["opencode/b"]


def test_single_idle_model_unusable_falls_back_to_it_anyway():
    """The sole idle model's availability probe fails, but the least-loaded
    fallback still selects it because it has zero holders. The probe no longer
    produces a user-facing warning; it only records availability for this
    resolution."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    seed_model_load_holder(services.store, "opencode/a")  # a in use
    mock.set_unusable("opencode/b")  # b idle but its probe fails
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/b"
    assert mock.model_probes == ["opencode/b"]


def test_every_model_busy_fewest_holders_wins():
    """Every selected model in use -> NO availability probe; the model with
    the FEWEST holders wins (issue point 10)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    seed_model_load_holder(services.store, "opencode/a", thread_id="t1", stage_key="s1")
    seed_model_load_holder(services.store, "opencode/b", thread_id="t2", stage_key="s2")
    seed_model_load_holder(services.store, "opencode/b", thread_id="t3", stage_key="s3")
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/a"  # 1 holder vs b's 2
    assert mock.model_probes == []  # no idle models -> nothing to probe


def test_every_model_busy_tie_broken_by_priority():
    """Equal holder counts -> the priority order decides."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    seed_model_load_holder(services.store, "opencode/a", thread_id="t1", stage_key="s1")
    seed_model_load_holder(services.store, "opencode/b", thread_id="t2", stage_key="s2")
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/a"  # tie -> first in the ordered list


def test_unusable_idle_model_skipped_usable_wins():
    """Availability by probe (issue point 11): an idle model whose probe
    fails (registered != usable) is skipped even though idle; the usable
    idle model wins. Removing it from the scripted failures makes it
    eligible again at the NEXT resolution ("back online later")."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    mock.set_unusable("opencode/a")  # a is idle but its probe answers 502
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/b"
    assert sorted(mock.model_probes) == ["opencode/a", "opencode/b"]
    # The model comes back online: the NEXT resolution probes again.
    mock.set_unusable()
    model2 = resolve_auto_model(services, "dev")
    assert model2 == "opencode/a"  # priority order again


def test_every_idle_probe_fails_least_loaded_fallback():
    """Every idle model's probe fails -> the least-loaded fallback still
    chooses a model; the resolver NEVER raises."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    mock.set_unusable("opencode/a", "opencode/b")
    model = resolve_auto_model(services, "dev")
    # Both idle, both probes failed -> fallback; no running sessions ->
    # every count is zero -> priority order.
    assert model == "opencode/a"


def test_availability_probe_hits_the_role_server_only():
    """The availability probe targets the stage's ROLE server (the one that
    will host the session): dev-role resolution -> the mock-dev host;
    test-role -> the mock-test host; the production server is NEVER probed
    (deploy is a shell stage — the resolver never runs for it). The resolver
    makes NO OpenCode state probe — only the availability probe runs."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    resolve_auto_model(services, "dev")
    # Only the availability probe ran (on the two idle models) — every request
    # carries the mock-dev host, and none is a session-state probe.
    hosts = {r.split()[1].split("/")[0] for r in mock.requests}
    assert hosts == {"mock-dev"}
    assert not any("/api/session/active" in r for r in mock.requests)
    del mock.requests[:]
    resolve_auto_model(services, "test")
    hosts = {r.split()[1].split("/")[0] for r in mock.requests}
    assert hosts == {"mock-test"}


def test_resolver_makes_no_session_state_probe():
    """The load read is the INTERNAL table — the resolver issues NO
    ``/api/session/active`` (or per-session) probe while resolving. Only the
    availability probe (generate/text) runs, and only against idle models."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    resolve_auto_model(services, "dev")
    # No session-state probe of any kind (active listing OR per-session reads).
    assert not any("/api/session/" in r for r in mock.requests)
    assert any("/generate/text" in r for r in mock.requests)


def test_unreachable_server_degrades_to_priority_pick():
    """The role server is unreachable (transport failure) AND the services
    carry no store: the load read degrades to "no information" and the
    availability filtering is moot -> the priority-order pick; the resolver
    never raises."""
    services = _unreachable_services(["opencode/a", "opencode/b"])
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/a"  # no load information -> priority order


# --------------------------------------------------------------------------
# The race the fix closes + the sync (the ONLY OpenCode probe)
# --------------------------------------------------------------------------


def test_released_model_is_free_despite_still_active_session():
    """The issue's bug, regression-pinned: a model submits its output (its
    holder is released) while its OpenCode session is STILL reported active.
    The old per-resolution in-use probe read that active session as busy and
    avoided the model; the resolver now reads the internal table — the
    released model is free and the next resolution lands on it, making NO
    session probe."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    # Model-a was in use (a holder counted it) ...
    key = seed_model_load_holder(
        services.store, "opencode/a", thread_id="t1", stage_key="plan"
    )
    # ... its session is STILL active to OpenCode (the submit-window race) ...
    mock.sessions["ses_a"] = {
        "prompts": [],
        "responses": [],
        "env": {},
        "model": {"providerID": "opencode", "id": "a"},
    }
    mock.mark_running("ses_a")
    # ... and the model just submitted: its holder is released.
    services.store.delete(
        ("users", "anonymous", "pipeline", "model_load", "dev"), key
    )
    # The next resolution sees model-a FREE (the table) and lands on it.
    model = resolve_auto_model(services, "dev")
    assert model == "opencode/a"
    # ... and it never asked OpenCode about the session state.
    assert not any("/api/session/" in r for r in mock.requests)


def test_sync_attributes_foreign_sessions_to_holders():
    """The sync (issue creation / restart) is the ONLY OpenCode probe: a
    foreign running session pinned to a curated model becomes an external
    holder, so the resolver then counts it as load."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    _foreign_running(mock, "ses_foreign_a", "opencode", "a")
    sync_model_load(services, "dev")
    holders = model_load_holders(services.store, "dev")
    assert sorted(h.value["model"] for h in holders) == ["opencode/a"]
    # The resolver now sees model-a busy -> it lands on model-b.
    assert resolve_auto_model(services, "dev") == "opencode/b"


def test_sync_does_not_attribute_sessions_without_a_model():
    """A foreign running session with NO pinned model (server default) cannot
    be attributed to a curated model — the sync creates no holder for it
    (documented limitation): every model stays idle."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    mock.sessions["ses_default"] = {
        "prompts": [],
        "responses": [],
        "env": {},
        "model": None,
    }
    mock.mark_running("ses_default")
    sync_model_load(services, "dev")
    assert model_load_holders(services.store, "dev") == []  # unattributable


def test_sync_prunes_holders_whose_session_finished():
    """The sync prunes a holder whose session is no longer active (a finished
    orphan — e.g. the process died between acquire and release)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/a", "opencode/b"]
    seed_model_load_holder(
        services.store, "opencode/a", thread_id="t1", stage_key="s1", session="ses_gone"
    )
    # No session is active (ses_gone finished) -> the sync prunes its holder.
    sync_model_load(services, "dev")
    assert model_load_holders(services.store, "dev") == []


def test_sync_leaves_table_untouched_when_server_unreachable():
    """An unreachable OpenCode server during the sync leaves the table
    UNTOUCHED (the degradation contract) — the sync never raises."""
    from mock_opencode import FakeStore

    registry = ServerRegistry(
        {
            role: ServerInfo(role=role, url=f"http://mock-{role}", workspace="/repo")
            for role in ("dev", "test", "production")
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    services = PipelineServices(
        registry=registry,
        client_factory=lambda info: OpenCodeClient(
            info.url, None, transport=httpx.MockTransport(handler)
        ),
        store=FakeStore(),
        model_load_ns=("users", "anonymous", "pipeline", "model_load"),
        mcp_registry_ns=("users", "anonymous", "pipeline", "mcp", "registry"),
    )
    services.auto_models = ["opencode/a", "opencode/b"]
    key = seed_model_load_holder(services.store, "opencode/a")
    sync_model_load(services, "dev")  # must not raise
    # The pre-existing holder is untouched (the failed sync pruned nothing).
    assert services.store.get(
        ("users", "anonymous", "pipeline", "model_load", "dev"), key
    ) is not None


# --------------------------------------------------------------------------
# Graph level: the sentinel flows through the stages and session lifecycle
# --------------------------------------------------------------------------


def test_auto_with_empty_list_sends_no_ref():
    """Empty priority list + "auto" on the stage -> the session carries NO
    model ref (the server default) and no probes run at all."""
    services, mock, gh = mock_services()
    services.auto_models = []
    g = build_graph(checkpointer=MemorySaver(), config=_auto_config(), services=services)
    result = g.invoke(_initial(), {"configurable": {"thread_id": "auto-empty"}})
    session = mock.sessions[result["sessions"]["plan"]]
    assert session["model"] is None  # server default
    # The live tracking item records the session but NO model field: a server-
    # default resolution must never clobber the dashboard's model metadata.
    tracked = services.store.get(
        tuple(services.sessions_ns) + ("auto-empty",), "plan"
    )
    assert tracked is not None
    assert tracked.value["session"] == result["sessions"]["plan"]
    assert "model" not in tracked.value
    # No probes at all (the graph's own plumbing requests are expected —
    # only the resolver's two probe routes must be absent).
    assert not any("/api/session/active" in r for r in mock.requests)
    assert not any("/generate/text" in r for r in mock.requests)


def test_auto_plan_session_carries_the_resolved_model():
    """The auto plan stage's session is created on the resolved model (the
    top-priority idle model — both idle, the probe picks the first)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    g = build_graph(checkpointer=MemorySaver(), config=_auto_config(), services=services)
    result = g.invoke(_initial(), {"configurable": {"thread_id": "auto-resolved"}})
    session = mock.sessions[result["sessions"]["plan"]]
    assert session["model"] == {"providerID": "opencode", "id": "model-a"}


def test_auto_resolution_rides_the_live_session_tracking():
    """The store tracking item written before the wait carries the resolved
    model + timestamp, so the dashboard's "model in use" metadata is live
    instead of waiting for the node to return."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    g = build_graph(checkpointer=MemorySaver(), config=_auto_config(), services=services)
    cfg = {"configurable": {"thread_id": "auto-tracked"}}
    result = g.invoke(_initial(), cfg)

    tracked = services.store.get(
        tuple(services.sessions_ns) + ("auto-tracked",), "plan"
    )
    assert tracked is not None
    assert tracked.value["session"] == result["sessions"]["plan"]
    assert tracked.value["model"] == "opencode/model-a"
    datetime.fromisoformat(tracked.value["at"])  # parseable ISO-8601


def test_auto_rechecks_before_every_stage_prompt():
    """Per-execution resolution contract: plan runs on A while both models
    are idle; another run then HOLDS A (seeded into the internal table — the
    resolver's load source); the gate-approved implement stage re-resolves
    BEFORE its prompt and lands on B (the plan session stays on A)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    config = PipelineConfig.model_validate(
        {
            "name": "auto-recheck-stages",
            "stages": [
                {"id": "plan", "kind": "plan", "work": {"model": "auto"}},
                {"id": "gate1", "kind": "gate"},
                {"id": "implement", "kind": "implement", "work": {"model": "auto"}},
            ],
        }
    )
    g = build_graph(checkpointer=MemorySaver(), config=config, services=services)
    cfg = {"configurable": {"thread_id": "auto-recheck-stages"}}
    first = g.invoke(_initial(), cfg)
    assert "__interrupt__" in first
    plan_session = first["sessions"]["plan"]
    assert mock.sessions[plan_session]["model"] == {
        "providerID": "opencode",
        "id": "model-a",
    }

    # The load shifts: another run now holds model-a (a holder in the internal
    # table — a later stage's run does NOT re-sync OpenCode, so the table is
    # the only load source it sees).
    seed_model_load_holder(
        services.store, "opencode/model-a", thread_id="tid-other", stage_key="plan"
    )
    result = g.invoke(Command(resume={"action": "approve", "note": None}), cfg)
    implement_session = result["sessions"]["implement"]
    assert mock.sessions[implement_session]["model"] == {
        "providerID": "opencode",
        "id": "model-b",
    }
    # The earlier stage keeps its own session/model; only the NEW execution
    # re-resolves and recreates when its resolved model changes.
    assert result["sessions"]["plan"] == plan_session
    assert mock.sessions[plan_session]["model"] == {
        "providerID": "opencode",
        "id": "model-a",
    }


def test_all_busy_fallback_places_plan_and_keeps_warning_channel_dead():
    """All models scripted in use -> the plan run's least-loaded fallback is
    silent and still places the session on the expected model. The removed
    ``model_warning`` channel must stay absent from graph results."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    _foreign_running(mock, "ses_busy_a", "opencode", "model-a")
    _foreign_running(mock, "ses_busy_b", "opencode", "model-b")
    g = build_graph(checkpointer=MemorySaver(), config=_auto_config(), services=services)
    cfg = {"configurable": {"thread_id": "auto-fallback"}}
    result = g.invoke(_initial(), cfg)
    assert "model_warning" not in result
    # Tie on active-session count -> priority order puts the stage on model-a.
    assert mock.sessions[result["sessions"]["plan"]]["model"] == {
        "providerID": "opencode",
        "id": "model-a",
    }
    mock.running_sessions.clear()
    result = g.invoke(
        Command(resume={"action": "reject", "note": "redo", "reject_target": "plan"}),
        cfg,
    )
    assert "model_warning" not in result


def test_auto_session_recreation_on_model_change():
    """Case 11 at graph level: the load shifts between rounds so the auto
    resolution picks differently -> the session is RECREATED on the new
    model with the FULL prompt; with stable load the SAME model resumes
    (no churn)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    g = build_graph(checkpointer=MemorySaver(), config=_auto_config(), services=services)
    cfg = {"configurable": {"thread_id": "auto-switch"}}
    result = g.invoke(_initial(), cfg)
    first = result["sessions"]["plan"]
    # Round 1: both idle -> the availability probe -> the top-priority model.
    assert mock.sessions[first]["model"] == {"providerID": "opencode", "id": "model-a"}
    assert sorted(mock.model_probes) == ["opencode/model-a", "opencode/model-b"]

    # Stable load: reject -> the SAME model resolves -> resume (no churn).
    result = g.invoke(
        Command(resume={"action": "reject", "note": "again", "reject_target": "plan"}),
        cfg,
    )
    assert result["sessions"]["plan"] == first
    resumed = mock.prompts_for(first)[-1]
    assert resumed.startswith("You are being re-run")
    assert "PLANNING stage" not in resumed

    # The load shifts: another run now holds model-a (seeded into the internal
    # table — the resolver's load source; a retry does NOT re-sync OpenCode) ->
    # the retry's auto resolution lands on model-b (the only idle one — the
    # single-idle availability probe confirms it usable) and the stale session
    # is REPLACED.
    seed_model_load_holder(
        services.store, "opencode/model-a", thread_id="tid-other", stage_key="plan"
    )
    result = g.invoke(
        Command(resume={"action": "reject", "note": "redo", "reject_target": "plan"}),
        cfg,
    )
    second = result["sessions"]["plan"]
    assert second != first
    assert mock.sessions[second]["model"] == {"providerID": "opencode", "id": "model-b"}
    # The recreated session has NO history — it gets the full template, not
    # the continuation (which would leave it contextless).
    assert "PLANNING stage" in mock.prompts_for(second)[0]


def test_explicit_model_beats_the_auto_list():
    """Case 12: an explicit ``work.model`` needs NO resolution — it beats
    the curated list (the session carries it; no probes run)."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    config = _auto_config("strata/qwen4", name="explicit-beats-auto")
    g = build_graph(config=config, services=services)
    result = g.invoke(_initial(), {"configurable": {"thread_id": "explicit-beats"}})
    session = mock.sessions[result["sessions"]["plan"]]
    assert session["model"] == {"providerID": "strata", "id": "qwen4"}
    assert mock.model_probes == []
    assert not any("/api/session/active" in r for r in mock.requests)


def test_auto_and_explicit_models_coexist_across_stages():
    """Case 12: auto and explicit models coexist in ONE config — the
    explicit stage carries its model, the auto stage resolves from the list."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    config = PipelineConfig.model_validate(
        {
            "name": "coexist",
            "stages": [
                {"id": "plan", "kind": "plan", "work": {"model": "strata/qwen4"}},
                {"id": "implement", "kind": "implement", "work": {"model": "auto"}},
                {"id": "gate1", "kind": "gate"},
            ],
        }
    )
    g = build_graph(config=config, services=services)
    result = g.invoke(_initial(), {"configurable": {"thread_id": "coexist"}})
    assert mock.sessions[result["sessions"]["plan"]]["model"] == {
        "providerID": "strata",
        "id": "qwen4",
    }
    # The implement stage resolved "auto" -> the top-priority idle model.
    assert mock.sessions[result["sessions"]["implement"]]["model"] == {
        "providerID": "opencode",
        "id": "model-a",
    }


def test_parallel_reviewers_resolve_auto_independently():
    """The review stage's parallel reviewers each resolve "auto"
    independently. With every model busy, both least-loaded resolutions use
    the same priority tie-break and the result carries no warning channel."""
    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    config = PipelineConfig.model_validate(
        {
            "name": "review-parallel-auto",
            "stages": [
                {"id": "plan", "kind": "plan", "work": {"model": "strata/qwen4"}},
                {"id": "gate1", "kind": "gate"},
                {"id": "implement", "kind": "implement", "work": {"model": "strata/qwen4"}},
                {"id": "review", "kind": "review", "work": {"model": "auto", "reviewers": 2}},
            ],
        }
    )
    g = build_graph(checkpointer=MemorySaver(), config=config, services=services)
    cfg = {"configurable": {"thread_id": "review-parallel-auto"}}
    g.invoke(_initial(), cfg)
    # Every model is in use (a holder each — a tie) before the review stage
    # resolves; both reviewers' least-loaded resolutions tie-break to A.
    seed_model_load_holder(
        services.store, "opencode/model-a", thread_id="tid-x", stage_key="s1"
    )
    seed_model_load_holder(
        services.store, "opencode/model-b", thread_id="tid-y", stage_key="s2"
    )
    result = g.invoke(Command(resume={"action": "approve", "note": None}), cfg)
    assert "__interrupt__" not in result
    assert "model_warning" not in result
    reviewer_sessions = [result["sessions"]["review:0"], result["sessions"]["review:1"]]
    assert len(reviewer_sessions) == 2
    for session_id in reviewer_sessions:
        assert mock.sessions[session_id]["model"] == {
            "providerID": "opencode",
            "id": "model-a",
        }


def test_escalation_restart_re_syncs_the_model_load_table(monkeypatch):
    """The escalation ``restart`` re-anchors the holder table: it wipes
    ``sessions`` AND ``stage_models`` (the issue-creation guard's fresh-start
    signal), so the restarted pipeline's FIRST agent run syncs the table from
    OpenCode again — drift accumulated over the issue's lifetime (foreign
    sessions started/stopped mid-issue, leaked or pruned holders) does not
    persist into the restarted run. Without the ``stage_models`` wipe the
    guard stays False (stage_models keeps the pre-restart entries) and the
    restarted pipeline resolves "auto" from the stale table."""
    from plan_approve_build.nodes import agents as agents_mod

    services, mock, gh = mock_services()
    services.auto_models = ["opencode/model-a", "opencode/model-b"]
    synced: list[str] = []
    # Record the sync calls WITHOUT running the real probe: the test pins that
    # the guard FIRES on the restarted first run, not what the probe returns.
    monkeypatch.setattr(
        agents_mod, "sync_model_load", lambda services_, role: synced.append(role)
    )
    config = PipelineConfig.model_validate(
        {
            "name": "restart-resync",
            "stages": [
                {"id": "plan", "kind": "plan", "work": {"model": "auto"}},
                {"id": "gate1", "kind": "gate"},
            ],
        }
    )
    g = build_graph(checkpointer=MemorySaver(), config=config, services=services)
    cfg = {"configurable": {"thread_id": "restart-resync"}}
    g.invoke(_initial(), cfg)  # plan (auto) runs -> the issue-creation sync
    assert synced == ["dev"]
    g.invoke(Command(resume={"action": "escalate", "note": None}), cfg)
    g.invoke(Command(resume={"action": "restart"}), cfg)
    # The restart wiped sessions AND stage_models, so the restarted plan
    # stage's guard FIRED AGAIN — a second sync re-anchors the table.
    assert synced == ["dev", "dev"]
