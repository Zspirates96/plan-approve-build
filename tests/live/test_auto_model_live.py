"""LIVE integration tests — the auto-model resolver end to end over real HTTP.

The unit suite (``tests/test_auto_model.py``) proves the resolver in-process
over the mock transport. These tests prove the same selection contracts
through the REAL stack — real Aegra server, real store reads (the graph
factory loads ``pipeline/meta`` -> ``models`` through
``PipelineServices.from_store``), real graph factory, real OpenCode client
code over HTTP, and real probe round trips.

Since the internal-load-table change, the resolver reads LOAD from the
store's holder table (``pipeline/model_load``) and makes NO OpenCode state
probe per resolution — the only state probe is the SYNC at issue creation
(the thread's first agent run) and worker restart. The mock OpenCode
server's controls therefore script the two surfaces separately:
``/_mock/probe`` scripts the AVAILABILITY probe (unusable models), and
``/_mock/active`` injects sessions the sync attributes as load (they are
seen ONLY at a sync — a foreign session appearing mid-issue is the
documented bounded drift, pinned below). The holder table itself is seeded
through the store API (the sanctioned mid-issue load channel — the same
shape the unit suite's ``seed_model_load_holder`` writes). ``/_mock/state``
dumps the probe log + the session models the assertions read. All roles
point at the SAME mock server (the ``stack`` fixture), so the role-scoping
proof is the unit suite's host-aware request log — here the contracts are
the CHOICE (which model the session lands on), the PROBE GATING (which
models were probed), and the TABLE as the load source. The least-loaded
fallback is silent.

Booting: see ``tests/live/conftest.py`` (isolated postgres, mock OpenCode,
``aegra serve`` from THIS checkout, then ``PAB_LIVE=1``).
"""

from __future__ import annotations

import time

import httpx
import pytest

from tests.live.conftest import MOCK_URL, STACK_URL as STACK, run_async

PINS_NS = ["pipeline", "pins"]
META_NS = ["pipeline", "meta"]
MODEL_LOAD_NS = ["pipeline", "model_load"]  # the load table's root (role-scoped)
REGISTRY_NS = ["pipeline", "mcp", "registry"]  # the MCP authorization table

# The two curated models the tests seed (the priority list's order IS the
# priority — first = most used).
MODEL_A = "acme/auto-a"
MODEL_B = "acme/auto-b"


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------


def _put(client: httpx.Client, namespace: list[str], key: str, value: object) -> None:
    r = client.put(
        f"{STACK}/store/items", json={"namespace": namespace, "key": key, "value": value}
    )
    assert r.status_code < 300, f"store put {namespace}/{key} failed: {r.status_code} {r.text}"


def _delete(client: httpx.Client, namespace: list[str], key: str) -> None:
    try:
        client.request("DELETE", f"{STACK}/store/items", json={"namespace": namespace, "key": key})
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _delete_thread(client: httpx.Client, tid: str) -> None:
    """Best-effort thread cleanup (cancel live runs first, like the other
    live modules' drains)."""
    try:
        r = client.delete(f"{STACK}/threads/{tid}")
        if r.status_code >= 400:
            rr = client.get(f"{STACK}/threads/{tid}/runs")
            for run in (rr.json() if rr.status_code < 300 else []):
                client.post(f"{STACK}/threads/{tid}/runs/{run['run_id']}/cancel")
            time.sleep(1)
            client.delete(f"{STACK}/threads/{tid}")
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _mock_probe(client: httpx.Client, unusable: list[str]) -> None:
    """Script the AVAILABILITY probe: these models' generate/text one-shot
    fails (temporarily unavailable — the resolver skips them)."""
    r = client.post(f"{MOCK_URL}/_mock/probe", json={"unusable": unusable})
    assert r.status_code == 200, r.text


def _mock_active(client: httpx.Client, sessions: dict) -> None:
    """Script the IN-USE probe: these sessions are RUNNING (the record
    carries the model — the resolver attributes it to a curated model)."""
    r = client.post(f"{MOCK_URL}/_mock/active", json={"sessions": sessions})
    assert r.status_code == 200, r.text


def _seed_models(client: httpx.Client) -> None:
    """The priority list the graph factory loads (pipeline/meta -> models)."""
    _put(client, META_NS, "models", {"models": [MODEL_A, MODEL_B]})


def _seed_holder(
    client: httpx.Client,
    model: str,
    *,
    role: str = "dev",
    thread_id: str = "tid-holder",
    stage_key: str = "plan",
    session: str = "ses_holder",
) -> str:
    """PUT a model-load holder item exactly as the node's acquire would —
    the sanctioned MID-ISSUE load channel (the resolver's load source is the
    table, NOT an OpenCode probe). The API user-scopes the relative
    namespace, landing the item where the node writes it. Returns the key."""
    key = f"{thread_id}/{stage_key}"
    _put(
        client,
        [*MODEL_LOAD_NS, role],
        key,
        {
            "session": session,
            "model": model,
            "thread_id": thread_id,
            "stage_key": stage_key,
            "kind": None,
            "at": "2026-01-01T00:00:00+00:00",
        },
    )
    return key


def _get_holder(
    client: httpx.Client, thread_id: str, stage_key: str, *, role: str = "dev"
) -> object:
    """One holder item's value (None when absent — the release deleted it)."""
    r = client.get(
        f"{STACK}/store/items",
        params={
            "namespace": ".".join([*MODEL_LOAD_NS, role]),
            "key": f"{thread_id}/{stage_key}",
        },
    )
    if r.status_code == 404:
        return None
    assert r.status_code < 300, f"store get failed: {r.status_code} {r.text}"
    return (r.json() or {}).get("value")


def _seed_registry(client: httpx.Client, session_id: str, value: dict) -> None:
    """PUT an MCP registry entry (the sync joins active sessions against it)."""
    _put(client, REGISTRY_NS, session_id, value)


def _auto_config(name: str) -> dict:
    """plan (work.model "auto") -> gate1: the smallest config whose plan
    stage asks the SYSTEM to pick the model."""
    return {
        "name": name,
        "stages": [
            {"id": "plan", "kind": "plan", "work": {"model": "auto"}},
            {"id": "gate1", "kind": "gate"},
        ],
    }


# --------------------------------------------------------------------------
# fixtures
# --------------------------------------------------------------------------


@pytest.fixture
def cleanup(_client: httpx.Client):
    """Track the thread + the seeded store items for teardown."""
    threads: list[str] = []
    items: list[tuple[list[str], str]] = []
    yield threads, items
    for tid in threads:
        _delete_thread(_client, tid)
        _delete(_client, PINS_NS, tid)
    for namespace, key in items:
        _delete(_client, namespace, key)


# --------------------------------------------------------------------------
# 1. The choice + the probe gating over real HTTP
# --------------------------------------------------------------------------


def test_auto_picks_top_priority_and_probes_both(stack, _client, cleanup):
    """An issue whose plan stage is "auto" lands on the TOP-PRIORITY model
    when both are idle: the issue-creation sync ran (the active listing —
    the ONE sanctioned state probe, at the thread's first agent run), the
    availability probe ran on BOTH idle models (the short-prompt one-shot
    over real HTTP), the plan session was created on the first — and the
    run's holder was RELEASED from the table before the gate (the node's
    wait-loop exit), so the table carries no leaked +1."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    config_name = "it-auto-model-top"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Auto model picks the top priority", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1", "the run must pause at the gate"

    state = stack.mock_state()
    plan_session = stack.values(tid)["sessions"]["plan"]
    # The session landed on the top-priority model ...
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-a",
    }
    # ... after the state probes: the issue-creation sync's active listing
    # AND the availability one-shot on every idle model (>1 idle -> probe
    # them all). The resolver itself probed NOTHING (no per-resolution
    # session read — the unit suite pins that in-process).
    requests = state["requests"]
    assert any("/api/session/active" in r for r in requests), requests
    probes = [p for p in state["model_probes"] if p]
    assert sorted(probes) == sorted([MODEL_A, MODEL_B]), probes
    # The table is clean again: the run's holder was acquired before the
    # prompt and released on the wait-loop exit (the MCP release is the
    # real server's job; the node's finally net covers every exit).
    assert _get_holder(_client, tid, "plan") is None


def test_auto_retry_skips_the_busy_model_via_the_load_table(stack, _client, cleanup):
    """The mid-issue load channel over real HTTP: round 1 lands on the
    top-priority model; ANOTHER RUN then holds it (a holder seeded into the
    internal table — the resolver's load source; a retry never re-probes
    OpenCode) makes the gate-reject retry's resolution skip the busy model
    — the retry's plan session lands on the second model (the only idle
    one — the single-idle availability probe confirms it usable, so no
    warning) and the stale session is REPLACED on the new model."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    config_name = "it-auto-model-busy"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Auto model skips the busy one", config_name=config_name, config=config)
    first = stack.values(tid)["sessions"]["plan"]
    assert stack.mock_state()["sessions"][first]["model"]["id"] == "auto-a"

    # The load shifts through the SANCTIONED channel: another run holds the
    # top-priority model (a holder in the internal table — keyed under a
    # DIFFERENT thread, so it is foreign load, not this thread's released
    # holder).
    holder_key = _seed_holder(
        _client, MODEL_A, thread_id=f"{tid}-other", stage_key="plan"
    )
    items.append(([*MODEL_LOAD_NS, "dev"], holder_key))
    stack.resume(
        tid,
        {"action": "reject", "note": "redo the plan", "reject_target": "plan"},
    )
    assert stack.interrupt_kind(tid) == "gate1"

    second = stack.values(tid)["sessions"]["plan"]
    assert second != first
    state = stack.mock_state()
    # The retry's session was RECREATED on the idle second model (the busy
    # one was skipped by the table's load read; the single idle model's
    # availability probe confirmed it usable — no warning).
    assert state["sessions"][second]["model"] == {"providerID": "acme", "id": "auto-b"}
    prompts = state["sessions"][second]["prompts"]
    assert prompts and "PLANNING stage" in prompts[0]  # the FULL template
    # The retry acquired its own holder for the NEW model and released it
    # on the wait-loop exit — the table never leaks the shifted load.
    assert _get_holder(_client, tid, "plan") is None


def test_foreign_session_mid_issue_never_shifts_the_retry(stack, _client, cleanup):
    """The bounded-drift contract over real HTTP: between syncs the table
    is the ONLY load source — a FOREIGN session marked RUNNING on the
    top-priority model AFTER the issue was created is invisible to the
    gate-reject retry (no per-resolution OpenCode probe; the sync points —
    issue creation / restart — are the only places it could be seen). The
    retry re-resolves from the (empty) table: the SAME model wins and the
    session RESUMES (no churn)."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    config_name = "it-auto-model-drift"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Auto model drift is bounded", config_name=config_name, config=config)
    first = stack.values(tid)["sessions"]["plan"]
    assert stack.mock_state()["sessions"][first]["model"]["id"] == "auto-a"

    # A foreign session appears on the top-priority model MID-ISSUE — the
    # old per-resolution in-use probe would have read it as busy here.
    _mock_active(_client, {"ses_foreign_a": {"providerID": "acme", "id": "auto-a"}})
    stack.resume(
        tid,
        {"action": "reject", "note": "redo the plan", "reject_target": "plan"},
    )
    assert stack.interrupt_kind(tid) == "gate1"

    # The retry NEVER SAW the foreign session: the table (empty — the plan
    # run's holder was released) resolves the same model, and the session
    # RESUMES instead of being recreated (the drift self-heals at the next
    # sync — issue creation / restart — by design).
    second = stack.values(tid)["sessions"]["plan"]
    assert second == first
    state = stack.mock_state()
    assert state["sessions"][second]["model"]["id"] == "auto-a"
    prompts = state["sessions"][second]["prompts"]
    # A resumed (NOT recreated) session: the original plan prompt is still
    # prompts[0], and the retry appended the re-run CONTINUE continuation.
    assert prompts and "PLANNING stage" in prompts[0], prompts
    assert len(prompts) >= 2 and prompts[-1].startswith("You are being re-run"), prompts


def test_auto_skips_the_unusable_model(stack, _client, cleanup):
    """The availability probe's contract over real HTTP: the top-priority
    model is scripted UNUSABLE (its one-shot generation fails — registered
    != usable), so the idle-but-broken model is skipped even though idle
    and the auto resolution lands on the second model."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    _mock_probe(_client, [MODEL_A])  # a's probe answers like a dead provider
    config_name = "it-auto-model-unusable"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Auto model skips the unusable", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"

    state = stack.mock_state()
    plan_session = stack.values(tid)["sessions"]["plan"]
    assert state["sessions"][plan_session]["model"] == {"providerID": "acme", "id": "auto-b"}
    # Both idle models WERE probed (the gating: >1 idle -> probe them);
    # a failed, b usable -> the first usable in priority order wins.
    probes = [p for p in state["model_probes"] if p]
    assert sorted(probes) == sorted([MODEL_A, MODEL_B]), probes


# --------------------------------------------------------------------------
# 2. The silent least-loaded fallback over real HTTP
# --------------------------------------------------------------------------


def test_fallback_when_every_model_is_busy_is_silent(stack, _client, cleanup):
    """Both curated models scripted RUNNING BEFORE the issue starts -> the
    issue-creation sync attributes the foreign sessions as load (one holder
    each) -> the plan stage's auto resolution hits the least-loaded
    fallback. The tie is broken by priority and no warning state channel
    is written."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    _mock_active(
        _client,
        {
            "ses_foreign_a": {"providerID": "acme", "id": "auto-a"},
            "ses_foreign_b": {"providerID": "acme", "id": "auto-b"},
        },
    )
    config_name = "it-auto-model-fallback"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Auto model fallback when busy", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"

    values = stack.values(tid)
    assert "model_warning" not in values
    plan_session = values["sessions"]["plan"]
    state = stack.mock_state()
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-a",
    }


def test_sole_idle_model_unusable_fallback_is_silent(stack, _client, cleanup):
    """The single-idle probe rule end to end: the top model carries load
    (a foreign session the issue-creation sync attributed as a holder) and
    the sole idle model is scripted UNUSABLE. The probe fails, but the
    least-loaded fallback still selects the idle model (zero holders)
    silently; no warning state channel is written."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    _mock_active(_client, {"ses_foreign_a": {"providerID": "acme", "id": "auto-a"}})
    _mock_probe(_client, [MODEL_B])  # the sole idle model's probe fails
    config_name = "it-auto-model-fallback-single"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(
        tid, "Auto model fallback when the idle one is unusable",
        config_name=config_name, config=config,
    )
    assert stack.interrupt_kind(tid) == "gate1"

    values = stack.values(tid)
    assert "model_warning" not in values
    plan_session = values["sessions"]["plan"]
    state = stack.mock_state()
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-b",
    }


# --------------------------------------------------------------------------
# 3. The internal load table — the issue's fix over real HTTP
# --------------------------------------------------------------------------


def test_submit_window_race_the_released_model_stays_free(stack, _client, cleanup):
    """THE issue's regression end to end: a model submits its node output and
    its OpenCode session stays "active" for a brief moment while the turn
    finishes. The OLD per-resolution in-use probe read that lingering session
    as busy and avoided the model; the resolver now reads the INTERNAL table —
    the plan run's holder is released the instant its report lands — so the
    gate-approved implement stage still resolves the SAME model even while
    OpenCode reports its session active."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    config_name = "it-auto-model-race"
    config = stack.put_config(
        config_name,
        [
            {"id": "plan", "kind": "plan", "work": {"model": "auto"}},
            {"id": "gate1", "kind": "gate"},
            {"id": "implement", "kind": "implement", "work": {"model": "auto"}},
        ],
    )
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Auto model submit-window race", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    values = stack.values(tid)
    plan_session = values["sessions"]["plan"]
    state = stack.mock_state()
    # Round 1: both idle -> the top-priority model.
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-a",
    }
    # The plan run's holder is ALREADY released at the gate (its report
    # landed; the wait-loop exit released it) — the table is the source of
    # truth, and it says the model is free.
    assert _get_holder(_client, tid, "plan") is None

    # The race window: the plan session is STILL reported ACTIVE to
    # OpenCode (the turn is finishing) — the old probe would read it as
    # busy HERE.
    _mock_active(
        _client, {plan_session: {"providerID": "acme", "id": "auto-a"}}
    )
    assert plan_session in stack.mock_state()["running_sessions"]
    # ...while the table still says free.
    assert _get_holder(_client, tid, "plan") is None

    # The gate-approved implement stage re-resolves: the table (NOT an
    # OpenCode probe) is its load source -> model-a is IDLE -> the single
    # resolution probes it usable and lands on it.
    stack.resume(tid, {"action": "approve", "note": None})
    values = stack.values(tid)
    implement_session = values["sessions"]["implement"]
    state = stack.mock_state()
    assert state["sessions"][implement_session]["model"] == {
        "providerID": "acme",
        "id": "auto-a",
    }, (
        "the released model must stay free while its session finishes "
        "going idle (the submit-window race the internal table fixes)"
    )
    # The implement run released its own holder too — the table is clean.
    assert _get_holder(_client, tid, "implement") is None


def test_issue_creation_sync_attributes_foreign_load(stack, _client, cleanup):
    """The sync at issue creation is the ONLY sanctioned state probe: a
    FOREIGN session running on the top-priority model BEFORE the issue
    starts becomes load via the thread's first agent run's sync — the
    resolver then sees it busy and lands on the second model."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    _mock_active(_client, {"ses_foreign_a": {"providerID": "acme", "id": "auto-a"}})
    config_name = "it-auto-model-sync-attrib"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Issue-creation sync attributes load", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    values = stack.values(tid)
    plan_session = values["sessions"]["plan"]
    state = stack.mock_state()
    # The sync counted the foreign session (external holder) -> model-a
    # busy -> the plan landed on the idle second model.
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-b",
    }
    # The sync's external holder keyed the foreign session ...
    r = _client.post(
        f"{STACK}/store/items/search",
        json={"namespace_prefix": [*MODEL_LOAD_NS, "dev"], "limit": 200},
    )
    assert r.status_code < 300, r.text
    keys = {i.get("key") for i in (r.json().get("items") or [])}
    assert "external/ses_foreign_a" in keys, keys


def test_sync_never_re_counts_a_released_session(stack, _client, cleanup):
    """The sync-boundary race guard: a stage session that ALREADY reported
    (its registry entry stamped ``released_at``) but is still active to
    OpenCode must NEVER be re-counted by a later sync — re-counting it
    would re-introduce the very submit-window race the table fixes. The
    next issue's creation sync skips it, so the curated model stays idle
    and wins the resolution."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    # An active session pinned to model-a ...
    _mock_active(_client, {"ses_released_it12": {"providerID": "acme", "id": "auto-a"}})
    # ... whose registry entry says it ALREADY reported (released_at).
    _seed_registry(
        _client,
        "ses_released_it12",
        {
            "session": "ses_released_it12",
            "thread_id": "tid-released-it12",
            "user_id": "anonymous",
            "stage_id": "plan",
            "stage_key": "plan",
            "kind": "plan",
            "role": "dev",
            "run_id": "run-released-it12",
            "model": MODEL_A,
            "at": "2026-01-01T00:00:00+00:00",
            "submitted_at": "2026-01-01T00:00:00+00:00",
            "released_at": "2026-01-01T00:00:01+00:00",
        },
    )
    items.append((REGISTRY_NS, "ses_released_it12"))
    config_name = "it-auto-model-sync-released"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Sync never re-counts a released session", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    values = stack.values(tid)
    plan_session = values["sessions"]["plan"]
    state = stack.mock_state()
    # The sync SKIPPED the released session -> model-a idle -> the plan
    # landed on the top-priority model (an un-guarded sync would have
    # placed a holder and pushed the resolution to model-b).
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-a",
    }
    # And the sync placed NO holder for the released session.
    assert _get_holder(_client, "tid-released-it12", "plan") is None


def test_restart_sync_rebuilds_the_table_over_real_http(stack, _client, cleanup):
    """The RESTART sync point over real HTTP: the queue worker's restart
    rebuild (``_sync_model_load_restart`` — its sync HTTP store + services
    shim against the REAL Aegra store API and the REAL mock server) places
    the pipeline holder for a registered active session, the external holder
    for a foreign one, and prunes the orphan whose session finished — the
    user-scoped namespaces the worker passes land where the nodes read."""
    threads, items = cleanup
    # An orphan holder (its session is NOT active) — the sync must prune it.
    orphan_key = _seed_holder(
        _client, MODEL_A, thread_id="tid-orphan", stage_key="plan",
        session="ses_orphan_gone",
    )
    items.append(([*MODEL_LOAD_NS, "dev"], orphan_key))
    # A REGISTERED active session (role dev, no released_at) — the sync
    # places its PIPELINE holder (keyed by the entry's thread/stage).
    _mock_active(
        _client, {"ses_registered_it12": {"providerID": "acme", "id": "auto-b"}}
    )
    _seed_registry(
        _client,
        "ses_registered_it12",
        {
            "session": "ses_registered_it12",
            "thread_id": "tid-reg-it12",
            "user_id": "anonymous",
            "stage_id": "review",
            "stage_key": "review:0",
            "kind": "review",
            "role": "dev",
            "run_id": "run-reg-it12",
            "model": MODEL_B,
            "at": "2026-01-01T00:00:00+00:00",
        },
    )
    items.append((REGISTRY_NS, "ses_registered_it12"))
    items.append(([ *MODEL_LOAD_NS, "dev"], "tid-reg-it12/review:0"))
    # A FOREIGN active session — the sync places its EXTERNAL holder.
    _mock_active(
        _client, {"ses_foreign_it12": {"providerID": "acme", "id": "auto-a"}}
    )

    async def go():
        from plan_approve_build.queue_worker import QueueWorker

        async with httpx.AsyncClient(base_url=STACK) as client:
            QueueWorker(client, "anonymous")._sync_model_load_restart(STACK)

    run_async(go())

    # The registered session's PIPELINE holder landed (keyed by the entry's
    # thread/stage — attributed by the session's pinned model).
    reg_holder = _get_holder(_client, "tid-reg-it12", "review:0")
    assert isinstance(reg_holder, dict), reg_holder
    assert reg_holder["model"] == MODEL_B
    assert reg_holder["session"] == "ses_registered_it12"
    # The foreign session's EXTERNAL holder landed.
    ext_holder = _get_holder(_client, "external", "ses_foreign_it12")
    assert isinstance(ext_holder, dict), ext_holder
    assert ext_holder["model"] == MODEL_A
    # The orphan's holder was PRUNED (its session is not active).
    assert _get_holder(_client, "tid-orphan", "plan") is None


def test_dict_model_pin_is_attributed_over_real_http(stack, _client, cleanup):
    """An explicit ``{providerID, id}`` dict pin (a documented ``work.model``
    form) is attributed to the load table EXACTLY like a string pin over the
    real stack: the session is created with the pin, the registry entry
    carries the NORMALISED ``provider/id`` ref (the MCP server's release
    gate reads it), and the run's holder is released on the wait-loop exit —
    so a dict-pinned stage's workload counts toward the model BETWEEN syncs
    (the old in-use probe attributed dict pins too; only a server-default
    run stays unattributed)."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    config_name = "it-auto-model-dict-pin"
    config = stack.put_config(
        config_name,
        [
            {
                "id": "plan",
                "kind": "plan",
                "work": {"model": {"providerID": "acme", "id": "auto-a"}},
            },
            {"id": "gate1", "kind": "gate"},
        ],
    )
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Dict pins are attributed", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    values = stack.values(tid)
    plan_session = values["sessions"]["plan"]
    # The session was created with the dict pin verbatim ...
    state = stack.mock_state()
    assert state["sessions"][plan_session]["model"] == {
        "providerID": "acme",
        "id": "auto-a",
    }
    # ... and the registry entry carries the NORMALISED ref (the fix: dict
    # pins used to stamp None — the MCP release was a no-op and the run's
    # workload was invisible to auto resolution between syncs).
    r = _client.get(
        f"{STACK}/store/items",
        params={"namespace": ".".join(REGISTRY_NS), "key": plan_session},
    )
    assert r.status_code == 200, r.text
    entry = (r.json() or {}).get("value") or {}
    assert entry.get("model") == MODEL_A
    # The run's holder was acquired before the prompt and released on the
    # wait-loop exit — the acquire/release round trip ran through the real
    # store with the normalised ref.
    assert _get_holder(_client, tid, "plan") is None


def test_escalation_restart_re_syncs_the_load_table(stack, _client, cleanup):
    """The escalation ``restart`` re-anchors the holder table (the review
    finding's fix): the issue-creation guard syncs when BOTH ``sessions``
    and ``stage_models`` are EMPTY — restart now wipes both, so the
    restarted pipeline's FIRST agent run RE-SYNCS. Drift accumulated
    mid-issue (a foreign session started on the top-priority model AFTER
    issue creation — invisible between syncs) becomes visible at the
    restart: the restarted plan lands on the idle second model, in a NEW
    session."""
    threads, items = cleanup
    _seed_models(_client)
    items.append((META_NS, "models"))
    config_name = "it-auto-model-restart-resync"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])
    tid = stack.create_thread()
    threads.append(tid)

    stack.start(tid, "Restart re-syncs the load table", config_name=config_name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    first = stack.values(tid)["sessions"]["plan"]
    # Round 1: no load at issue creation -> the top-priority model.
    assert stack.mock_state()["sessions"][first]["model"]["id"] == "auto-a"

    # Escalate from the gate -> the escalation decision point.
    stack.resume(tid, {"action": "escalate", "note": None})
    assert stack.interrupt_kind(tid) == "escalation"

    # Drift accumulates mid-issue: a foreign session runs on the
    # top-priority model. Between syncs the table would NOT see it — until
    # a restart re-syncs.
    _mock_active(
        _client, {"ses_foreign_restart": {"providerID": "acme", "id": "auto-a"}}
    )

    # The restart decision: sessions AND stage_models wiped -> the guard
    # fires again -> the restarted pipeline's first run RE-SYNCS.
    stack.resume(tid, {"action": "restart"})
    assert stack.interrupt_kind(tid) == "gate1"

    values = stack.values(tid)
    second = values["sessions"]["plan"]
    state = stack.mock_state()
    # The re-sync saw the foreign load on model-a -> the restarted plan
    # landed on the idle second model, in a NEW session (sessions wiped).
    assert second != first
    assert state["sessions"][second]["model"] == {
        "providerID": "acme",
        "id": "auto-b",
    }
