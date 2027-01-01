"""LIVE integration tests — the auto-model resolver end to end over real HTTP.

The unit suite (``tests/test_auto_model.py``) proves the resolver in-process
over the mock transport. These tests prove the same selection contracts
through the REAL stack — real Aegra server, real store reads (the graph
factory loads ``pipeline/meta`` -> ``models`` through
``PipelineServices.from_store``), real graph factory, real OpenCode client
code over HTTP, and real probe round trips.

The mock OpenCode server's ``/_mock/probe`` + ``/_mock/active`` controls
script the two probes (unusable models / running sessions); ``/_mock/state``
dumps the probe log + the session models the assertions read. All roles
point at the SAME mock server (the ``stack`` fixture), so the role-scoping
proof is the unit suite's host-aware request log — here the contracts are
the CHOICE (which model the session lands on) and the PROBE GATING (which
models were probed). The least-loaded fallback is silent.

Booting: see ``tests/live/conftest.py`` (isolated postgres, mock OpenCode,
``aegra serve`` from THIS checkout, then ``PAB_LIVE=1``).
"""

from __future__ import annotations

import time

import httpx
import pytest

from tests.live.conftest import MOCK_URL, STACK_URL as STACK

PINS_NS = ["pipeline", "pins"]
META_NS = ["pipeline", "meta"]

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
    when both are idle: the in-use probe ran (no sessions running), the
    availability probe ran on BOTH idle models (the short-prompt one-shot
    over real HTTP), and the plan session was created on the first."""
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
    # ... after BOTH probes: the in-use listing AND the availability
    # one-shot on every idle model (>1 idle -> probe them all).
    requests = state["requests"]
    assert any("/api/session/active" in r for r in requests), requests
    probes = [p for p in state["model_probes"] if p]
    assert sorted(probes) == sorted([MODEL_A, MODEL_B]), probes


def test_auto_skips_the_busy_model_on_retry(stack, _client, cleanup):
    """The in-use probe's contract over real HTTP: round 1 lands on the
    top-priority model; a FOREIGN session marked RUNNING on it (the
    ``/_mock/active`` control) makes the gate-reject retry's resolution
    skip the busy model — the retry's plan session lands on the second
    model (the only idle one — the single-idle availability probe confirms
    it usable, so no warning)."""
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

    # The load shifts: a foreign session runs on the top-priority model.
    _mock_active(_client, {"ses_foreign_a": {"providerID": "acme", "id": "auto-a"}})
    stack.resume(
        tid,
        {"action": "reject", "note": "redo the plan", "reject_target": "plan"},
    )
    assert stack.interrupt_kind(tid) == "gate1"

    second = stack.values(tid)["sessions"]["plan"]
    assert second != first
    state = stack.mock_state()
    # The retry's session was RECREATED on the idle second model (the busy
    # one was skipped by the in-use probe; the single idle model's
    # availability probe confirmed it usable — no warning).
    assert state["sessions"][second]["model"] == {"providerID": "acme", "id": "auto-b"}
    prompts = state["sessions"][second]["prompts"]
    assert prompts and "PLANNING stage" in prompts[0]  # the FULL template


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
    """Both curated models scripted RUNNING -> the plan stage's auto
    resolution hits the least-loaded fallback. The tie is broken by priority
    and no warning state channel is written."""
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
    """The single-idle probe rule end to end: the top model is RUNNING and
    the sole idle model is scripted UNUSABLE. The probe fails, but the
    least-loaded fallback still selects the idle model (zero active sessions)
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
