"""LIVE integration tests — the "decision executing" display contract
(issue #14, the restart-pipeline glitch) end to end.

The reported scenario: a user clicks **Restart pipeline** on an escalated
issue; the dashboard records the decision (the DECISION queue item) and
says it will be executed — correct. But the execution works and the
DISPLAY fails: between "the dispatcher consumed the decision item" and
"the resumed run's first post-decision checkpoint" the state endpoint
keeps serving the PRE-decision checkpoint (LangGraph commits a node's
updates when the node RETURNS; a restart's in-place workspace reset is
several sequential shell round-trips — the window is WIDE). Before the
fix the receipt died with the queue item and the escalation card
re-rendered UNDECIDED ("Escalated — your call") while the poller froze on
the stale interrupt — the page needed a MANUAL reload to show the thread
running.

What only a RUNNING system proves — and what this module pins, following
``test_dashboard_escalation_retry.py``'s patterns (the source pins,
``tests/test_dashboard_decision_executing_source.py``, keep the contract
from drifting when this gate is closed):

- the RESTART scenario (the issue's named flow): escalate a thread (the
  API resume to the escalation interrupt, as ``test_restart_fresh`` does),
  open the thread page, click **Restart pipeline** and assert the DECISION
  item's shape, run ONE real dispatcher tick so the worker consumes it,
  and — with the window held open DETERMINISTICALLY by scripting the
  restart's in-place-reset shell through the mock's ``delay_secs`` rule
  (``git reset --hard`` sleeps: the reset runs after the session-interrupt
  calls and before the plan stage's prompt, so the ordering is safe, and
  the single-threaded mock is exclusive during the window) — assert
  WITHOUT any manual reload:
  (a) the page shows the executing treatment and NOT "Escalated — your
      call" (the decision is visibly being executed, not lost; the
      controls are hidden) — AND the escalation CARD itself carries the
      executing heading (the banner alone must not carry the phase while
      the card re-arms: the card's prop wiring is part of the contract),
      and NO stale "decision registered" panel label rides the window
      (EXECUTING takes precedence over the receipt — the node panels must
      read "decision executing");
  (b) the page reaches the running rendering (the first stage's running
      panel) once the delay elapses and the post-decision checkpoint
      lands.
  Before the fix both fail deterministically (frozen red card; the ~Ns
  window vs the 2s poll cycle).
- the GATE-decision variant (queued reject): the SECOND interrupt kind's
  decision item shape + real-dispatcher consumption + outcome (the gate
  node's replay has no slowable side effect, so its executing window is
  sub-poll-cycle — observing the treatment would be racy; the outcome is
  the proof the decision executed).

Boot the stack per :mod:`tests.live.conftest` (Postgres 5433, mock
OpenCode 4100, Aegra 2097) THEN the dashboard from THIS checkout on port
3123, and run with the gate open::

    $env:PAB_LIVE="1"; $env:PAB_DASHBOARD_URL="http://localhost:3123";
    $env:PAB_DASHBOARD_PASSWORD="<pw>";
    uv run --extra live pytest tests/live/test_decision_executing_display.py -q
"""

from __future__ import annotations

import asyncio
import os
import time

import httpx
import pytest

from plan_approve_build.queue_worker import QueueWorker
from tests.live.conftest import STACK_URL as STACK  # noqa: E402

pytestmark = pytest.mark.browser

DASHBOARD_URL = os.environ.get("PAB_DASHBOARD_URL", "http://localhost:3123")
DASHBOARD_PASSWORD = os.environ.get("PAB_DASHBOARD_PASSWORD", "")

QUEUE_NS = ["pipeline", "queue"]
PINS_NS = ["pipeline", "pins"]
CONFIGS_NS = ["pipeline", "configs"]

PLAN_STAGE = {"id": "plan", "kind": "plan"}
GATE1 = {"id": "gate1", "kind": "gate"}

ISSUE = "Show the executed decision (issue #14)"

CONFIG_NAME = "it-decision-executing"

# The held windows, scripted on the mock BEFORE the dispatcher runs:
# - the RESTART's in-place reset: the mock sleeps the ``git reset --hard``
#   shell (delay_secs) — the resumed run's escalation node stays mid-replay
#   (the workspace reset is several sequential shell round-trips) and the
#   state endpoint keeps serving the pre-decision checkpoint. Several 2s
#   poll cycles fit inside, which is exactly the window the reported
#   glitch fell into. The reset runs after the session-interrupt calls and
#   before the plan stage's prompt, so the ordering is safe.
# - the RESTARTED first stage (plan): the mock also sleeps its first prompt
#   (the prompt rule's delay_secs — the agent's prompt POST stays in
#   flight), so the plan stage stays RUNNING long enough for the page's
#   poll cycle to observe the running rendering (without it the stage can
#   finish inside a single poll interval and the rendering is never seen).
# The single-threaded mock is exclusive during each window — nothing else
# needs it (the dashboard polls Aegra, not the mock). The window must stay
# open LONGER than the whole (a) assertion set takes — banner flip + the
# card-level pins + the panel pin — with headroom for a loaded CI machine
# (observed: a 12 s window closed mid-assertions under full-suite load and
# unmounted the card before the controls pin ran). The client's shell
# timeout defaults to 1800 s, so a ~25 s sleep is far inside it.
RESET_DELAY_SECS = 25
RESET_RULE = {
    "command_contains": "git reset --hard",
    "delay_secs": RESET_DELAY_SECS,
    "exit": 0,
    "output": "",
}
# The restarted plan stage's FIRST prompt is the full PLANNING template (a
# brand-new session — test_restart_fresh proves it). Hold it open so the
# running rendering is observable; answer with the default plan text so the
# stage completes cleanly afterwards.
PLAN_PROMPT_RULE = {
    "contains": "PLANNING stage",
    "ordinal": 1,
    "response": "1. Read the code.\n2. Make the smallest change.\n3. Verify with make test.",
    "delay_secs": 10,
}

# The reject the gate variant writes (the decision item must carry it).
REJECT_NOTE = "IT executing-window reject: rework the plan."


# --------------------------------------------------------------------------
# helpers (the escalation-retry / queue-live patterns)
# --------------------------------------------------------------------------


def _drain(client: httpx.Client) -> None:
    """Clean slate: delete every pipeline thread, every queue item, and the
    concurrency + pause settings (the queue_live pattern)."""
    r = client.post(
        f"{STACK}/threads/search",
        json={"metadata": {"graph": "pipeline"}, "limit": 1000},
    )
    assert r.status_code < 300, f"thread search failed: {r.status_code} {r.text}"
    for t in r.json():
        tid = t["thread_id"]
        r = client.delete(f"{STACK}/threads/{tid}")
        if r.status_code >= 400:
            rr = client.get(f"{STACK}/threads/{tid}/runs")
            for run in (rr.json() if rr.status_code < 300 else []):
                client.post(f"{STACK}/threads/{tid}/runs/{run['run_id']}/cancel")
            time.sleep(1)
            r = client.delete(f"{STACK}/threads/{tid}")
        assert r.status_code < 300, f"thread delete failed: {r.status_code} {r.text}"
    r = client.post(
        f"{STACK}/store/items/search",
        json={"namespace_prefix": QUEUE_NS, "limit": 500},
    )
    assert r.status_code < 300, r.text
    for item in r.json().get("items", []):
        client.request(
            "DELETE",
            f"{STACK}/store/items",
            json={"namespace": item["namespace"], "key": item["key"]},
        )
    for key in ("queue_concurrency", "queue_paused"):
        client.request(
            "DELETE",
            f"{STACK}/store/items",
            json={"namespace": ["pipeline", "meta"], "key": key},
        )


def _cleanup(stack, tid: str) -> None:
    """Best-effort teardown: the thread (cancelling live runs first), its
    pin, the config, and any scripted shell rules."""
    client = stack.client
    try:
        stack.mock_shell_script([])
        stack.mock_script([])
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass
    try:
        rr = client.get(f"{STACK}/threads/{tid}/runs")
        if rr.status_code < 300:
            for run in rr.json():
                client.post(f"{STACK}/threads/{tid}/runs/{run['run_id']}/cancel")
        time.sleep(1)
        client.delete(f"{STACK}/threads/{tid}")
        for ns in (QUEUE_NS, PINS_NS):
            client.request(
                "DELETE", f"{STACK}/store/items", json={"namespace": ns, "key": tid}
            )
        client.request(
            "DELETE",
            f"{STACK}/store/items",
            json={"namespace": CONFIGS_NS, "key": CONFIG_NAME},
        )
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _tick() -> None:
    """One dispatch pass of the REAL worker against the REAL server (the
    ``test_agent_error_escalation`` pattern — no worker process needed).

    ``asyncio.run`` needs NO loop on the calling thread — and the browser
    module's Playwright sync API keeps one RUNNING there (its greenlet
    bridge drives the async side on the thread's loop), so when a loop is
    already running the pass goes to a fresh loop in a worker thread
    instead. Both call shapes behave identically."""

    async def _run() -> None:
        async with httpx.AsyncClient(base_url=STACK, timeout=60) as client:
            await QueueWorker(client, "anonymous").tick()

    if asyncio.events._get_running_loop() is not None:
        import concurrent.futures

        def _fresh_loop() -> None:
            loop = asyncio.new_event_loop()
            try:
                loop.run_until_complete(_run())
            finally:
                loop.close()

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pool.submit(_fresh_loop).result()
    else:
        asyncio.run(_run())


def _wait_escalation(stack, tid: str, timeout: float = 90.0) -> dict:
    """Poll the thread state until the run pauses at an escalation interrupt
    (the status/interrupt visibility race: re-read a few seconds when the
    status says escalated but the list is still empty)."""
    deadline = time.time() + timeout
    state: dict = {}
    while time.time() < deadline:
        state = stack.state(tid)
        interrupts = state.get("interrupts") or []
        if interrupts:
            value = interrupts[0].get("value") or {}
            if value.get("kind") == "escalation":
                return state
        time.sleep(0.5)
    pytest.fail(f"the run never paused at an escalation: {state}")


def _wait_decision_item(stack, tid: str, timeout: float = 20.0) -> dict:
    """Poll the store until the thread page's decide() has written the
    DECISION item (order 0 + the resume payload) and return its value."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        r = stack.client.post(
            f"{STACK}/store/items/search",
            json={"namespace_prefix": QUEUE_NS, "limit": 500},
        )
        assert r.status_code < 300, r.text
        for item in r.json().get("items", []):
            if item["key"] == tid and (item.get("value") or {}).get("resume") is not None:
                return item["value"]
        time.sleep(0.5)
    pytest.fail(f"the decision click never wrote a decision queue item for {tid}")


def _queue_items(client: httpx.Client) -> dict[str, dict]:
    r = client.post(
        f"{STACK}/store/items/search",
        json={"namespace_prefix": QUEUE_NS, "limit": 500},
    )
    assert r.status_code < 300, r.text
    return {i["key"]: i["value"] for i in r.json().get("items", [])}


@pytest.fixture(scope="module")
def page(dashboard_pages):
    """Use the session browser with a module-isolated, logged-in context."""
    with dashboard_pages.open_page(
        DASHBOARD_URL,
        DASHBOARD_PASSWORD,
        viewport=(1280, 800),
        default_timeout=15000,
    ) as page:
        yield page


# --------------------------------------------------------------------------
# the restart scenario — the issue's named flow
# --------------------------------------------------------------------------


def test_restart_decision_executes_visible_without_manual_reload(page, stack):
    """The reported glitch, end to end: click Restart pipeline -> the
    decision is recorded -> the REAL dispatcher executes it -> the page shows
    the decision EXECUTING (not the re-armed "Escalated — your call") and
    reaches the running rendering on its own — NO manual reload.

    The window is held open deterministically by the mock's ``delay_secs``
    rule on the restart's ``git reset --hard`` (several 2s poll cycles fit
    inside). Before the fix the receipt died with the queue item, the card
    re-armed red, and the poller froze on the stale interrupt."""
    _drain(stack.client)
    config = stack.put_config(CONFIG_NAME, [PLAN_STAGE, GATE1])
    tid = stack.create_thread()
    stack.start(tid, ISSUE, config_name=config["name"], config=config)
    try:
        assert stack.interrupt_kind(tid) == "gate1"
        # Pause at the escalation decision point (the API resume, as
        # test_restart_fresh does — the gate's Escalate decision moves the
        # thread to the escalation interrupt).
        stack.resume(tid, {"action": "escalate", "note": None})
        assert stack.interrupt_kind(tid) == "escalation"

        # Hold BOTH windows open BEFORE the dispatcher runs: the resumed
        # run's escalation node replays into the in-place reset (whose
        # ``git reset --hard`` the mock delays — the executing window), and
        # the restarted plan stage's first prompt is delayed too (the
        # running rendering stays observable).
        stack.mock_shell_script([RESET_RULE])
        stack.mock_script([PLAN_PROMPT_RULE])

        page.goto(f"{DASHBOARD_URL}/issues/{tid}")
        page.wait_for_selector("text=Escalated — your call", timeout=20_000)
        page.get_by_role("button", name="Restart pipeline", exact=True).click()

        # The decide() write: a DECISION item at the top (order 0) carrying
        # the restart — the exact shape the worker dispatches.
        item = _wait_decision_item(stack, tid)
        assert item["order"] == 0, item
        assert item["resume"] == {"action": "restart"}, item
        # The receipt: while the item waits, the page says the decision is
        # REGISTERED (the neutral surface — not the re-armed card).
        page.wait_for_selector("text=Decision registered: Restart pipeline", timeout=10_000)

        # The REAL dispatcher consumes it: the resume run starts, the item
        # is deleted, and the escalation node replays into the (delayed)
        # workspace reset — the state endpoint keeps serving the
        # pre-decision checkpoint for the whole window.
        _tick()
        assert tid not in _queue_items(stack.client), (
            "the dispatcher never consumed the decision item"
        )

        # (a) NO manual reload: the page flips itself into the executing
        # treatment — the decision is visibly being executed, not lost.
        page.wait_for_selector("text=Decision executing", timeout=8_000)
        assert page.locator("text=Escalated — your call").count() == 0, (
            "the escalation card re-armed as UNDECIDED while the decision executes"
        )
        # The decision controls are hidden for the duration (a decision
        # written during the window could be pruned by the dispatcher and
        # lost without a trace).
        assert page.get_by_role(
            "button", name="Restart pipeline", exact=True
        ).count() == 0, (
            "the decision controls must be hidden while the decision executes"
        )
        # The CARD-level executing treatment — the glitch's named surface:
        # the escalation card ITSELF must render the neutral executing
        # heading. The banner alone must not carry the phase while the card
        # re-arms — that is the reported regression's exact shape (and the
        # prop wiring that feeds the card is part of the contract: the card
        # component renders the treatment only when it RECEIVES the phase).
        page.wait_for_selector("text=Escalation decision executing", timeout=8_000)
        # EXECUTING takes precedence over the registered receipt: the node
        # panels' decision label must read "decision executing", never a
        # stale "decision registered" — the receipt died with the queue item
        # exactly once already (the glitch); the executing phase must not
        # resurrect it beside itself (the banner effect's EXECUTING branch
        # must clear the receipt state, not only set its own). Scoped to the
        # panel summaries: the decide() success TOAST ("Decision registered:
        # <action>") lives in the notifications region and auto-dismisses
        # after 6 s — it must not interfere with this pin.
        assert page.locator(
            "details[id^='panel-'] summary:has-text('decision registered')"
        ).count() == 0, (
            "a stale 'decision registered' panel label rode the executing "
            "window (EXECUTING must take precedence over the receipt)"
        )

        # (b) Still NO reload: once the delay elapses and the post-decision
        # checkpoint lands, the page reaches the running rendering on its
        # own — the first stage (plan, restarted) runs.
        page.wait_for_selector("text=attempt 1 running", timeout=60_000)
        assert page.locator("text=Decision executing").count() == 0, (
            "the executing treatment must clear once the checkpoint lands"
        )
    finally:
        _cleanup(stack, tid)


def test_gate_reject_decision_is_consumed_and_executed(page, stack):
    """The SECOND interrupt kind (a queued gate reject): the decide() write
    shape, the real dispatcher's consumption, and the outcome — the gate
    node's replay has no slowable side effect, so its executing window is
    sub-poll-cycle and observing the treatment would be racy; the outcome
    (the reject resumed the plan session with its note) is the proof the
    decision executed."""
    _drain(stack.client)
    config = stack.put_config(CONFIG_NAME, [PLAN_STAGE, GATE1])
    tid = stack.create_thread()
    stack.start(tid, ISSUE, config_name=config["name"], config=config)
    try:
        assert stack.interrupt_kind(tid) == "gate1"
        s1 = stack.values(tid)["sessions"]["plan"]

        page.goto(f"{DASHBOARD_URL}/issues/{tid}")
        # The gate panel auto-opens for the pending gate; the card's reject
        # form is ready (the single candidate "plan" is preselected).
        note = page.locator("#gate-note")
        note.wait_for(state="visible", timeout=20_000)
        note.fill(REJECT_NOTE)
        page.get_by_role("button", name="Reject", exact=True).click()

        # The decide() write: a DECISION item at the top (order 0) carrying
        # the reject + its note + destination — the exact shape the worker
        # dispatches (the kind guard accepts reject on the gate interrupt).
        item = _wait_decision_item(stack, tid)
        assert item["order"] == 0, item
        assert item["resume"] == {
            "action": "reject",
            "note": REJECT_NOTE,
            "reject_target": "plan",
        }, item

        # The REAL dispatcher consumes it: the resume run starts and the
        # gate node replays the reject (bouncing to the plan stage).
        _tick()
        assert tid not in _queue_items(stack.client), (
            "the dispatcher never consumed the decision item"
        )

        # Outcome: the reject executed — the plan session was resumed with
        # the note (round 2; the same proof test_restart_after_gate_reject
        # uses).
        deadline = time.time() + 90.0
        prompts: list[str] = []
        while time.time() < deadline:
            prompts = (stack.mock_state()["sessions"].get(s1) or {}).get("prompts") or []
            if len(prompts) >= 2:
                break
            time.sleep(0.5)
        assert len(prompts) >= 2, (
            f"the queued reject never resumed the plan session with its note: {prompts}"
        )
        assert any(REJECT_NOTE in p for p in prompts), (
            f"the resumed plan prompt never carried the reject's note: {prompts}"
        )
    finally:
        _cleanup(stack, tid)