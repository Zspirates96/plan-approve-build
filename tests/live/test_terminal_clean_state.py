"""LIVE integration tests — Issue #17: the TERMINAL actions (cancel / mark
done) clear the stale per-stage state, through every execution path.

The unit suite (``tests/test_graph.py`` + the source pins in
``tests/test_dashboard_terminal_clean_state_source.py``) proves the shared
clean-state contract in-process. These tests prove it through the REAL stack:

1. **mark done** — a hard implement failure arms ``stage_error`` (the
   dashboard's red/failed treatment); "Yes, mark done" through the real
   graph clears the whole set — nothing would ever overwrite it on a
   terminal thread, so the decision itself clears it (the branch is
   retained, the worktree goes, the timeline records the completion);
2. **cancel** — the same arming; "Yes, cancel" clears the set too while
   the cancel's disposal behavior is unchanged (sessions force-stopped,
   worktree + branch family removed, the close outcomes ride the timeline);
3. **the stranded direct close** — the thread page's ``closeIssueDirectly``
   fallback (the resume refused with the stranded shape) writes the SAME
   cleared set: the page-fixture pattern of
   ``test_dashboard_escalate_bypass.py`` (the paused-state read and the
   resume stream are the mocked boundaries; the store/pin/thread identity
   are real), pinning the captured terminal state write.
4. **the FULL-SEED sweeps** — the tests above arm only ``stage_error`` /
   ``escalation`` naturally; these seed the ENTIRE 26-field stale set through
   the run input (the residue shape a previous round leaves), prove the
   topology never touches it before the decision, and pin that the terminal
   decision clears ALL of it through the real checkpoint machinery — AND the
   issue page RENDERS the terminal contract (the completion/cancelled banner,
   no red "failed" treatment on any node card). The cancel twin also pins
   the PR-close ordering on the real stack (a seeded ``pr_number`` with no
   ``pipeline/github`` config: the close attempt fails loudly, never skips).

(The config-delete cancel on the pipeline page is pinned by
``test_pipeline_delete_config_timing.py`` — it seeds the stale set on the
pinned thread and pins the clear alongside its ``completed_at`` invariant.)

Boot the stack per :mod:`tests.live.conftest` (Postgres 5433, mock OpenCode
4100, Aegra 2097), THEN the dashboard from the checkout under test for the
browser probe::

    cd dashboard
    $env:AEGRA_URL="http://127.0.0.1:2097"; $env:DASHBOARD_PASSWORD="<pw>"
    npm run build
    $env:PORT="3123"; node .next/standalone/server.js

Run with the live gate open::

    $env:PAB_LIVE="1"; $env:PAB_DASHBOARD_URL="http://localhost:3123";
    $env:PAB_DASHBOARD_PASSWORD="<pw>";
    uv run --extra live pytest tests/live/test_terminal_clean_state.py -q
"""

from __future__ import annotations

import json
import os
import time

import pytest

from plan_approve_build.nodes.agents import issue_branch_name
from tests.live.conftest import STACK_URL as STACK  # noqa: F401

ISSUE = "Add rate limiting to /api/build"

PLAN_STAGE = {"id": "plan", "kind": "plan"}
GATE1 = {"id": "gate1", "kind": "gate"}
IMPLEMENT_STAGE = {"id": "implement", "kind": "implement"}
GATE2 = {"id": "gate2", "kind": "gate"}

# The terminal clean-state set (mirror of the backend ``_CLEAN_STATE_RESET``
# + ``retry_command`` — the unit suite's drift pin keeps the three equal).
TERMINAL_CLEAN_STATE_FIELDS = (
    "stage_error",
    "escalation",
    "stop_request",
    "retry_command",
    "verify_status",
    "review_status",
    "test_status",
    "merge_outcome",
    "pr_outcome",
    "conflict",
    "test_findings",
    "review_findings",
    "verify_output",
    "verify_command",
    "verify_exit",
    "verify_command_hint",
    "deploy_command_hint",
    "implement_summary",
    "implement_commit_url",
    "review_summary",
    "test_output",
    "deploy_output",
    "deploy_command",
    "pr_number",
    "pr_url",
    "pr_description",
)

PINS_NS = ["pipeline", "pins"]

DASHBOARD_URL = os.environ.get("PAB_DASHBOARD_URL", "http://localhost:3123")
DASHBOARD_PASSWORD = os.environ.get("PAB_DASHBOARD_PASSWORD", "")

# The page probe's dedicated config (a leaked config would poison other
# modules' config lists — the teardown removes it).
PAGE_CONFIG_NAME = "it-terminal-clean-state-page"


def _pipeline_config(stack, name: str) -> dict:
    """plan -> gate1 -> implement -> gate2: the hard failure arms at
    implement (the escalation names it), and the decision points are the
    escalation card's terminal buttons."""
    return stack.put_config(name, [PLAN_STAGE, GATE1, IMPLEMENT_STAGE, GATE2])


def _arm_hard_failure(stack, tid: str) -> dict:
    """Drive the thread to the escalation the hard implement failure arms:
    gate1 -> approve -> the implement agent dies like a crashed OpenCode
    server -> the work wrapper escalates with ``stage_error`` set (the
    dashboard's red/failed node treatment). Returns the pre-decision state."""
    stack.mock_fail(prompts=1)
    stack.resume(tid, {"action": "approve", "note": None})
    state = stack.state(tid)
    assert state["values"]["status"] == "escalated", state["values"].get("status")
    intr = state["interrupts"][0]["value"]
    assert intr["kind"] == "escalation"
    assert intr["node"] == "implement"
    values = state["values"]
    assert values["stage_error"] and values["stage_error"]["node"] == "implement"
    return state


def test_mark_done_clears_the_stale_state(stack):
    """Issue #17 through the REAL stack — mark done: the hard failure's
    ``stage_error`` (and every stale per-stage marker) is cleared by the
    terminal decision itself (no node will ever run again on a terminal
    thread to overwrite it): the completed issue renders COMPLETE with
    neutral node cards. The worktree goes, the BRANCH is retained, the
    timeline records the completion."""
    name = "it-terminal-done"
    config = _pipeline_config(stack, name)
    tid = stack.create_thread()
    branch = issue_branch_name("", ISSUE, tid)
    stack.start(tid, ISSUE, config_name=name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    before = stack.values(tid)
    old_wt = before["worktree"]
    assert old_wt and branch
    _arm_hard_failure(stack, tid)

    stack.resume(tid, {"action": "done"})
    # Terminal: the run ended — nothing re-paused.
    assert stack.interrupt_kind(tid) is None
    after = stack.values(tid)
    # CLEAN STATE: the failure marker AND every stale per-stage marker are
    # cleared — the node card loses its red border/badge/error text.
    for field in TERMINAL_CLEAN_STATE_FIELDS:
        assert after.get(field) is None, field
    # Terminal metadata (issue #35's invariant) rides the decision.
    assert after["status"] == "done"
    assert after["escalation_choice"] == "done"
    assert after["completed_at"], "the done decision did not record completed_at"
    # The worktree goes (disposable); the BRANCH is RETAINED (the work may
    # be wanted — the PR panel renders it after done).
    ms = stack.mock_state()
    assert old_wt in ms["removed_worktrees"]
    assert after["worktree"] is None
    assert branch in ms["branches"]
    assert branch not in ms["removed_branches"]
    # The completion rides the timeline (the run HISTORY is kept).
    done_events = [e for e in after["timeline"] if e["node"] == "done"]
    assert done_events, "the done decision must record a 'done' timeline event"
    assert done_events[-1]["delta"]["status"] == "done"
    assert after["timeline"], "the history must survive the terminal decision"


def test_cancel_clears_the_stale_state(stack):
    """Issue #17 through the REAL stack — cancel: the same arming, the same
    clear (the closed issue renders CLOSED, not as the failed run), while
    the cancel's disposal behavior is UNCHANGED: every session the issue
    owns is force-stopped FIRST, then the worktree AND the branch family go,
    and the close outcomes ride the timeline."""
    name = "it-terminal-cancel"
    config = _pipeline_config(stack, name)
    tid = stack.create_thread()
    branch = issue_branch_name("", ISSUE, tid)
    stack.start(tid, ISSUE, config_name=name, config=config)
    assert stack.interrupt_kind(tid) == "gate1"
    before = stack.values(tid)
    old_wt = before["worktree"]
    plan_session = before["sessions"]["plan"]
    assert old_wt and branch and plan_session
    _arm_hard_failure(stack, tid)

    stack.resume(tid, {"action": "cancel"})
    after = stack.values(tid)
    # CLEAN STATE: the same full sweep as the done path ...
    for field in TERMINAL_CLEAN_STATE_FIELDS:
        assert after.get(field) is None, field
    assert after["status"] == "cancelled"
    assert after["escalation_choice"] == "cancel"
    assert after["completed_at"], "the cancel decision did not record completed_at"
    # ... the disposal behavior unchanged: the sessions were force-stopped
    # (the agents stopped before the checkout went), the worktree AND the
    # branch are gone (local + origin), and the close outcomes ride the
    # timeline (no PR was ever opened on this config — "none").
    ms = stack.mock_state()
    assert plan_session in ms["interrupts"]
    assert old_wt in ms["removed_worktrees"]
    assert after["worktree"] is None
    assert branch in ms["removed_branches"]
    assert branch not in ms["remote_branches"]
    esc = [e for e in after["timeline"] if e["node"] == "escalated"]
    assert esc, "the cancel must record an 'escalated' timeline event"
    delta = esc[-1]["delta"]
    assert delta["status"] == "cancelled"
    assert "worktrees" in delta and delta["worktrees"] != "none"
    assert "branches" in delta and delta["branches"] != "none"
    assert delta["pr"] == "none"
    assert after["timeline"], "the history must survive the terminal decision"


# --------------------------------------------------------------------------
# The FULL-SEED sweeps: the two tests above arm only ``stage_error`` /
# ``escalation`` naturally (this topology never reaches verify/review/test/
# pr, so the other fields were already None). These seed the ENTIRE 26-field
# stale set through the run INPUT — the residue shape a previous round would
# leave — prove NOTHING in the topology touches it before the decision, then
# pin that the terminal decision clears ALL of it through the real
# checkpoint machinery AND the issue page RENDERS the terminal contract
# (the completion/cancelled banner, no red "failed" treatment on any node
# card — its only source, ``stage_error``, is gone).
# --------------------------------------------------------------------------


def _full_stale_seed() -> dict:
    """The previous round's residue: every one of the 26 fields carrying a
    live stale value. ``stop_request`` names a DIFFERENT stage — the work
    wrapper clears a non-matching flag at the next node's entry — so it rides
    the sweep, not the survived set; ``stage_error`` / ``escalation`` are
    rewritten by the natural hard failure (the interrupt pins them)."""
    return {
        "stage_error": {"node": "implement", "error": "stale boom"},
        "escalation": {"node": "verify", "reason": "stage_error", "error": "stale"},
        "stop_request": "verify",
        "retry_command": "custom ci",
        "verify_status": "fail",
        "review_status": "findings",
        "test_status": "fail",
        "merge_outcome": "conflict",
        "pr_outcome": "created",
        "conflict": "dirty",
        "test_findings": ["x"],
        "review_findings": ["x"],
        "verify_output": "old CI output",
        "verify_command": "old ci",
        "verify_exit": 1,
        "verify_command_hint": "old ci",
        "deploy_command_hint": "old deploy",
        "implement_summary": "old summary",
        "implement_commit_url": "https://example.invalid/commit",
        "review_summary": "old review",
        "test_output": "old test output",
        "deploy_output": "old deploy output",
        "deploy_command": "old deploy",
        "pr_number": 7,
        "pr_url": "https://example.invalid/pull/7",
        "pr_description": "old PR body",
    }


# The seeded fields NOTHING in the plan -> gate1 -> implement(top) topology
# touches before the decision — their survival to the decision is what makes
# the post-decision sweep prove the DECISION's clear, not the run's.
_FULL_STALE_SURVIVED = (
    "verify_output",
    "verify_command",
    "test_output",
    "review_summary",
    "implement_summary",
    "conflict",
    "retry_command",
    "pr_number",
    "pr_url",
)


def _cleanup_fullseed_probe(stack, tid: str, config_name: str) -> None:
    """Best-effort teardown: thread + pin + config (a leaked thread would
    pollute later modules' issue lists — the mirror-reconcile module in
    particular counts on its own items)."""
    client = stack.client
    try:
        client.delete(f"{STACK}/threads/{tid}")
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass
    for namespace, key in [
        (PINS_NS, tid),
        (["pipeline", "configs"], config_name),
    ]:
        try:
            client.request(
                "DELETE", f"{STACK}/store/items", json={"namespace": namespace, "key": key}
            )
        except Exception:  # noqa: BLE001 - teardown is best effort
            pass


def _start_fullseed(stack, name: str) -> tuple[str, str, str]:
    """Seed the full stale set through the run input and drive the thread to
    the gate1 pause. Returns ``(tid, branch, old_worktree)``."""
    config = _pipeline_config(stack, name)
    tid = stack.create_thread()
    branch = issue_branch_name("", ISSUE, tid)
    stack.start(tid, ISSUE, config_name=name, config=config, extra_input=_full_stale_seed())
    assert stack.interrupt_kind(tid) == "gate1"
    before = stack.values(tid)
    seed = _full_stale_seed()
    for field in _FULL_STALE_SURVIVED:
        assert before[field] == seed[field], (
            f"{field} did not survive the run to the decision: {before.get(field)!r}"
        )
    old_wt = before["worktree"]
    assert old_wt and branch
    return tid, branch, old_wt


@pytest.mark.browser
def test_done_clears_a_fully_seeded_stale_state(stack, page):
    """Issue #17's FULL contract through the real stack — mark done: the
    ENTIRE 26-field stale set (seeded as the previous round's residue)
    survives the hard failure to the escalation and the done DECISION clears
    every field through the real checkpoint machinery — and the issue page
    RENDERS complete: the "Pipeline complete." banner shows and NO node card
    carries the red "failed" treatment (its only source, ``stage_error``, is
    cleared). The branch is retained; the worktree goes."""
    name = "it-terminal-done-fullseed"
    tid, branch, old_wt = _start_fullseed(stack, name)
    try:
        _arm_hard_failure(stack, tid)
        stack.resume(tid, {"action": "done"})
        assert stack.interrupt_kind(tid) is None
        after = stack.values(tid)
        for field in TERMINAL_CLEAN_STATE_FIELDS:
            assert after.get(field) is None, field
        assert after["status"] == "done"
        assert after["escalation_choice"] == "done"
        assert after["completed_at"], "the done decision did not record completed_at"
        ms = stack.mock_state()
        assert old_wt in ms["removed_worktrees"]
        assert after["worktree"] is None
        assert branch in ms["branches"]
        assert branch not in ms["removed_branches"]
        done_events = [e for e in after["timeline"] if e["node"] == "done"]
        assert done_events and done_events[-1]["delta"]["status"] == "done"
        # The RENDERS-complete contract: the banner shows, no node card keeps
        # the red "failed" badge (exact-text: the badge is its only source).
        page.goto(f"{DASHBOARD_URL}/issues/{tid}")
        page.get_by_text("Pipeline complete.").first.wait_for(
            state="visible", timeout=20_000
        )
        assert page.get_by_text("failed", exact=True).count() == 0
    finally:
        _cleanup_fullseed_probe(stack, tid, name)


@pytest.mark.browser
def test_cancel_clears_a_fully_seeded_stale_state(stack, page):
    """Issue #17's FULL contract through the real stack — cancel: the same
    full-seed sweep, while the cancel's disposal behavior is unchanged: every
    session force-stopped FIRST, the worktree AND the branch family gone, the
    close outcomes on the timeline — and the issue page RENDERS closed: the
    cancelled banner shows, no red "failed" badge survives.

    The PR-close ORDERING also rides here: the seeded ``pr_number`` with NO
    ``pipeline/github`` config on this stack shape — the close attempt fails
    loudly ("failed"), never skips ("none", the wrong-order signature: the
    clear riding BEFORE the close would have left ``pr_number`` empty when
    ``_close_open_pr`` read it)."""
    name = "it-terminal-cancel-fullseed"
    tid, branch, old_wt = _start_fullseed(stack, name)
    try:
        before = stack.values(tid)
        plan_session = before["sessions"]["plan"]
        assert plan_session
        _arm_hard_failure(stack, tid)
        stack.resume(tid, {"action": "cancel"})
        after = stack.values(tid)
        for field in TERMINAL_CLEAN_STATE_FIELDS:
            assert after.get(field) is None, field
        assert after["status"] == "cancelled"
        assert after["escalation_choice"] == "cancel"
        assert after["completed_at"], "the cancel decision did not record completed_at"
        ms = stack.mock_state()
        assert plan_session in ms["interrupts"]
        assert old_wt in ms["removed_worktrees"]
        assert after["worktree"] is None
        assert branch in ms["removed_branches"]
        assert branch not in ms["remote_branches"]
        esc = [e for e in after["timeline"] if e["node"] == "escalated"]
        assert esc, "the cancel must record an 'escalated' timeline event"
        delta = esc[-1]["delta"]
        assert delta["status"] == "cancelled"
        assert "worktrees" in delta and delta["worktrees"] != "none"
        assert "branches" in delta and delta["branches"] != "none"
        assert delta["pr"] == "failed", (
            f"pr={delta.get('pr')!r} — 'none' would prove the close read a "
            "PRE-cleared pr_number (the clear must ride the returned dict)"
        )
        assert after["timeline"], "the history must survive the terminal decision"
        # The RENDERS-closed contract: the cancelled banner shows, no node
        # card keeps the red "failed" badge.
        page.goto(f"{DASHBOARD_URL}/issues/{tid}")
        page.get_by_text("Issue cancelled", exact=False).first.wait_for(
            state="visible", timeout=20_000
        )
        assert page.get_by_text("failed", exact=True).count() == 0
    finally:
        _cleanup_fullseed_probe(stack, tid, name)


# --------------------------------------------------------------------------
# The stranded DIRECT close (the thread page's fallback) — the page-fixture
# pattern of test_dashboard_escalate_bypass.py: the paused-state read and
# the resume stream are the mocked boundaries (the stranded shape = the
# server refuses every resume), everything else (the store, the pin, the
# thread identity) is real. The assertion is the CAPTURED terminal state
# write: the same cleared set the graph's branches write.
# --------------------------------------------------------------------------


@pytest.fixture(scope="module")
def page(dashboard_pages):
    """Use the session browser with a module-isolated, logged-in context."""
    with dashboard_pages.open_page(
        DASHBOARD_URL,
        DASHBOARD_PASSWORD,
        viewport=(1280, 900),
        default_timeout=15000,
    ) as page:
        yield page


def _cleanup_page_probe(stack, tid: str) -> None:
    """Best-effort teardown: thread + pin + config."""
    client = stack.client
    try:
        client.delete(f"{STACK}/threads/{tid}")
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass
    for namespace, key in [(PINS_NS, tid), (["pipeline", "configs"], PAGE_CONFIG_NAME)]:
        try:
            client.request(
                "DELETE", f"{STACK}/store/items", json={"namespace": namespace, "key": key}
            )
        except Exception:  # noqa: BLE001 - teardown is best effort
            pass


def _probe_stranded_close(stack, page, action: str) -> None:
    """Drive ONE stranded terminal close through the real page and pin the
    captured terminal state write. ``action`` is "cancel" or "done" (the
    escalation card's two-step terminal buttons); the mocked boundaries:
    the paused-state read (the escalation interrupt over a NON-terminal
    status — the idempotency check must pass), the resume stream (the 400
    "Cannot resume" that makes the thread stranded) and the terminal state
    write itself (captured, then acked)."""
    tid = stack.create_thread()
    routes: list[str] = []
    try:
        config = stack.put_config(PAGE_CONFIG_NAME, [PLAN_STAGE, GATE1])
        stack.store_put(PINS_NS, tid, {"name": config["name"], "config": config})
        posted: list[dict] = []

        def _state_route(route):
            if route.request.method == "POST":
                # The terminal state write — capture it, ack it.
                posted.append(json.loads(route.request.post_data or "{}"))
                route.fulfill(
                    status=200, content_type="application/json", body="{}"
                )
                return
            # The paused-state read: the escalation interrupt over the
            # pre-close status (NOT terminal — the idempotency check in
            # closeIssueDirectly must let the close proceed).
            route.fulfill(
                status=200,
                content_type="application/json",
                body=json.dumps(
                    {
                        "values": {
                            "title": "IT terminal clean state",
                            "issue": ISSUE,
                            "repo": "demo",
                            "plan": "the plan",
                            "status": "escalated",
                            "round": 1,
                            "gate": None,
                            "feedback": None,
                            "timeline": [],
                            "attempts": {},
                        },
                        "next": [],
                        "tasks": [],
                        "interrupts": [
                            {
                                "id": "it-terminal-close-interrupt",
                                "value": {
                                    "kind": "escalation",
                                    "gate": None,
                                    "previous": "implement",
                                    "node": "implement",
                                    "reason": "stage_error",
                                    "error": "boom",
                                    "issue": ISSUE,
                                },
                            }
                        ],
                        "metadata": {},
                        "checkpoint": {
                            "checkpoint_id": "it-terminal-close",
                            "thread_id": tid,
                            "checkpoint_ns": "",
                        },
                        "parent_checkpoint": None,
                        "checkpoint_id": "it-terminal-close",
                        "parent_checkpoint_id": None,
                    }
                ),
            )

        def _stream_route(route):
            # The STRANDED shape: the server refuses every resume ("an
            # earlier run errored while its interrupt stayed pending") —
            # the late-400 fallback that routes the terminal decision to
            # closeIssueDirectly.
            route.fulfill(
                status=400,
                content_type="text/plain",
                body="Cannot resume: thread is not in interrupted state",
            )

        page.route(f"**/api/aegra/threads/{tid}/state", _state_route)
        page.route(f"**/api/aegra/threads/{tid}/runs/stream", _stream_route)
        routes = [
            f"**/api/aegra/threads/{tid}/state",
            f"**/api/aegra/threads/{tid}/runs/stream",
        ]

        page.goto(f"{DASHBOARD_URL}/issues/{tid}")
        first = page.get_by_role(
            "button", name="Cancel issue" if action == "cancel" else "Mark done",
            exact=True,
        )
        first.wait_for(state="visible", timeout=20_000)
        first.click()
        confirm = page.get_by_role(
            "button",
            name="Yes, cancel" if action == "cancel" else "Yes, mark done",
            exact=True,
        )
        confirm.wait_for(timeout=20_000)
        confirm.click()
        page.wait_for_selector(
            "text=Issue cancelled" if action == "cancel" else "text=Issue marked done",
            timeout=20_000,
        )

        # The captured terminal state write: the terminal metadata AND the
        # FULL cleared set (issue #17 — the stranded close renders like the
        # graph's terminal branches, never as the failed run).
        assert len(posted) == 1, posted
        values = posted[0].get("values") or {}
        expected_status = "cancelled" if action == "cancel" else "done"
        assert values.get("status") == expected_status, values.get("status")
        assert values.get("escalation_choice") == action
        assert values.get("completed_at"), "the direct close did not record completed_at"
        for field in TERMINAL_CLEAN_STATE_FIELDS:
            assert field in values, f"{field} missing from the terminal write"
            assert values[field] is None, f"{field} survived the direct close"
        timeline = values.get("timeline") or []
        assert timeline, "the direct close must record a timeline event"
        assert timeline[-1]["delta"]["status"] == expected_status
    finally:
        for route in routes:
            page.unroute(route)
        _cleanup_page_probe(stack, tid)


@pytest.mark.browser
def test_stranded_direct_cancel_clears_the_stale_state(stack, page):
    """The stranded fallback for CANCEL writes the cleared set: the resume
    refused with the stranded shape -> ``closeIssueDirectly("cancel")`` ->
    the captured state write carries ``cancelled`` + the terminal metadata +
    ALL 26 clean-state fields null."""
    _probe_stranded_close(stack, page, "cancel")


@pytest.mark.browser
def test_stranded_direct_done_clears_the_stale_state(stack, page):
    """The stranded fallback for MARK DONE writes the cleared set (the same
    write shape as the cancel probe — ``done`` + ``escalation_choice`` +
    the full clear)."""
    _probe_stranded_close(stack, page, "done")
