"""Static pins for the TERMINAL clean-state contract (issue #17).

Issue #16 made the escalation RESTART clear the per-stage failure/evidence
state (a restarted issue renders as if freshly created); issue #17 extends
the SAME contract to the two TERMINAL actions — cancel and mark done — on
EVERY path that executes them:

* the graph's ``cancel`` / ``done`` branches merge the shared backend
  constant ``_CLEAN_STATE_RESET`` (src/plan_approve_build/nodes/escalation.py)
  plus ``retry_command`` — the same constant the ``restart`` branch merges
  (ONE source of truth; per-branch copies drift silently);
* the dashboard's terminal writers OUTSIDE the graph — the thread page's
  stranded direct close (``closeIssueDirectly``) and the pipeline page's
  cancel-on-config-delete (``performDelete``) — merge the mirrored constant
  ``TERMINAL_CLEAN_STATE_FIELDS`` / ``terminalCleanStateValues()`` from
  ``dashboard/lib/terminal-clean-state.ts`` (26 fields: the backend set +
  ``retry_command``).

This is a source-level pin (the repository has no JavaScript unit runner);
the live suites (``tests/live/test_terminal_clean_state.py`` and the
escalation/browser modules) prove the written state against a booted stack.
The drift guard: the TS set must stay SET-EQUAL to the backend constant —
extend both or neither.
"""

from __future__ import annotations

import re
from pathlib import Path

_REPO = Path(__file__).resolve().parents[1]
_ESCALATION = _REPO / "src" / "plan_approve_build" / "nodes" / "escalation.py"
_TS_LIB = _REPO / "dashboard" / "lib" / "terminal-clean-state.ts"
_THREAD_PAGE = _REPO / "dashboard" / "app" / "issues" / "[id]" / "page.tsx"
_PIPELINE_PAGE = _REPO / "dashboard" / "app" / "pipeline" / "page.tsx"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _between(src: str, start: str, end: str) -> str:
    start_at = src.index(start)
    end_at = src.index(end, start_at + len(start))
    return src[start_at:end_at]


def _backend_clean_state_fields() -> set[str]:
    """The field names of the ``_CLEAN_STATE_RESET`` dict literal."""
    src = _read(_ESCALATION)
    assert src.count("_CLEAN_STATE_RESET = {") == 1, (
        "the shared constant must be defined EXACTLY once"
    )
    body = _between(src, "_CLEAN_STATE_RESET = {", "\n}")
    return set(re.findall(r'"(\w+)":', body))


def _ts_clean_state_fields() -> set[str]:
    """The field names of the dashboard mirror's field list."""
    src = _read(_TS_LIB)
    body = _between(src, "TERMINAL_CLEAN_STATE_FIELDS = [", "\n] as const;")
    return set(re.findall(r'"(\w+)"', body))


def test_the_dashboard_mirror_is_set_equal_to_the_backend_constant() -> None:
    """The cross-language drift guard: the TS mirror equals the backend
    constant PLUS ``retry_command`` (the terminal decisions carry no retry —
    a stale shell override has no consumer left — while the restart branch
    clears it in its own run-level reset)."""
    backend = _backend_clean_state_fields()
    ts = _ts_clean_state_fields()
    assert "retry_command" not in backend  # the restart-level split, pinned
    assert ts == backend | {"retry_command"}, (
        f"the TS mirror drifted from the backend constant: "
        f"missing {sorted((backend | {'retry_command'}) - ts)}, "
        f"extra {sorted(ts - (backend | {'retry_command'}))}"
    )
    # The contract's anchors on BOTH sides (a silent wholesale wipe of
    # either set would otherwise pass the equality above).
    for anchor in ("stage_error", "escalation", "conflict", "pr_number"):
        assert anchor in backend, anchor
        assert anchor in ts, anchor


def test_all_three_graph_branches_consume_the_shared_constant() -> None:
    """ONE source of truth: restart / cancel / done each merge
    ``**_CLEAN_STATE_RESET`` — no per-branch copy survives. The terminal
    branches merge ``retry_command: None`` alongside it."""
    src = _read(_ESCALATION)
    cancel = _between(src, 'if action == "cancel":', 'if action == "done":')
    done = _between(src, 'if action == "done":', "# Continue retries")
    restart = _between(src, 'if action == "restart":', "\n        return updates")
    for branch, name in ((cancel, "cancel"), (done, "done"), (restart, "restart")):
        assert "**_CLEAN_STATE_RESET" in branch, f"{name} must merge the shared constant"
    for branch, name in ((cancel, "cancel"), (done, "done")):
        assert '"retry_command": None' in branch, f"{name} must clear retry_command"
    # The cancel ORDERING pin's anchor: the PR close reads the PRE-clear
    # state — ``_close_open_pr`` runs BEFORE the returned dict is built.
    assert cancel.index("_close_open_pr(services, state)") < cancel.index(
        "**_CLEAN_STATE_RESET"
    )


def test_thread_page_direct_close_merges_the_shared_clear() -> None:
    """``closeIssueDirectly`` (the stranded-thread fallback for BOTH terminal
    decisions) merges the shared values fragment into its terminal state
    write — next to the terminal metadata, not instead of it."""
    page = _read(_THREAD_PAGE)
    assert 'import { terminalCleanStateValues } from "@/lib/terminal-clean-state";' in page
    close = _between(
        page,
        "async function closeIssueDirectly(",
        "/** Escalation model override",
    )
    assert "...terminalCleanStateValues()," in close
    # The terminal metadata stays (issue #35's invariant): the clear is
    # ADDITIVE to status / escalation_choice / completed_at / timeline.
    for anchor in ("status,", "escalation_choice: action,", "completed_at:", "timeline: ["):
        assert anchor in close, anchor
    # The clear rides INSIDE the values payload of the state write.
    body = _between(close, "body: JSON.stringify({", "}),")
    assert "...terminalCleanStateValues()," in body


def test_pipeline_page_config_delete_cancel_merges_the_shared_clear() -> None:
    """``performDelete``'s cancel-on-config-delete write merges the shared
    fragment too — the third terminal writer. Minimal change pinned: ONLY
    the clear fields ride it (no escalation_choice / timeline there — that
    flow is config-deletion hygiene, not an escalation decision; the
    ``completed_at`` invariant it already pins stays)."""
    page = _read(_PIPELINE_PAGE)
    assert 'import { terminalCleanStateValues } from "@/lib/terminal-clean-state";' in page
    delete = _between(page, "async function performDelete()", "\n  /**\n   * One-shot migration")
    write = _between(delete, 'status: "cancelled",', "cancelled += 1;")
    assert "...terminalCleanStateValues()," in write
    assert "completed_at: new Date().toISOString()," in write
    # The config-delete path deliberately stays minimal: no decision
    # metadata on this write.
    assert "escalation_choice" not in write
    assert "timeline" not in write


def test_the_shared_helper_builds_null_values() -> None:
    """The values helper nulls EVERY listed field (the fragment's contract:
    a terminal state write carries ``field: null`` for all 26)."""
    src = _read(_TS_LIB)
    helper = _between(
        src,
        "export function terminalCleanStateValues()",
        "\n}",
    )
    assert "for (const field of TERMINAL_CLEAN_STATE_FIELDS)" in helper
    assert "values[field] = null;" in helper
