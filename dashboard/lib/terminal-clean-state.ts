// The TERMINAL clean-state contract (issue #16 extended by issue #17): the
// per-stage FAILURE and EVIDENCE set every terminal-status writer clears, so
// a cancelled / done issue renders as CLOSED / COMPLETE — never as the
// failed run it used to be (no red "failed" node treatment, no conflict
// banner, no stale findings/outputs, no PR references to a disposed PR).
//
// MIRROR of ``_CLEAN_STATE_RESET`` in src/plan_approve_build/nodes/escalation.py
// (the graph's restart/cancel/done branches) PLUS ``retry_command``: the
// terminal decisions carry no retry, so the stale shell override goes too.
// The drift-guard source pin (tests/test_dashboard_terminal_clean_state_source.py)
// keeps the two sets EQUAL — extend both or neither.
//
// KEPT by the writers that merge this (unchanged behavior): the run history
// (``timeline`` / ``stage_history`` / ``node_runs``), the terminal metadata
// (``status`` / ``escalation_choice`` / ``completed_at``) and the cleanup
// outcomes, and the branch/worktree identity fields (the workspace cleanup
// owns them — ``branch`` stays because the PR panel renders it after done).
// Clearing ``pr_number`` does NOT touch GitHub: cancel closes the PR itself
// (the graph branch's own outcome rides the timeline); done leaves any open
// PR open — the cleared fields are dashboard live-state only.

/** The 26 per-stage fields a terminal-status writer clears (mirror of the
 * backend constant + ``retry_command`` — the pin enforces set equality). */
export const TERMINAL_CLEAN_STATE_FIELDS = [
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
] as const;

/** The values fragment for a terminal state write: every clean-state field
 * set to ``null`` — spread it into the ``values`` payload next to the
 * terminal metadata (``status`` / ``escalation_choice`` / ``completed_at``).
 * The ``timeline`` channel's ``add`` reducer keeps appending history around
 * it; the reducers never see a conflicting write (the fields are disjoint). */
export function terminalCleanStateValues(): Record<string, null> {
  const values: Record<string, null> = {};
  for (const field of TERMINAL_CLEAN_STATE_FIELDS) {
    values[field] = null;
  }
  return values;
}
