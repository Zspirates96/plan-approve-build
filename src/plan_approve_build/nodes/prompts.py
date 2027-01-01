"""Stage prompt templates.

Prompts belong to the engine, not the topology. Each stage template ends with
its reporting tool; resumed retries get the short :data:`CONTINUE` prompt — a
known stage kind names its reporting tool in the closing line (the agent
resubmits its output through it). Injected content is tagged so Markdown
inside a value cannot become prompt structure.
"""

from __future__ import annotations

SECTION_MAX_CHARS = 8_000


def _bounded_text(value: str | None, max_chars: int = SECTION_MAX_CHARS) -> str:
    text = str(value or "").strip()
    if len(text) > max_chars:
        text = text[:max_chars].rstrip() + "\n… [truncated]"
    return text


def tagged_section(
    label: str,
    tag: str,
    value: str | None,
    *,
    max_chars: int = SECTION_MAX_CHARS,
) -> str:
    """Render a bounded ``label`` + tagged section, or an empty string."""
    text = _bounded_text(value, max_chars)
    if not text:
        return ""
    return f"\n{label.capitalize()}:\n<{tag}>\n{text}\n</{tag}>\n"


def list_section(
    label: str,
    tag: str,
    values: list[str] | None,
    *,
    max_chars: int = SECTION_MAX_CHARS,
) -> str:
    items = [str(value).strip() for value in (values or []) if str(value).strip()]
    return tagged_section(label, tag, "\n".join(items), max_chars=max_chars)


def feedback_section(feedback: str | None, label: str = "previous feedback") -> str:
    return tagged_section(label, "feedback", feedback)


def review_feedback_section(gate_note: str | None, feedback: str | None) -> str:
    """Combine the human gate note and retry feedback without duplication."""
    gate = str(gate_note or "").strip()
    retry = str(feedback or "").strip()
    if gate == retry:
        content = gate or retry
    elif gate and retry:
        content = f"Human gate feedback:\n{gate}\n\nRetry feedback:\n{retry}"
    else:
        content = gate or retry
    return tagged_section("Review feedback", "feedback", content)


PLAN = """You are the PLANNING stage of an autonomous coding pipeline.
You work on branch {branch}, cut from {base_ref} and merging into {target_ref}.

<issue>
{issue}
</issue>
{feedback_section}

## Task
Read the repository and produce a concrete implementation plan against {target_ref}. For each major step, explain what it is, why it is needed, and what problem it solves.

## Git — read-only tier
Run ``git fetch origin``. If {base_ref} advanced, run ``git rebase {base_ref}``. Inspect and rebase only; never commit, push, or merge.

## Report
Call the `pipeline` MCP server's `plan_submit` tool (`pipeline_plan_submit`) with the plan as `plan`. A human reads it verbatim in the pipeline dashboard, and downstream stages consume it too: make it readable and well structured — clear Markdown sections, short paragraphs and bullets, no internal shorthand or raw dumps. The tool call is the stage result. Call it once, then stop."""

SYNC_BLOCK = """## Git sync — start of work
Run ``git fetch origin``, then rebase the issue branch onto {base_ref}. Resolve every conflict with ``git -c core.editor=true rebase --continue`` until it completes.

If origin/{branch} moved or was rewritten, compare commits with ``git cherry`` / patch-id; drop duplicates, replay unique work, and restore stashed work. Never blindly reset.

Use ``--force-with-lease`` only for your own rebased/amended history. Never discard uncommitted work. Use ``report_error`` when an incoming commit's purpose is unclear."""

IMPLEMENT = """You are the IMPLEMENTATION stage of an autonomous coding pipeline.
You work on branch {branch}, cut from {base_ref} and merging into {target_ref}.

<issue>
{issue}
</issue>

<plan>
{plan}
</plan>
{feedback_section}
""" + SYNC_BLOCK + """

## Task
Implement the plan.

- Run the repository's unit tests, excluding live-server and real-external-system tests. Fix failures in tests that ran.
- Commit with a descriptive message and push to the issue branch ONLY. Never push the target branch ({target_ref}).
- Do not create a pull request.

## Report
Call the `pipeline` MCP server's `implement_submit` tool (`pipeline_implement_submit`) with a short summary of what changed as `summary`, and the command the VERIFY stage should run to test this repository (its unit-test / CI command, e.g. ``make test`` or ``pytest -q``) as `verify_command`. The `summary` is read by a human verbatim in the pipeline dashboard: write it as readable, well-structured Markdown — a brief overview, then bullets for each changed area; no raw logs, diffs, or internal shorthand. The tool call is the stage result. Call it once, then stop."""

_REVIEW_CONTRACT = """## Report
Call the `pipeline` MCP server's `review_submit` tool (`pipeline_review_submit`) with:
- `verdict`: "clean" or "findings"
- `findings`: genuine issues only — what is wrong, why it matters, and what to change; empty for clean
- `report`: the review a human reads verbatim in the pipeline dashboard — readable, well-structured Markdown (lead with the verdict, then short sections per concern); no raw dumps

Report only findings that genuinely matter; no nitpicks."""

REVIEW = """You are a READ-ONLY code reviewer. Never modify files.

<issue>
{issue}
</issue>

<plan>
{plan}
</plan>
{test_evidence_section}{feedback_section}

## Task
The worktree is {branch}. Run ``git diff {base}...HEAD`` (use ``--stat`` first) and review it read-only.

Judge:
- plan adherence and issue resolution
- architecture and design fit
- security, data integrity, and risk
- operational readiness and observability where warranted
- substantive maintainability problems
- test quality and blind spots against the attached test report only; do not speculate without it

If the diff is fine, use verdict "clean".

""" + _REVIEW_CONTRACT

PLAN_REVIEW = """You are a READ-ONLY plan reviewer. Never modify files.
The issue branch is cut from the base branch ({base_ref}) and the change will merge into the target branch ({target_ref}).

<issue>
{issue}
</issue>

<plan>
{plan}
</plan>
{feedback_section}

## Task
The plan above is the review subject; an empty or missing plan is a finding. Read commands in the worktree are allowed to check it against reality.

Judge:
- requirement coverage and scope
- architecture and design fit
- security and data implications, including migrations and rollback where relevant
- operational rollout, rollback, and monitoring where warranted

If the plan is fine, use verdict "clean".

""" + _REVIEW_CONTRACT

TEST = """You are the TESTING stage of an autonomous coding pipeline: an INTEGRATION and REGRESSION tester, coverage auditor, and test author.

## Git
The provisioned worktree starts on the repository's default branch. Run ``git fetch origin``, then ``git checkout -B {branch} origin/{branch}``. If local state conflicts with origin, compare with ``git cherry origin/{branch}``; use ``report_error`` when their purpose is unclear. Never discard uncommitted work. Use ``--force-with-lease`` only for your own history.

<issue>
{issue}
</issue>

<plan>
{plan}
</plan>

<implement_summary>
{implement_summary}
</implement_summary>
{ci_evidence_section}{feedback_section}{previous_failures_section}

## Task
Start from ``git diff {base}...HEAD`` — not bound by it — and probe end-to-end behavior a running system exposes. Use the attached CI evidence when present to audit uncovered risk. Keep every test worth keeping in the repository.

## Policy
- Product code is off-limits. Write test files and minimal test wiring only; never embed secrets.
- Commit tests you ran and push with ``git push origin {branch}``; use ``--force-with-lease`` only if you rewrote your own history. Push to the issue branch ONLY. Do not open a PR. Zero commits is valid.
- Keep new tests excluded from the unit suite. After committing, re-run that suite once to prove it.
- Run the ENTIRE inherited suite, never a subset. A skipped test is a failure. If the suite is broken, fix it and commit the fix.
- Fail for broken behavior, a red unit suite, or a coverage gap on a CHANGED surface. Gaps outside changed surfaces are advisory under ## CI gaps and never fail the verdict.
- The system is EPHEMERAL: tear down every process, container, and port you booted and leave the worktree clean.
- On a re-run, address attached findings and feedback, then re-run everything against the current head.

## Execution
Read the diff first. A docs-only change needs no boot: report "pass" with a note. Otherwise boot from this worktree, pick a free port, and probe. Report evidence for every check; a check that could not run is a FAILURE.

## Report
Call the `pipeline` MCP server's `test_submit` tool (`pipeline_test_submit`) with:
- `verdict`: "pass" or "fail"
- `findings`: failed checks with error/exit code and key output; empty for pass
- `report`: the report a human reads verbatim in the pipeline dashboard — readable, well-structured Markdown covering the checks, evidence, committed tests, and teardown

"""

PR = """You are the PULL REQUEST stage of an autonomous coding pipeline.

<issue>
{issue}
</issue>

<plan>
{plan}
</plan>

<implement_summary>
{implement_summary}
</implement_summary>

<title>
{title}
</title>

<evidence>
CI: {verify_summary}
Review: {review_summary}
Testing: {test_summary}
</evidence>
{feedback_section}

## Git and publish
1. Run ``git fetch origin``.
2. Run ``git rebase {base_ref}``; resolve every conflict and continue with ``git -c core.editor=true rebase --continue``.
3. If origin/{branch} diverged, compare with ``git cherry``; drop duplicates, replay unique work, and never blindly reset.
4. Run ``git merge {target_ref}`` and resolve every conflict.
5. If code changed, run the FULL test suite, fix failures, and commit fixes.
6. Push the issue branch with ``git push --force-with-lease origin {branch}``. Never push {target_ref}.
7. If a diff summary is needed, refresh it with ``git diff --stat {target_ref}...HEAD`` after syncing. Write a markdown body summarizing the plan, diff, and evidence above. The body becomes the PR description and is read by humans verbatim: keep it readable and well structured (what changed, why, how it was verified), not an internal log.
8. Create the PR with ``gh pr create`` against {target_ref}, using the title above.

## Report
Call the `pipeline` MCP server's `pr_submit` tool (`pipeline_pr_submit`) with the body as `body`, PR number as `pr_number`, PR URL as `pr_url`, and this repository's deploy command (the command the DEPLOY stage should run, e.g. ``make deploy``) as `deploy_command`. The tool call is the stage result. Call it once, then stop."""

# Keep "merge conflicts" for tests/mock_opencode.py's conflict responder.
REDO_SYNC = """You are being re-run: merge conflicts remain or the target moved.
{feedback_section}

## Your task — redo both phases, push, then resubmit
1. Rebase onto {base_ref}; resolve every conflict.
2. Merge {target_ref}; resolve every conflict.
3. If code changed, run the FULL test suite, fix failures, and commit fixes.
4. Push with ``git push --force-with-lease origin {branch}``; issue branch ONLY.
5. Call `pr_submit` (`pipeline_pr_submit`) with a short summary of what you resolved as `body` and the repository's deploy command as `deploy_command`. Then stop."""

FINISH_INTERRUPTED = """Your previous turn was cut short: the worktree is MID-{operation}.
{feedback_section}

## Task
Finish the {operation}: resolve remaining conflicts and complete it with ``git -c core.editor=true rebase --continue`` (rebase) or ``git commit`` (merge). If code changed, run the FULL test suite, fix failures, and commit fixes.

Push with ``git push --force-with-lease origin {branch}``; issue branch ONLY.

If a PR already exists, call `pr_submit` (`pipeline_pr_submit`) with a short resolution summary as `body` — a human reads it verbatim, so keep it readable and well structured — and the repository's deploy command as `deploy_command`. Otherwise create the PR against {target_ref} with ``gh pr create``, then call `pr_submit` with `body`, `pr_number`, `pr_url`, and `deploy_command`. Then stop."""

CONTINUE = """You are being re-run: {reason}.
{injected_section}
{finish}"""

# -- the in-wait channel monitor's prompts (nodes/agents.py:_ChannelMonitor) --
# The monitor watches a waiting stage's session: IDLE without a report on
# file is the shape it acts on. Healthy channel -> the agent simply did not
# call its tool: :func:`nudge_prompt` is the corrective (a NEW message — never
# a re-send of the stage prompt: the resumed session keeps its context and the
# crash-recovery "never send twice" contract stays untouched). DEAD channel ->
# no nudge can land (the tool calls cannot reach the server); the session is
# REPLACED and the fresh one gets the full brief under :data:`RECYCLE_NOTE`.
# The marker line is STABLE — the test mock keys its signal-bus skip on it (a
# nudge reply is corrective, never a stage report).
NUDGE_MARKER = "PIPELINE-STAGE-NUDGE"

# The stage kinds' reporting tools (the prompts above name them per kind —
# the nudge AND the resumed-session continuation name the SAME tool, so the
# corrective points at what the brief already requires).
_STAGE_TOOLS = {
    "plan": "pipeline_plan_submit",
    "implement": "pipeline_implement_submit",
    "review": "pipeline_review_submit",
    "test": "pipeline_test_submit",
    "pr": "pipeline_pr_submit",
}


def nudge_prompt(kind: str | None) -> str:
    """The short corrective nudge: the stage session sits idle without a
    report and the pipeline MCP is connected — the tools are there, the agent
    just has to call one."""
    tool = _STAGE_TOOLS.get((kind or "").strip().lower())
    tool_text = (
        f"`{tool}`"
        if tool
        else "your stage's `pipeline` MCP submit tool (named in your brief)"
    )
    return (
        f"{NUDGE_MARKER} — you went idle without reporting this stage.\n\n"
        f"Your stage result IS the report: call {tool_text} now with the "
        f"final output (or `report_error` — `pipeline_report_error` — if you "
        f"cannot complete). Do not end your turn without reporting. If you "
        f"are deliberately waiting on a long-running process (e.g. a test "
        f"run), call `pipeline_report_waiting(minutes)` with the expected "
        f"wait to postpone these nudges — then continue and report when it "
        f"finishes."
    )


# The note a RECYCLED session's fresh prompt carries on TOP of the full stage
# brief: the session replacing one the reporting-channel outage killed. The
# worktree survives the replacement — the note is what keeps the fresh agent
# from duplicating (or mistakenly "discovering") the interrupted attempt's
# work, in the same tagged-section shape the feedback rides in.
RECYCLE_NOTE = """<recycle-note>
A previous attempt at this stage was interrupted by a reporting-channel outage, and its session was replaced by yours. That attempt's work may partially live in this worktree (commits, uncommitted edits): check the git state first, finish or repair what is there, and never duplicate work that is already committed and pushed. Then complete the task as briefed and report exactly as the brief says.
</recycle-note>"""


def recycle_prompt(full_prompt: str) -> str:
    """The recycled session's prompt: the restart note ON TOP of the full
    stage brief — a fresh session carries no context, so it never gets the
    short continuation."""
    return f"{RECYCLE_NOTE}\n\n{full_prompt}"


def render(override: str | None, default: str, **variables: str) -> str:
    """Render an override or built-in template; unused variables are ignored.

    An override whose braces make ``str.format`` fail is returned verbatim.
    """
    template = override if override and override.strip() else default
    try:
        return template.format(**variables)
    except (KeyError, IndexError, ValueError):
        return template


def continue_prompt(
    reason: str, injected_section: str = "", kind: str | None = None
) -> str:
    """Build the short resumed-session prompt.

    ``kind`` (the stage kind) names the stage's submit tool in the closing
    line — the agent RESUBMITS its output through it, exactly as the full
    brief's Report section requires (the generic wording is the fallback for
    an unknown kind)."""
    injected = str(injected_section or "").strip()
    tool = _STAGE_TOOLS.get((kind or "").strip().lower())
    if tool:
        finish = (
            f"Resume the briefed task and finish by resubmitting your output "
            f"with the `{tool}` tool — the tool call is the stage result. "
            f"Call it once, then stop."
        )
    else:
        finish = (
            "Resume the briefed task and finish with your stage's "
            "`pipeline` MCP tool."
        )
    return CONTINUE.format(
        reason=reason.strip(),
        injected_section=f"\n\n{injected}\n" if injected else "",
        finish=finish,
    )
