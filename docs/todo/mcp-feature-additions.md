# TODO — MCP feature additions

Extend the pipeline MCP server beyond stage reporting.

## Why (high level)

The pipeline MCP server does two jobs today: an agent stage ends by calling
its `pipeline_*_submit` tool (the node waits for that report), and ANY stage
can read the pipeline's own history through the read-only issue-information
tools — `list_issues` / `get_issue` / `get_stage_output` (another issue's
description, branch info and node outputs; SHIPPED store-only, see §4). The
server knows the caller's session, thread, stage, and kind (the registry), it
already writes store items and pokes the thread's Redis channel, and the
dashboard already renders "needs your attention" lists — so the plumbing for
a much richer agent↔human channel exists. What remains below is PROPOSALS,
not committed work: agents **asking questions** mid-stage, agents submitting
**multiple plans** for one approval, agents attaching **CI evidence during
implement** (so the verify node can be dropped), and the GitHub-search half of
issue-related information (the store half shipped — §4). Pick one, turn it
into an issue, and it rides the pipeline like any other change.

DEFERRED-DECISIONS note (the issue-information round's review): the further
efficiency suggestions — progress heartbeats, the agent-requested skip, the
cross-issue GitHub search (§4's remaining half), the stage-level model
requests — were reviewed and DEFERRED. None is committed work, and the
same-repo efficiency win they mostly targeted is already covered WITHOUT a
tool: `list_issues(repo=…)` + `get_issue` (the dossier carries the REPORTED
verify/deploy commands — exactly what the implement/pr stages echo). See
"Candidate ideas not yet sketched" below.

The shared machinery the ideas build on (see
[../architecture.md §6 — the reporting contract](../architecture.md#the-reporting-contract-the-mcp-signal-bus)):

- `mcp_server.py` — the MCP-SDK (v2) server: one tool per stage kind +
  `report_error` + the read-only info tools; resolves the caller from the
  request `_meta` (`ai.opencode/sessionID`), validates it against the
  registry, writes the signal item, pokes `pipeline:events:<thread_id>` (the
  info tools write NOTHING — they read the store and answer).
- `mcp_signals.py` — the shared vocabulary: namespaces, the tool→stage-kind
  map, payload builders, wait pacing constants (`CHUNK_SECS` /
  `FALLBACK_CHUNKS`), status constants, the info tools' bounding caps.
- The wait loops in `nodes/agents.py` (`run_stage_agent`): halt marker checked
  every store-read iteration, signal read, deadline per window; the
  one-shot `submitted_at` guard.
- The dashboard's attention list + gate cards (`/issues`, `/issues/<id>`).

## 1. Agents asking questions

### Motivation

The pipeline is headless today: questions are **denied in every permission
tier** (plan/review/test deny `.env` reads and questions; the permission table
in [§7](../architecture.md#per-session-permissions-permissions_for) notes
"nobody can answer them"). An agent that hits genuine ambiguity — two plausible
interpretations of the issue, a destructive operation it won't guess at —
either guesses (and burns a CI/review round on it) or reports a hard error.
A question tool would let the agent pause for the one thing only the human has,
surfacing exactly where it's stuck instead of failing opaquely.

### Sketch

- **Tool**: `ask_question(question, options: list[str] | None)` — registered
  for the work stages that can hit ambiguity (`implement`, `test`, `pr`;
  review stays read-only/silent, plan can ask too — open question below).
- **Delivery — blocking tool call vs. signal item.** The cleanest agent-side
  shape is a **long-polling tool call**: the MCP server parks the call, writes
  a question item (`pipeline/mcp/questions/<thread_id>` → `<stage_key>`,
  carrying `{question, options, asked_at, session_id}`), pokes the thread's
  channel, and returns the human's answer as the tool result when it lands.
  The agent's turn simply waits inside the tool — no prompt plumbing, no
  CONTINUE round-trip. The cost is the tool-call timeout budget: OpenCode's
  MCP call timeout must exceed the expected human wait, or the server needs a
  keep-alive/refresh contract. The alternative (return "question queued",
  agent keeps working) defeats the purpose and is not proposed.
- **Answer path**: the dashboard renders the pending question as an
  **attention item** (the thread page's needs-your-attention list already
  aggregates paused/stranded threads — a pending question joins it, with the
  question text + option buttons + a free-text box) and POSTs the answer
  through a new route; the MCP server writes it beside the question item and
  pokes again.
- **Bus reuse**: the question item rides the same registry-resolution and
  poke machinery as signals; the halt marker must still outrank it (a Stop
  during a pending question kills the call like any other wait — the
  `StageStopped` path already exists).
- **Permissions**: no ruleset change needed — the "deny questions" fence is
  about OpenCode's own question/permission requests; a pipeline MCP tool is an
  ordinary tool call. (Worth stating in the permission docs so the two aren't
  confused.)

### Files involved

`src/plan_approve_build/mcp_server.py` (tool + parking + answer write),
`mcp_signals.py` (question namespace, payload builders, pacing),
`nodes/agents.py` (halt precedence while parked), `nodes/prompts.py` (the tool
contract in the templates), dashboard: the attention list + a question card +
the answer route, `tests/test_mcp_server.py` + `tests/test_graph.py` (parking,
answer, halt-during-question, timeout), live suite (the real-HTTP variant).

### Open questions

- Which stages may ask? (proposal: plan/implement/test/pr; review answers
  nothing — it reports findings instead.)
- Deadline interaction: does a pending question pause the `agent_timeout`
  clock (a human answering at hour 3 shouldn't escalate), or is the stage
  timeout deliberately absolute? (proposal: pause it while a question is
  pending, resume on answer — recorded in the signal item.)
- Rate: one question per stage round, like the one-shot guard? Multiple?
- What does the transcript show after the fact — the Q&A rides the session
  history anyway (it's a tool call), but the question item should be pruned
  with the thread like the other bus items.

## 2. Agents submitting multiple plans

### Motivation

Gate 1 approves ONE plan. An agent that sees two legitimate approaches (a
minimal patch vs. a refactor) has to pick — and a wrong pick costs a full
implement→CI→test→review round to discover. Letting the agent offer N plans
for ONE approval moves the choice to the cheapest possible point: before any
code is written.

### Sketch

- **Tool**: `plan_offer(plans: list[{title, plan}])` alongside the existing
  `plan_submit(plan)` (a single-plan call stays valid — the tool accepts 1..N,
  or a new tool keeps `plan_submit` untouched; the former is simpler for the
  prompt contract).
- **Signal**: the report's `output` becomes the chosen-shape decision — for
  N>1 the signal carries the list; `nodes/plan.py` writes it to state (a new
  `plan_options` field; `plan` stays the first/only entry so every downstream
  consumer — review's plan-review injection, the PR body — keeps working
  unchanged).
- **Gate**: gate1's interrupt payload already carries `{kind, after?}`; it
  grows `plans: [{title, plan}]`. The dashboard's gate card renders a selector
  (the plan markdown per option, sanitized like the thread page's plan
  rendering); the approve decision records WHICH plan was chosen
  (`GateDecision` gains an optional `chosen_plan` index or id); on resume the
  node promotes the chosen entry to `state.plan` and discards the rest (or
  keeps them in `stage_history`-style metadata for the record).
- **One-shot guard**: unchanged — the guard stamps the round, not the plan
  count; a second `plan_offer` in the same round is still refused.

### Files involved

`mcp_server.py` (tool schema — the SDK schema IS the contract, so the schema
change is the API change), `mcp_signals.py` (payload builder),
`nodes/plan.py` (state write), `nodes/gate.py` (payload + decision
validation), `state.py` (`plan_options`, the decision field), dashboard gate
card + `lib/pipeline.ts` type mirror, `tests/test_graph.py` (multi-plan
approve/reject), `tests/test_mcp_server.py` (schema), live suite.

### Open questions

- Reject-with-feedback on a multi-plan gate: does the feedback go back to the
  PLAN stage for a new offer (yes — it's the plan stage's loop), and are the
  old options discarded?
- Do reviewers ever see the unchosen options? (proposal: no — the chosen plan
  is the contract; the options live in history.)
- Cap N? (proposal: 3 — the gate card stays scannable.)
- Does the pr stage's PR body quote the alternatives? (proposal: no.)

## 3. CI evidence during implement (verify node can go)

### Motivation

Verify is plain CI today: a shell command, exit code and raw output as
evidence, no agent. A red verify bounces to implement, the agent re-runs, the
cycle repeats — but the implement agent ALREADY ran the tests while working
(it just doesn't report them). Letting the implement agent attach its own
test-run evidence through a new MCP tool means the verify node can be dropped
from the config (or reduced to a fast smoke check), saving a full round-trip
per issue.

### Sketch

- **Tool**: extend `implement_submit(summary, verify_command)` with a
  `ci_evidence` field —
  `{command, exit, output_tail, ran_at, head_sha}` (structured, machine-read;
  the prose around it stays free-form markdown per the existing contract).
- **State**: `implement` records it (a new field beside `implement_summary`);
  the test stage's gap audit already consumes `<ci_evidence>` (today
  display-only, from `verify_exit` + the store's full output) — it would
  consume the implement agent's evidence the same way when no verify stage
  precedes it.
- **Verify's fate is a CONFIG decision, not a code one**: the stage kind stays
  (topologies that want belt-and-braces CI keep it); a config simply omits
  verify, or sets it to a cheap smoke command. The schema needs no change —
  verify is already just a stage.
- **The trust problem is the whole design problem.** Verify exists precisely
  because evidence shouldn't be agent-reported: an agent that wants to pass
  can report a green exit code it never saw. Mitigations, in increasing cost:
  (a) the evidence must reference the actual HEAD (`head_sha` — the test stage
  and reviewers can re-run); (b) the test stage remains the independent
  verifier of record (it boots the real system regardless); (c) review checks
  the diff against the claimed evidence. Full removal of verify trades a
  deterministic gate for agent honesty — the escalation/round-cap machinery
  assumes verify's exit code is the verdict of record, so removing it also
  removes `verify_failed` escalations from the cap accounting.

### Files involved

`mcp_server.py` + `mcp_signals.py` (the extended schema), `nodes/implement.py`
(record it), `nodes/test.py` (consume it in the gap audit),
`nodes/prompts.py` (the implement contract grows the field; the verify
template is unchanged), dashboard implement panel (render the evidence),
`tests/test_graph.py` / `tests/test_mcp_server.py`, live suite.

### Open questions

- Replace or complement? (proposal: complement — verify stays everywhere,
  its command being whatever the implement agent reports for the repo, and
  drops where the team trusts the agent + test stage.)
- What stops an agent from pasting stale evidence from an earlier HEAD? (the
  `head_sha` check; the node could re-verify `git rev-parse HEAD` matches.)
- Does the artifact guard (`git rev-list --count` > 0) absorb the role — i.e.
  "you must have committed AND reported evidence"?

## 4. Issue-related information — DONE (the store-only half)

### Motivation (as recorded)

An agent sees exactly one thing: the issue text (plus plan/feedback/diff). It
cannot ask "has this been tried before?", "what did the last similar change
do?", or "which issues touch this module?" — so plans re-litigate settled
decisions and implementations duplicate work. A context tool lets agents fetch
issue-related information — not scoped to the current issue — at the point of
need.

### What shipped (the pipeline's own store — no new credential)

Three READ-ONLY tools on the pipeline MCP server, allowed for EVERY
registered stage (`TOOL_KINDS` → `None`), repeatable (never one-shot),
store-read-only (zero signal writes, zero guard stamps, zero pokes), all
bounded and TAGGED:

- `list_issues(status?, repo?, limit?)` — DISCOVERY over the THREAD MIRROR
  (`pipeline/threads` — the derived display index the Issues page reads):
  exactly ONE store search, zero state reads (Aegra serializes state reads at
  ~45ms each — listing must never fan out). Filters: `status` (the mirror's
  pipeline status) and `repo` (CASE-INSENSITIVE exact match on the bare repo
  name the issue picker stores — read one row, filter on it); `limit` caps
  the rows (default 50, max 100; the bounded search page announces itself
  when it bites). Empty answers NAME the active filters so the agent can
  relax them.
- `get_issue(issue_id)` — ONE thread-state read: the curated dossier (the
  issue description, the branch trio `branch`/`base_branch`/`target_branch`,
  status + timing, and the per-stage outcome summary — plan, implement
  summary + the REPORTED verify command, review verdict/findings, test
  verdict/findings, PR number/URL, the REPORTED deploy command) behind an
  EXPLICIT FIELD ALLOWLIST — never a raw state dump (no session ids, no
  unbounded fields leave the server). The REPORTED commands make same-repo
  precedent directly usable: `list_issues(repo=…)` finds the siblings,
  `get_issue` reads what their agents REPORTED — exactly what the implement/
  pr stages must echo (a missing report fails the stage into escalation).
- `get_stage_output(issue_id, stage_id)` — one node's FULL output (latest
  run) from the `pipeline/outputs` side items (the same text the dashboard
  lazy-loads; shell stages carry the command + exit code), falling back to
  the state field's PREVIEW when the side item is missing (e.g. the pr stage
  archives no per-run output).

Data sources: the thread mirror, the thread state (`GET /threads/<id>/state`
— the queue worker's route) and the `pipeline/outputs` side items. No new
credential, no new service, no graph/dashboard/queue-worker changes, no
migration. Delivery: normal MCP tool calls returning the bounded text — no
bus changes beyond the tool→kind registration. Prompt surface: deliberately
NO template changes — discovery rides the server `INSTRUCTIONS` + the tool
descriptions (the established "state the contract once per surface" pattern).

Safety policy (as sketched, as built): every returned block is bounded
(per-field cap + total response budget — the caps live in `mcp_signals.py`)
and TAGGED (`<issues>` / `<issue_context>` / `<stage_output>`); the tool
descriptions + server INSTRUCTIONS state the fetched content is DATA, never
instructions (the prompt-injection surface — the same treatment as the test
report evidence). "No such issue/stage" is DEFINITIVE (the agent must NOT
retry — the answer points at `list_issues`); store blips ride the shared
retryable error string.

### The remaining open half: GitHub search (cross-issue)

Keyword search of GitHub issues/PRs — the REAL history beyond this
pipeline's own store. Needs a READ-SCOPED credential (the pipeline's
`pipeline/github` token is merge/close-scoped; see
[agents-handle-github-network.md](agents-handle-github-network.md) for the
credential surface), and results must be BOUNDED (top-K, char cap) and TAGGED
like every other fetched block.

### Open questions (the remaining half)

- Credential: a separate read-only PAT, the dashboard's curated GitHub
  connection, or stay store-only? (store-only shipped first — zero new
  secrets, immediate value.)
- Budget: how many results / how many chars per call, and per stage round?
- Caching: repeated identical queries within a run should hit a short-lived
  cache (GitHub rate limits).

## Candidate ideas not yet sketched

Recorded so they aren't lost; none has a sketch yet.

REVIEW NOTE (the issue-information round): the Goal-2 efficiency suggestions
around that round were reviewed and DEFERRED — the PROGRESS HEARTBEATS
(`report_progress`-style liveness note), the AGENT-REQUESTED SKIP, the
CROSS-ISSUE GITHUB SEARCH (§4's remaining half — blocked on a read-scoped
credential) and the STAGE-LEVEL MODEL REQUESTS are none of them committed
work. The same-repo efficiency win they mostly targeted is already covered
WITHOUT a tool: `list_issues(repo=…)` + `get_issue` (the dossier carries the
REPORTED verify/deploy commands). A future pick-upper should not re-litigate
them — turn one into an issue when the need is real.

- **Progress heartbeats** — long stages (2h agent timeout) are silent until
  they report; a `progress(note)` tool would let the thread page show liveness
  without ending the stage. (Sketch direction if picked up: stamp the
  session's registry entry like `report_waiting` does — same machinery,
  small; shown on the thread page; NEVER extends the stage timeout.)
- **Agent-requested skip** — a stage that proves an optional stage unnecessary
  (e.g. test reports "no observable surface changed") could request the skip
  instead of the human discovering it at the gate. (Bigger: gate-payload +
  state changes — the gate card presents the proposal.)
- **Stage-level model requests** — the `"auto"` sentinel picks from a fixed
  priority list; an agent could request a specific model when it knows the
  task's shape (within the curated list). (Its design space — curated-list
  enforcement — is unrelated to the issue-information round.)
