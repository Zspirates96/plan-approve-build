"""Static pins for the thread page's "decision executing" contract (issue #14).

The reported glitch: after a human decision (e.g. Restart pipeline after an
escalation) the dashboard records it and says it will be executed — correct —
but when the dispatcher CONSUMES the decision item, the receipt dies with it
and the escalation card re-renders UNDECIDED ("Escalated — your call"), while
the poller freezes on the stale interrupt: the resumed run's first
post-decision checkpoint (LangGraph commits a node's updates when the node
RETURNS; a restart's in-place workspace reset is several shell round-trips —
the window is WIDE) never shows without a manual page reload.

The contract these pins keep (the live suite —
``tests/live/test_decision_executing_display.py`` — proves the rendered
behavior against a booted stack):

1. The thread page's decision-point banner effect classifies a
   decision-point shape into three states: EXECUTING (a decision-point
   interrupt WITH an active run — the runs endpoint is the discriminator,
   classified from server truth so every entry path lands here: queued
   consumption after the item is gone, the edit-issue immediate restart, a
   second tab), REGISTERED (the queue item carries a parsable resume
   payload), UNDECIDED (the card asks for a decision). EXECUTING takes
   precedence over the registered receipt (an item that briefly outlives a
   successful dispatch is stale pending deletion); a pruned item WITHOUT a
   run falls back to the undecided card (the worker's contract: the page
   re-renders the CURRENT card for a fresh decision), with a bounded runs
   re-check first (a run row can lag the dispatch by milliseconds).
2. The poller stays alive through the executing window
   (``decisionExecutingRef``) so the page flips itself the moment the
   post-decision checkpoint lands — no manual reload.
3. The cards and the banner render the NEUTRAL executing treatment while
   the decision executes (check icon, no danger/warning palette, the action
   named) and HIDE their controls (a decision written during the window
   could be pruned by the dispatcher — 409/status guard — and lost without
   a trace). The screen-reader live region announces the executing state.
4. ``decide()`` refuses a NEW decision while the thread's run is active
   (defense in depth at the one place every decision passes through),
   before the model override and the queue write.

This pin catches drift when the live gate is closed (the same pattern as
``test_dashboard_escalation_card_source.py``).
"""

from __future__ import annotations

from pathlib import Path

_DASHBOARD = Path(__file__).resolve().parents[1] / "dashboard"
_THREAD_PAGE = _DASHBOARD / "app" / "issues" / "[id]" / "page.tsx"
_ESCALATION_CARD = _DASHBOARD / "components" / "escalation-card.tsx"
_GATE_CARD = _DASHBOARD / "components" / "gate-card.tsx"
_DECISION_REGISTERED = _DASHBOARD / "components" / "decision-registered.tsx"


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _decide_src(page_src: str) -> str:
    """decide()'s own source (up to the next top-level function)."""
    body = page_src.split("async function decide(", 1)[1]
    return body.split("async function closeIssueDirectly(", 1)[0]


def _banner_effect_src(page_src: str) -> str:
    """The decision-point banner effect's own source (the one keyed on
    [state, threadId] that reads the queue + meta items)."""
    body = page_src.split('const st = state?.values?.status ?? "";', 1)[1]
    return body.split("}, [state, threadId]);", 1)[0]


def _poller_src(page_src: str) -> str:
    body = page_src.split("pollRef.current = setInterval", 1)[1]
    return body.split("}, 2_000);", 1)[0]


def test_executing_phase_classification_in_the_banner_effect() -> None:
    page = _read(_THREAD_PAGE)
    effect = _banner_effect_src(page)
    # The runs-endpoint discriminator (the same shape the dequeue
    # race-check / stranded check use): an active run + a decision-point
    # interrupt IS the executing window.
    assert "if (await threadHasActiveRun(threadId)) {" in effect
    # EXECUTING takes precedence over the registered receipt: the runs
    # check comes BEFORE the registered-decision commit ...
    assert effect.index("if (await threadHasActiveRun(threadId)) {") < effect.index(
        "setDecisionQueued(decision && spot ? { ...spot, decision } : null);"
    )
    # ... and the executing branch commits its state + poller ref (through
    # the shared enterExecuting helper — see the receipt-clearing pin).
    assert "enterExecuting(decision?.action ?? remembered);" in effect
    assert "decisionExecutingRef.current = true;" in effect
    # The action naming: the item's payload while it lingers, else the
    # last action seen for THIS thread (the dispatcher deletes the item
    # the moment the run is created).
    assert "registeredDecisionRef.current = {" in effect
    assert "? registeredDecisionRef.current.action" in effect
    # The undecided fallback keeps the registered receipt's semantics: a
    # parsable resume payload is the receipt; anything else falls back.
    assert "queuedDecisionFromResume(" in effect
    assert "decisionQueuedRef.current = !!decision && spot !== null;" in effect
    # The bounded re-check before flipping back: a run row can lag the
    # dispatch by milliseconds — re-read the runs once after a short beat
    # before showing the undecided card.
    assert "await new Promise((r) => setTimeout(r, 600));" in effect
    assert effect.count("if (await threadHasActiveRun(threadId)) {") >= 2
    # The helper itself: any running/pending run is active; a failed read
    # degrades to false (the receipt + the worker's guards remain the
    # backstop). Module-level (a pure function of the thread id) so the
    # effect's dep array stays [state, threadId].
    assert (
        "async function threadHasActiveRun(threadId: string): Promise<boolean> {" in page
    )
    helper = page.split("async function threadHasActiveRun", 1)[1].split(
        "interface StageModelSource", 1
    )[0]
    assert 'r.status === "running" || r.status === "pending"' in helper


def test_every_decision_call_site_passes_the_executing_prop() -> None:
    """The issue's named surface is the ESCALATION card. A call-site that
    passes queuedDecision but NOT decisionExecuting renders the stale
    REGISTERED treatment during the window (heading 'Escalation decision
    registered', the receipt note, ALL controls visible) while the banner
    says 'Decision executing' — the reported regression (the card
    re-arming after the decision) still present in the exact flow the issue
    names. The page-wide ``decisionExecuting={decisionExecuting}`` string
    is satisfied by a SINGLE wiring alone, so the wiring is pinned at EVERY
    call-site (the same per-tag pattern as the escalation card's thread key
    in test_dashboard_escalation_card_source.py)."""
    page = _read(_THREAD_PAGE)
    esc_tag = page.split("<EscalationCard", 1)[1].split("sourceKind=", 1)[0]
    assert "decisionExecuting={decisionExecuting}" in esc_tag, (
        "the EscalationCard call-site lost decisionExecuting — the card "
        "would render the stale registered treatment during the executing "
        "window (the reported regression)"
    )
    gate_tag = page.split("<GateCard", 1)[1].split("mergeOnApprove=", 1)[0]
    assert "decisionExecuting={decisionExecuting}" in gate_tag, (
        "the GateCard call-site lost decisionExecuting"
    )
    indicator_tag = page.split("<StageIndicator", 1)[1].split("onStopQueue=", 1)[0]
    assert "decisionExecuting={decisionExecuting}" in indicator_tag, (
        "the StageIndicator call-site lost decisionExecuting"
    )


def test_executing_phase_clears_the_registered_receipt() -> None:
    """Entering the executing phase clears the registered receipt (BOTH
    executing branches go through the shared helper). The node panels'
    decision label checks decisionQueued FIRST, so a receipt riding the
    window renders 'decision registered: <action>' while the banner says
    'Decision executing' — EXECUTING takes precedence over the registered
    receipt; the panels must not contradict it."""
    page = _read(_THREAD_PAGE)
    effect = _banner_effect_src(page)
    helper = effect.split("const enterExecuting = (action: string | null) => {", 1)[
        1
    ].split("};", 1)[0]
    assert "setDecisionQueued(null);" in helper
    assert "decisionQueuedRef.current = false;" in helper
    assert "setDecisionExecuting({ action });" in helper
    assert "decisionExecutingRef.current = true;" in helper
    # Both executing branches (the direct runs-check AND the bounded
    # re-check) enter the phase through the helper.
    assert effect.count("enterExecuting(") >= 2
    assert "enterExecuting(decision?.action ?? remembered);" in effect
    assert "enterExecuting(registeredDecisionRef.current?.action ?? null);" in effect


def test_thread_switch_guards_reset_the_executing_state() -> None:
    page = _read(_THREAD_PAGE)
    effect = _banner_effect_src(page)
    # The guard's early return (stale state from a thread switch / a status
    # without a banner) resets BOTH the state and the poller ref; the
    # queued/draft branches and the end-of-effect fallthrough stop it via
    # the shared helper; the catch-all clear() resets it too.
    assert effect.count("setDecisionExecuting(null);") >= 3
    assert effect.count("decisionExecutingRef.current = false;") >= 3
    assert "const stopExecuting = () => {" in effect
    assert effect.count("stopExecuting();") >= 3
    # The executing state is keyed on the thread it belongs to (a thread
    # switch re-keys, never rides).
    assert "const [decisionExecuting, setDecisionExecuting] = useState<{" in page
    assert "const decisionExecutingRef = useRef(false);" in page


def test_poller_stays_alive_through_the_executing_window() -> None:
    page = _read(_THREAD_PAGE)
    poller = _poller_src(page)
    # The refresh condition includes the executing ref — the stale
    # interrupt would otherwise freeze the poller until a manual reload.
    assert "decisionExecutingRef.current ||" in poller
    # The registered ref stays too (the window BEFORE consumption).
    assert "decisionQueuedRef.current ||" in poller


def test_cards_hide_their_controls_while_the_decision_executes() -> None:
    for path in (_ESCALATION_CARD, _GATE_CARD):
        src = _read(path)
        # The prop + the executing flag.
        assert "decisionExecuting?: { action: string | null } | null;" in src
        assert "const executing = decisionExecuting !== null;" in src
        # The neutral treatment (the registered-decision surface).
        assert "queuedDecision || executing ?" in src
        # The executing note renders in the executing branch, and the
        # controls (everything after the heading) are wrapped in the
        # NON-executing branch: the fragment opens after the note and
        # closes after the last control — a decision written during the
        # window could be pruned by the dispatcher (409/status guard) and
        # lost without a trace.
        wrapper = src.index("{executing ? (")
        note_at = src.index("<DecisionExecutingNote", wrapper)
        fragment_open = src.index("<>", note_at)
        controls = src.index('decide("reject")' if path == _GATE_CARD else 'decide("restart")')
        fragment_close = src.index("</>", controls)
        assert wrapper < note_at < fragment_open < controls < fragment_close, (
            f"{path.name}: the decision controls must render only in the "
            "non-executing branch"
        )
        # The undecided treatment stays for a fresh decision.
        if path == _ESCALATION_CARD:
            assert '"Escalated — your call"' in src


def test_banner_and_live_region_announce_the_executing_decision() -> None:
    page = _read(_THREAD_PAGE)
    # StageIndicator carries the prop + the type.
    assert "decisionExecuting: { action: string | null } | null;" in page
    assert "decisionExecuting={decisionExecuting}" in page
    indicator = page.split("function StageIndicator(", 1)[1]
    # The executing banner branch comes FIRST inside the interrupt
    # treatment (it takes precedence over the registered receipt)...
    interrupt_branch = indicator.split("if (interrupts.length > 0)", 1)[1]
    assert 'if (decisionExecuting) {' in interrupt_branch
    assert interrupt_branch.index("if (decisionExecuting) {") < interrupt_branch.index(
        "if (decisionQueued) {"
    )
    # ... renders the NEUTRAL surface with the action named and NO controls
    # (no stop/resume toggle, no Open gate, no stop button).
    banner = interrupt_branch.split("if (decisionExecuting) {", 1)[1].split(
        "if (decisionQueued) {", 1
    )[0]
    assert "Decision executing" in banner
    assert "decisionActionLabel(decisionExecuting.action)" in banner
    assert "<button" not in banner
    assert "border-border" in banner and "bg-card" in banner
    # The screen-reader live region announces the executing state.
    live = page.split('aria-live="polite"', 1)[1].split("</p>", 1)[0]
    assert "Decision executing" in live


def test_decide_refuses_while_a_run_is_active() -> None:
    page = _read(_THREAD_PAGE)
    decide = _decide_src(page)
    # The guidance constant names the protocol.
    assert "The pipeline is resuming with your registered decision" in page
    # The fresh runs read sits in decide()'s pre-flight path — BEFORE the
    # model override and the queue write (a refusal rewrites nothing) and
    # on the pre-flight rejection path (status 0 -> the error is set AFTER
    # the finally's refresh — never silently swallowed).
    refusal = decide.find("if (!rejection && (await threadHasActiveRun(threadId))) {")
    assert refusal != -1, "decide() lost its active-run refusal"
    model = decide.find("await applyModelToPin(model);")
    put = decide.find("await storePut(QUEUE_NS, threadId, {")
    assert refusal < model < put
    assert "rejection = { status: 0, body: DECISION_EXECUTING_GUIDANCE };" in decide
    # The pause-first gate (issue #46) stays ahead of it — both refusals
    # are fresh reads at the top of the try.
    assert decide.find("decisionChange = await decisionIsRegistered();") < refusal


def test_executing_note_lives_with_the_registered_receipt() -> None:
    src = _read(_DECISION_REGISTERED)
    # One module, two siblings: the registered receipt (waits for a slot)
    # and the executing note (being consumed) — the same neutral surface.
    assert "export function DecisionRegisteredNote(" in src
    assert "export function DecisionExecutingNote({ action }: { action: string | null }) {" in src
    assert 'data-decision-executing="true"' in src
    assert "Decision executing" in src
    assert "decisionActionLabel" in src