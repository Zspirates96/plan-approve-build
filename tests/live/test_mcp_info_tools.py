"""LIVE integration tests — the read-only issue-information tools over the
REAL protocol and the REAL store.

The unit suite (``tests/test_mcp_server.py``) drives ``_list_issues`` /
``_get_issue`` / ``_get_stage_output`` through a faked Aegra at the transport
level. These tests prove the SAME contracts on a RUNNING system: the REAL
pipeline MCP server (this checkout's ``build_app``) served over TCP, the REAL
MCP Streamable-HTTP protocol (the SDK client speaks JSON-RPC over HTTP
exactly like OpenCode does — the calling session's id rides the request
``_meta``), the Bearer middleware, and the REAL Aegra store (the mirror
search, the thread-state read and the output side items are the store's REAL
user-scoped items — the same routes the dashboard, the queue worker and the
nodes use).

What only this proves:

- the three tools survive the protocol layer: session resolution from
  ``_meta``, the tool handlers and the Bearer middleware feed the read core
  unchanged (the unit tests call the core helpers directly);
- the tools read the REAL writers' shapes: the mirror item comes from the
  REAL queue worker's reconcile pass (the same in-process pattern as
  ``test_thread_mirror_live.py``), the output side items carry the REAL node
  writer's shape (``test_shell_output_live.py`` pins it), and the dossier is
  rendered from a REAL thread state read through ``GET /threads/<id>/state``;
- the authorization contract holds under the real user scoping: an
  unregistered session is refused with the SUBMIT tools' exact strings (the
  registry lookup rides the real ``users/anonymous`` scoping);
- the read-only contract on the real store: repeated calls stamp no
  ``submitted_at``, write no signal, and leave the thread state byte-
  identical.

The module runs NO pipeline graph (no agent/shell stage), so the backend
stack needs no ``PAB_MCP_URL``/``MCP_AUTH_TOKEN`` — those backend env vars
matter for the RUN-ful live modules (provisioning injects the toolchain),
not for this one. Threads created here are deleted in teardown; the
registry, mirror, output and signal items are swept best-effort.

Boot the stack per ``tests/live/conftest.py`` (Postgres + the mock OpenCode
server + ``aegra serve``). The pipeline MCP server is NOT part of the boot
recipe — this module boots it itself once per module (uvicorn in a thread on
a free port, ``StoreClient`` pointed at the live stack's store) and tears it
down after the module. Each test still seeds and sweeps its own threads and
store items.
"""

from __future__ import annotations

import asyncio
import socket
import threading
import time

import httpx
import httpx2
import pytest
import uvicorn
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from plan_approve_build.mcp_server import StoreClient, build_app
from plan_approve_build.mcp_signals import SESSION_META_KEY
from plan_approve_build.queue_worker import QueueWorker
from tests.live.conftest import STACK_URL as STACK

REGISTRY_NS = ["pipeline", "mcp", "registry"]
SIGNALS_NS = ["pipeline", "mcp", "signals"]
THREADS_NS = ["pipeline", "threads"]
OUTPUTS_NS = ["pipeline", "outputs"]

# The Bearer token the test MCP server authenticates the client with (the
# production token comes from MCP_AUTH_TOKEN — this is test-only wiring).
TOKEN = "pab-it-info-mcp-token"


# -- helpers --------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _register(stack, session_id: str, thread_id: str, kind: str) -> None:
    """The registry entry ``_register_stage_session`` writes BEFORE the prompt
    is sent (same shape, same relative namespace — the API user-scopes it
    under the user, exactly where the MCP server resolves the caller)."""
    stack.store_put(REGISTRY_NS, session_id, {
        "session": session_id,
        "thread_id": str(thread_id),
        "user_id": "anonymous",
        "stage_id": kind,
        "stage_key": f"{kind}:0",
        "kind": kind,
        "role": kind,
        "run_id": "run-it",
        "at": "2026-01-01T00:00:00+00:00",
    })


def _registry_item(stack, session_id: str) -> dict | None:
    r = stack.client.get(
        f"{STACK}/store/items",
        params={"namespace": ".".join(REGISTRY_NS), "key": session_id},
    )
    if r.status_code == 404:
        return None
    assert r.status_code == 200, r.text
    return r.json().get("value")


def _seed_thread(stack, tid: str, values: dict) -> None:
    """A pipeline thread with its state seeded through the REAL state route
    (the new-issue flow / the thread-mirror suite's shape)."""
    r = stack.client.post(
        f"{STACK}/threads",
        json={
            "threadId": tid,
            "metadata": {"graph": "pipeline", "graph_id": "pipeline"},
            "ifExists": "raise",
        },
    )
    assert r.status_code < 300, f"thread create failed: {r.status_code} {r.text}"
    s = stack.client.post(f"{STACK}/threads/{tid}/state", json={"values": values})
    assert s.status_code < 300, f"state seed failed: {s.status_code} {s.text}"


def _seed_output(stack, tid: str, stage_id: str, output: str, *, command=None, exit_code=None) -> None:
    """A full-output side item in the REAL node writer's shape (the
    ``store_full_output`` body ``test_shell_output_live.py`` pins)."""
    stack.store_put([*OUTPUTS_NS, tid], stage_id, {
        "stage": stage_id,
        "command": command,
        "exit": exit_code,
        "output": output,
        "truncated": False,
        "chars": len(output),
    })


def _reconcile_mirrors() -> None:
    """The REAL queue worker's mirror pass against the REAL server — the
    mirror items the listing reads come from the real writer's code, never a
    hand-made shape (the same in-process pattern as
    ``test_thread_mirror_live.py``)."""

    async def _run() -> None:
        async with httpx.AsyncClient(base_url=STACK, timeout=60) as client:
            await QueueWorker(client, "anonymous")._reconcile_thread_mirrors()

    asyncio.run(_run())


def _delete_item(stack, namespace: list[str], key: str) -> None:
    """Best-effort sweep (the dashboard sweeps the same items on thread delete)."""
    try:
        stack.client.delete(
            f"{STACK}/store/items", json={"namespace": namespace, "key": key}
        )
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _drop_thread(stack, tid: str) -> None:
    """Clean slate (a previous failed run) + teardown: the thread, its mirror
    item, its output side items and its signal namespace."""
    try:
        stack.client.delete(f"{STACK}/threads/{tid}")
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass
    _delete_item(stack, THREADS_NS, tid)
    for item in stack.store_search([*OUTPUTS_NS, tid]):
        _delete_item(stack, [*OUTPUTS_NS, tid], item["key"])
    for item in stack.store_search([*SIGNALS_NS, tid]):
        _delete_item(stack, [*SIGNALS_NS, tid], item["key"])


def _sweep(stack) -> None:
    """Best-effort cleanup: this module's threads, sessions and registry
    items."""
    for tid in (TID_DONE, TID_RUNNING):
        _drop_thread(stack, tid)
    for sid in (SID_IMPLEMENT, SID_TEST, SID_STRANGER):
        _delete_item(stack, REGISTRY_NS, sid)


@pytest.fixture(scope="module", autouse=True)
def _hermetic_store(_client: httpx.Client):
    """A clean slate for the GLOBAL mirror the listing counts.

    ``list_issues`` reads the derived mirror of EVERY pipeline thread/draft —
    leftovers from earlier live modules (a leaked draft, a gate-paused
    thread: every module's teardown is best-effort, and a failed run's
    cleanup never runs) would pollute the "N issues match" counts and the
    row ordering. Sweep BEFORE the module's tests — the isolation rule
    ``test_queue_live``/``test_issue_stop_edit`` apply per test; the counting
    module needs it once, module-wide. A raw thread delete does NOT sweep
    the derived mirror items (the dashboard's delete flow does) — both go."""
    r = _client.post(
        f"{STACK}/threads/search",
        json={"metadata": {"graph": "pipeline"}, "limit": 1000},
    )
    assert r.status_code < 300, f"thread search failed: {r.status_code} {r.text}"
    for t in r.json():
        tid = t["thread_id"]
        r = _client.delete(f"{STACK}/threads/{tid}")
        if r.status_code >= 400:
            # A live run may block the delete — cancel its runs, then retry.
            rr = _client.get(f"{STACK}/threads/{tid}/runs")
            for run in (rr.json() if rr.status_code < 300 else []):
                _client.post(f"{STACK}/threads/{tid}/runs/{run['run_id']}/cancel")
            time.sleep(1)
            r = _client.delete(f"{STACK}/threads/{tid}")
        assert r.status_code < 300, f"thread delete failed: {r.status_code} {r.text}"
    # The swept world's derived mirror items (the listing's read source).
    r = _client.post(
        f"{STACK}/store/items/search",
        json={"namespace_prefix": THREADS_NS, "limit": 500},
    )
    assert r.status_code < 300, r.text
    for item in r.json().get("items", []):
        _client.request(
            "DELETE",
            f"{STACK}/store/items",
            json={"namespace": item["namespace"], "key": item["key"]},
        )


async def _call_tools(url: str, calls: list[tuple[str | None, str, dict]]):
    """Speak the real MCP protocol to the served app: one session, each call
    carrying its session id in the request ``_meta`` (exactly what OpenCode
    does). ``session_id=None`` sends the call WITHOUT the meta (the
    no-session-id path). Returns ``(initialize_result, [ack_text, ...])`` —
    positional, like the one-shot guard module's helper."""
    http = httpx2.AsyncClient(
        headers={"Authorization": f"Bearer {TOKEN}"},
        timeout=httpx2.Timeout(30.0),
    )
    acks = []
    try:
        async with streamable_http_client(f"{url}/mcp", http_client=http) as (read, write):
            async with ClientSession(read, write) as session:
                init = await session.initialize()
                for session_id, tool, arguments in calls:
                    meta = {SESSION_META_KEY: session_id} if session_id else None
                    result = await session.call_tool(tool, arguments, meta=meta)
                    text = "".join(
                        block.text for block in result.content if block.type == "text"
                    )
                    assert not result.is_error, f"{tool} returned a protocol error: {text}"
                    acks.append(text)
                return init, acks
    finally:
        await http.aclose()


def _run(calls):
    return asyncio.run(calls)


@pytest.fixture(scope="module")
def mcp_url():
    """The REAL pipeline MCP server (this checkout's code) on a free TCP port,
    its ``StoreClient`` pointed at the live stack — the store items it reads
    are the store's real ones, under the same user scoping the dashboard's
    and the nodes' items carry."""
    port = _free_port()
    app = build_app(StoreClient(STACK), TOKEN)
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    )
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"{url}/health", timeout=1).status_code == 200:
                break
        except Exception:  # noqa: BLE001 - not up yet
            time.sleep(0.1)
    else:
        pytest.fail(f"MCP server did not come up on :{port}")
    yield url
    server.should_exit = True
    thread.join(timeout=10)


# The two seeded issues: one done + one running, repos differing in CASE so
# the repo filter's case-insensitivity is provable over the wire.
TID_DONE = "992101"
TID_RUNNING = "992102"
SID_IMPLEMENT = "ses_it_info_implement"
SID_TEST = "ses_it_info_test"
SID_STRANGER = "ses_it_info_stranger"

DONE_VALUES = {
    "title": "IT info-tools done issue",
    "issue": "The done issue's description.\nWith details.",
    "repo": "DemoApp",
    "status": "done",
    "round": 1,
    "branch": f"issue/it-info-done-{TID_DONE}",
    "base_branch": "main",
    "target_branch": "main",
    "plan": "The dossier's plan text.",
    "implement_summary": "The dossier's implement summary.",
    "verify_command_hint": "pytest -q",
    "review_status": "clean",
    "review_findings": [],
    "test_status": "pass",
    "test_findings": ["one seeded finding"],
    "pr_description": "The seeded PR body.",
    "pr_number": 77,
    "pr_url": "https://github.com/o/r/pull/77",
    "deploy_command_hint": "make ship",
    "started_at": "2026-01-01T00:00:00+00:00",
    "completed_at": "2026-01-01T02:00:00+00:00",
    # Off-allowlist — the dossier must NEVER render these (defense in depth:
    # no session ids, no feedback, no timeline, no stage errors leave the server).
    "feedback": "IT-SECRET-FEEDBACK",
    "sessions": {"plan": "ses_it_secret_session"},
    "timeline": [{"node": "plan", "at": "2026-01-01T00:00:00+00:00", "delta": {}}],
    "stage_error": {"node": "x", "error": "IT-SECRET-ERROR"},
}

RUNNING_VALUES = {
    "title": "IT info-tools running issue",
    "issue": "The running issue's description.",
    "repo": "demo",
    "status": "running",
    "round": 2,
}


# -- the tests ------------------------------------------------------------------------


def test_list_issues_reads_the_real_mirror(stack, mcp_url):
    """Discovery over the REAL mirror: the REAL worker's reconcile pass
    writes the display items, the tool's store search reads them back
    through the real user-scoped search route, and the answer is the tagged,
    numerically sorted table."""
    for tid in (TID_DONE, TID_RUNNING):
        _drop_thread(stack, tid)
    _register(stack, SID_IMPLEMENT, TID_DONE, "implement")
    try:
        _seed_thread(stack, TID_DONE, DONE_VALUES)
        _seed_thread(stack, TID_RUNNING, RUNNING_VALUES)
        _reconcile_mirrors()

        _, (listing,) = _run(_call_tools(mcp_url, [(SID_IMPLEMENT, "list_issues", {})]))

        assert listing.startswith("<issues>") and listing.rstrip().endswith("</issues>")
        assert "2 issues match" in listing
        # The row order the agent reads: numeric issue ids ascending.
        assert listing.index(f"| {TID_DONE} |") < listing.index(f"| {TID_RUNNING} |")
        # The Repo column rides the mirror's value (the filter reads it).
        assert "| DemoApp |" in listing and "| demo |" in listing
    finally:
        _sweep(stack)


def test_list_issues_filters_and_empties_over_the_real_mirror(stack, mcp_url):
    """The status filter, the case-insensitive repo filter and the empty
    answer's filter naming — over the wire against the real mirror."""
    for tid in (TID_DONE, TID_RUNNING):
        _drop_thread(stack, tid)
    _register(stack, SID_IMPLEMENT, TID_DONE, "implement")
    try:
        _seed_thread(stack, TID_DONE, DONE_VALUES)
        _seed_thread(stack, TID_RUNNING, RUNNING_VALUES)
        _reconcile_mirrors()

        _, (done_only, repo_only, nothing, status_empty) = _run(_call_tools(mcp_url, [
            (SID_IMPLEMENT, "list_issues", {"status": "done"}),
            (SID_IMPLEMENT, "list_issues", {"repo": "demoapp"}),  # case-insensitive
            (SID_IMPLEMENT, "list_issues", {"repo": "it-nope"}),
            (SID_IMPLEMENT, "list_issues", {"status": "cancelled"}),
        ]))

        assert f"| {TID_DONE} |" in done_only and f"| {TID_RUNNING} |" not in done_only
        assert "Filters: status=done" in done_only
        # Case-insensitive: the repo is stored "DemoApp", the filter says
        # "demoapp" — the row still matches (and the lowercase "demo" row does NOT).
        assert f"| {TID_DONE} |" in repo_only and f"| {TID_RUNNING} |" not in repo_only
        assert "Filters: repo=demoapp" in repo_only
        # The empty answers NAME the active filter so the agent can relax it.
        assert "No issues match" in nothing and "repo=it-nope" in nothing
        assert "list_issues" in nothing
        assert "No issues match" in status_empty and "status=cancelled" in status_empty
    finally:
        _sweep(stack)


def test_get_issue_renders_the_dossier_and_holds_the_allowlist(stack, mcp_url):
    """The dossier over the wire: the REAL state route feeds it, the curated
    allowlist renders (description, branch trio, timing, the REPORTED
    commands, the verdicts, the PR identity), and the off-allowlist fields
    (feedback, sessions, timeline, stage_error) NEVER leave the server."""
    for tid in (TID_DONE, TID_RUNNING):
        _drop_thread(stack, tid)
    _register(stack, SID_IMPLEMENT, TID_DONE, "implement")
    try:
        _seed_thread(stack, TID_DONE, DONE_VALUES)
        _seed_thread(stack, TID_RUNNING, RUNNING_VALUES)

        _, (dossier, not_found) = _run(_call_tools(mcp_url, [
            (SID_IMPLEMENT, "get_issue", {"issue_id": TID_DONE}),
            (SID_IMPLEMENT, "get_issue", {"issue_id": "999999"}),
        ]))

        assert dossier.startswith("<issue_context>")
        assert dossier.rstrip().endswith("</issue_context>")
        assert "IT info-tools done issue" in dossier
        assert "Status: done | repo: DemoApp" in dossier
        assert (
            f"Branch: issue/it-info-done-{TID_DONE} (cut from main, merging into main)"
            in dossier
        )
        assert "Started: 2026-01-01T00:00:00+00:00" in dossier
        assert "Completed: 2026-01-01T02:00:00+00:00" in dossier
        assert "<issue_description>" in dossier and "The done issue's description." in dossier
        assert "<plan>" in dossier and "The dossier's plan text." in dossier
        assert "Reported verify command: pytest -q" in dossier
        assert "Review verdict: clean" in dossier
        assert "Test verdict: pass" in dossier
        assert "<test_findings>" in dossier and "- one seeded finding" in dossier
        assert "PR: #77 https://github.com/o/r/pull/77" in dossier
        assert "Reported deploy command: make ship" in dossier
        # The allowlist holds: the off-allowlist state never rides the answer.
        for leak in ("IT-SECRET-FEEDBACK", "ses_it_secret_session", "IT-SECRET-ERROR"):
            assert leak not in dossier
        # The unknown id is DEFINITIVE (not a retryable blip) and points at
        # the discovery tool.
        assert "No issue '999999'" in not_found
        assert "DEFINITIVE" in not_found and "list_issues" in not_found
        assert "Retry" not in not_found
    finally:
        _sweep(stack)


def test_get_stage_output_reads_the_real_side_items_and_falls_back(stack, mcp_url):
    """The full-output side item (the REAL node writer's shape) wins, the
    state field is the marked fallback preview when it is missing (the pr
    stage archives no per-run output), and the unknown stage/issue answers
    are DEFINITIVE + actionable."""
    for tid in (TID_DONE, TID_RUNNING):
        _drop_thread(stack, tid)
    _register(stack, SID_IMPLEMENT, TID_DONE, "implement")
    try:
        _seed_thread(stack, TID_DONE, DONE_VALUES)
        _seed_output(
            stack, TID_DONE, "verify",
            "IT FULL CI OUTPUT\nline two",
            command="pytest -q", exit_code=0,
        )

        _, (full, preview, unknown_stage, unknown_issue, bad_id) = _run(_call_tools(mcp_url, [
            (SID_IMPLEMENT, "get_stage_output", {"issue_id": TID_DONE, "stage_id": "verify"}),
            (SID_IMPLEMENT, "get_stage_output", {"issue_id": TID_DONE, "stage_id": "pr"}),
            (SID_IMPLEMENT, "get_stage_output", {"issue_id": TID_DONE, "stage_id": "gate9"}),
            (SID_IMPLEMENT, "get_stage_output", {"issue_id": "999999", "stage_id": "plan"}),
            (SID_IMPLEMENT, "get_stage_output", {"issue_id": TID_DONE, "stage_id": ""}),
        ]))

        assert full.startswith("<stage_output>")
        assert "(latest run)" in full
        assert "IT FULL CI OUTPUT" in full
        assert "Command: pytest -q" in full
        assert "Exit code: 0" in full
        # No side item (the pr stage): the state field's PREVIEW answers,
        # marked as such.
        assert "state preview" in preview and "The seeded PR body." in preview
        # The unknown stage: definitive, actionable, never a crash.
        assert "No output recorded for stage 'gate9'" in unknown_stage
        assert "DEFINITIVE" in unknown_stage and f"get_issue({TID_DONE})" in unknown_stage
        # The unknown issue: the definitive not-found.
        assert "No issue '999999'" in unknown_issue and "DEFINITIVE" in unknown_issue
        # The blank stage id: refused as required BEFORE any route.
        assert bad_id.startswith("NOT READ")
    finally:
        _sweep(stack)


def test_info_tools_authorize_and_write_nothing(stack, mcp_url):
    """The contracts that only the real store can pin: the unregistered and
    no-session refusals are the SUBMIT tools' EXACT strings (the recovery
    affordances never depend on the tool), every stage kind may read, the
    calls repeat freely (never one-shot), and NOTHING is written — no guard
    stamp, no waiting marker, no signal, no state change."""
    for tid in (TID_DONE, TID_RUNNING):
        _drop_thread(stack, tid)
    _register(stack, SID_IMPLEMENT, TID_DONE, "implement")
    _register(stack, SID_TEST, TID_RUNNING, "test")
    try:
        _seed_thread(stack, TID_DONE, DONE_VALUES)
        _seed_thread(stack, TID_RUNNING, RUNNING_VALUES)
        _seed_output(stack, TID_DONE, "plan", "The full plan text")
        _reconcile_mirrors()
        state_before = stack.values(TID_DONE)
        signals_before = sorted(
            i["key"] for i in stack.store_search([*SIGNALS_NS, TID_DONE])
        )

        _, (stranger_list, stranger_get, stranger_out, submit_ref,
           no_session_list, no_session_submit,
           test_kind_list, test_kind_get, repeat,) = _run(_call_tools(mcp_url, [
            (SID_STRANGER, "list_issues", {}),
            (SID_STRANGER, "get_issue", {"issue_id": TID_DONE}),
            (SID_STRANGER, "get_stage_output", {"issue_id": TID_DONE, "stage_id": "plan"}),
            # The reference: the SAME refusals through a submit tool.
            (SID_STRANGER, "test_submit", {"verdict": "pass", "report": "who am I"}),
            (None, "list_issues", {}),
            (None, "test_submit", {"verdict": "pass", "report": "no session"}),
            # Every stage kind may read (TOOL_KINDS -> None).
            (SID_TEST, "list_issues", {}),
            (SID_TEST, "get_issue", {"issue_id": TID_RUNNING}),
            # Repeatable: the same read again always works.
            (SID_IMPLEMENT, "list_issues", {}),
        ]))

        # The refusal strings are byte-identical across tool families.
        assert stranger_list == submit_ref and submit_ref.startswith("ERROR")
        assert "not registered" in submit_ref
        assert stranger_get == submit_ref and stranger_out == submit_ref
        assert no_session_list == no_session_submit and no_session_submit.startswith("ERROR")
        assert "no OpenCode session id" in no_session_submit
        # Every stage kind reads freely (no kind-validation refusal).
        assert test_kind_list.startswith("<issues>") and not test_kind_list.startswith("ERROR")
        assert "<issue_context>" in test_kind_get
        # Repeatable: the listing answers again, no one-shot refusal.
        assert repeat.startswith("<issues>") and "NOT RECORDED" not in repeat

        # NOTHING was written: no guard stamp, no waiting marker on the
        # caller's registry entry; no signal item; the thread state is
        # byte-identical.
        reg = _registry_item(stack, SID_IMPLEMENT)
        assert reg is not None and not reg.get("submitted_at") and not reg.get("waiting")
        assert stack.values(TID_DONE) == state_before
        signals_after = sorted(
            i["key"] for i in stack.store_search([*SIGNALS_NS, TID_DONE])
        )
        assert signals_after == signals_before == []
        # The stranger got in nowhere: no registry entry was created for it.
        assert _registry_item(stack, SID_STRANGER) is None
    finally:
        _sweep(stack)