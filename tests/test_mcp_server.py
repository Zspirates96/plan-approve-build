"""Unit tests for the pipeline MCP server (the agent→system signaling bus).

The Aegra store HTTP API is faked at the transport level (the same routes the
queue worker uses, with its user-scoping emulated): the server's tool core is
exercised end to end — registry resolution, kind validation, signal writes —
without a running stack. The auth middleware and the tool SCHEMAS (what the
model sees) are covered too.

The suite is synchronous (no pytest-asyncio here): each async exercise runs
through ``asyncio.run`` via :func:`_run`.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone

import httpx

from plan_approve_build.mcp_server import (
    BearerAuthMiddleware,
    SignalPublisher,
    StoreClient,
    _error_detail,
    _report_waiting,
    _session_id,
    _submit,
    build_server,
)
from plan_approve_build.mcp_signals import (
    AGENT_ERROR_KEY,
    REGISTRY_NS,
    STATUS_COMPLETE,
    STATUS_ERROR,
    WAITING_KEY,
)


class FakeAsyncRedis:
    """The publisher-side Redis double: records every poke (channel, message)."""

    def __init__(self):
        self.published: list[tuple[str, str]] = []

    async def publish(self, channel, message):
        self.published.append((channel, message))

REGISTRY = ("users", "anonymous", *REGISTRY_NS)  # what the HTTP API scopes to
SIGNALS = ("users", "anonymous", "pipeline", "mcp", "signals")
EVENTS = ("users", "anonymous", "pipeline", "events")  # the marker namespaces' root


def _run(coro):
    return asyncio.run(coro)


class FakeAegra:
    """The store API surface the MCP server uses, in memory: GET/PUT
    /store/items with Aegra's user-scoping (everything lands under
    ``users/anonymous``). ``fail_puts`` fails EVERY write;
    ``fail_registry_puts`` fails ONLY registry-namespace writes (the guard
    stamp + the waiting marker's path); ``fail_registry_gets`` fails ONLY
    registry-namespace reads; ``fail_event_puts`` fails ONLY events-namespace
    writes (the late-report agent-error marker's path)."""

    def __init__(self):
        self.items: dict[tuple[tuple[str, ...], str], dict] = {}
        self.fail_puts = False
        self.fail_registry_puts = False
        self.fail_registry_gets = False
        self.fail_event_puts = False

    def seed_registry(self, session_id: str, **overrides) -> None:
        value = {
            "session": session_id,
            "thread_id": "7",
            "user_id": "anonymous",
            "stage_id": "review",
            "stage_key": "review:0",
            "kind": "review",
            "role": "dev",
        }
        value.update(overrides)
        self.items[(REGISTRY, session_id)] = value

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == "/store/items":
            ns = ("users", "anonymous", *request.url.params["namespace"].split("."))
            key = request.url.params["key"]
            if self.fail_registry_gets and ns == REGISTRY:
                return httpx.Response(500, json={"detail": "registry down"})
            value = self.items.get((ns, key))
            if value is None:
                return httpx.Response(404, json={"detail": "not found"})
            return httpx.Response(200, json={"key": key, "value": value, "namespace": list(ns)})
        if request.method == "PUT" and path == "/store/items":
            body = json.loads(request.content)
            ns = ("users", "anonymous", *body["namespace"])
            if self.fail_puts:
                return httpx.Response(500, json={"detail": "store down"})
            if self.fail_registry_puts and ns == REGISTRY:
                return httpx.Response(500, json={"detail": "registry down"})
            if self.fail_event_puts and ns[: len(EVENTS)] == EVENTS:
                return httpx.Response(500, json={"detail": "events down"})
            self.items[(ns, body["key"])] = body["value"]
            return httpx.Response(204)
        return httpx.Response(404, json={"detail": f"unmocked {request.method} {path}"})

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handle)

    def signal(self, thread_id: str = "7", stage_key: str = "review:0") -> dict | None:
        return self.items.get(((*SIGNALS, thread_id), stage_key))

    def waiting(self, session_id: str = "ses_1") -> dict | None:
        """The session's WAITING marker (what ``report_waiting`` stamps onto
        its registry entry)."""
        entry = self.items.get((REGISTRY, session_id))
        value = entry.get(WAITING_KEY) if isinstance(entry, dict) else None
        return value if isinstance(value, dict) else None

    def agent_error(self, thread_id: str = "7") -> dict | None:
        """The thread's late-report agent-error marker (what a stamped
        session's report_error writes next to the dead-lettered signal)."""
        return self.items.get(((*EVENTS, thread_id), AGENT_ERROR_KEY))


class StubCtx:
    """Stand-in for the SDK's Context: the request ``_meta`` is all the tools
    read from it."""

    def __init__(self, meta):
        self.request_context = type("RC", (), {"meta": meta})()


# -- session-id extraction ---------------------------------------------------------


def test_session_id_comes_from_the_request_meta():
    assert _session_id(StubCtx({"ai.opencode/sessionID": "ses_9"})) == "ses_9"
    assert _session_id(StubCtx({})) is None
    assert _session_id(StubCtx(None)) is None
    assert _session_id(None) is None


def test_store_error_detail_is_bounded():
    detail = _error_detail(RuntimeError("x" * 1_000))
    assert len(detail) <= 301
    assert detail.endswith("…")


# -- the tool core -------------------------------------------------------------------


def test_registered_session_submits_its_signal():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "report"}
        )

    ack = _run(go())
    assert ack.startswith("Recorded")
    sig = aegra.signal()
    assert sig is not None
    assert sig["status"] == STATUS_COMPLETE
    assert sig["session_id"] == "ses_1"
    assert sig["stage_id"] == "review"
    assert sig["stage_key"] == "review:0"


def test_unregistered_session_is_rejected():
    aegra = FakeAegra()
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(store, "ses_unknown", "plan_submit", {"status": STATUS_COMPLETE})

    ack = _run(go())
    assert ack.startswith("ERROR")
    assert "not registered" in ack
    assert aegra.signal() is None


def test_missing_session_id_is_rejected():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(store, None, "plan_submit", {"status": STATUS_COMPLETE})

    ack = _run(go())
    assert ack.startswith("ERROR")
    assert "no OpenCode session id" in ack


def test_wrong_tool_for_the_stage_is_rejected():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", kind="plan", stage_id="plan", stage_key="plan")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(store, "ses_1", "review_submit", {"status": STATUS_COMPLETE})

    ack = _run(go())
    assert ack.startswith("ERROR")
    assert "belongs to 'review' sessions" in ack


def test_report_error_is_allowed_for_any_stage():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", kind="plan", stage_id="plan", stage_key="plan")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(
            store,
            "ses_1",
            "report_error",
            {"status": STATUS_ERROR, "message": "no access", "kind": "blocked"},
        )

    ack = _run(go())
    assert "failing and escalating" in ack
    sig = aegra.signal(stage_key="plan")
    assert sig["status"] == STATUS_ERROR
    assert sig["message"] == "no access"
    assert sig["kind"] == "blocked"


def test_failed_store_write_tells_the_agent_to_retry():
    """The registry read lands but the signal write fails (a store blip): the
    agent is told to RETRY the same call — the report is not lost."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.fail_puts = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "x"}
        )

    ack = _run(go())
    assert ack.startswith("ERROR")
    assert "Retry the same tool call" in ack
    assert aegra.signal() is None
    # No guard stamp on a FAILED signal write — the agent's retry must not
    # meet the one-shot guard (the stamp is written only after the write
    # succeeds).
    assert not aegra.items[(REGISTRY, "ses_1")].get("submitted_at")


def test_first_submit_records_then_second_is_refused():
    """The issue's bug: an agent probes with a throwaway submit, then submits
    the real result — but the waiting node takes the FIRST signal it sees, so
    the second submit is refused (NOT RECORDED, pointing at report_error)
    instead of being silently ignored."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())
    redis = FakeAsyncRedis()
    publisher = SignalPublisher(client=redis)

    async def go():
        first = await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "real plan"},
            publisher,
        )
        second = await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "throwaway probe"},
            publisher,
        )
        return first, second

    first, second = _run(go())
    assert first.startswith("Recorded")
    assert second.startswith("NOT RECORDED")
    assert "report_error" in second
    # The overwrite was refused: the signal still holds the FIRST report and
    # the registry entry now carries the guard stamp.
    sig = aegra.signal()
    assert sig is not None
    assert sig["output"] == "real plan"
    assert aegra.items[(REGISTRY, "ses_1")].get("submitted_at")
    # Only the recorded submit published a poke.
    assert len(redis.published) == 1


def test_guard_resets_with_the_next_round():
    """The node re-registers the session on EVERY run (``_register_stage_session``
    rewrites the registry entry fresh, without ``submitted_at``) and clears the
    consumed signal before a fresh send: the next round starts un-guarded."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        first = await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "round 1"},
        )
        # Simulate the node's next-run rewrite (fresh entry, no submitted_at)
        # and the cleared signal item.
        aegra.seed_registry("ses_1", run_id="run-2")
        del aegra.items[((*SIGNALS, "7"), "review:0")]
        second = await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "round 2"},
        )
        return first, second

    first, second = _run(go())
    assert first.startswith("Recorded")
    assert second.startswith("Recorded")
    assert aegra.signal()["output"] == "round 2"


def test_report_error_is_never_guarded():
    """report_error is the escape hatch the refusal points at: it is NEVER
    refused (even after a recorded submit it still lands, overwriting the
    signal) and it does NOT stamp the guard — a session whose first call was
    an error report can still submit (the change-of-heart last-write-wins
    path)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_registry("ses_2")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        # (a) the escape hatch lands even after a recorded submit
        await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "x"},
        )
        err = await _submit(
            store,
            "ses_1",
            "report_error",
            {"status": STATUS_ERROR, "message": "oops"},
        )
        err_signal = dict(aegra.signal() or {})
        # (b) an error report stamps no guard: a later submit is still recorded
        await _submit(
            store,
            "ses_2",
            "report_error",
            {"status": STATUS_ERROR, "message": "blocked"},
        )
        assert not aegra.items[(REGISTRY, "ses_2")].get("submitted_at")
        after = await _submit(
            store,
            "ses_2",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "changed my mind"},
        )
        return err, err_signal, after

    err, err_signal, after = _run(go())
    assert "escalating the thread" in err
    assert err_signal["status"] == STATUS_ERROR
    assert err_signal["message"] == "oops"
    assert after.startswith("Recorded")


def test_guard_stamp_failure_still_acks_recorded():
    """A store blip on the guard-stamp PUT AFTER the signal write succeeded:
    the ack stays "Recorded" and the signal is on file — the system degrades
    to last-write-wins (today's behavior), never losing the first report."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.fail_registry_puts = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "x"},
        )

    ack = _run(go())
    assert ack.startswith("Recorded")
    assert aegra.signal() is not None
    assert not aegra.items[(REGISTRY, "ses_1")].get("submitted_at")


# -- the waiting reporter (report_waiting) ------------------------------------------


def test_report_waiting_stamps_the_registry_entry():
    """The attestation: a registered session postpones the nudges — the
    marker lands on the session's OWN registry entry (``until`` ≈ now + the
    requested window, plus minutes/reason/at), NO signal is written, and the
    one-shot guard stays unstamped (the tool is repeatable)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    before = datetime.now(timezone.utc)
    ack = _run(_report_waiting(store, "ses_1", 30, "live test suite running"))
    after = datetime.now(timezone.utc)

    assert ack.startswith("Recorded")
    assert "30 minutes" in ack
    marker = aegra.waiting()
    assert marker is not None
    assert marker["minutes"] == 30
    assert marker["reason"] == "live test suite running"
    # ``until`` is the ABSOLUTE window end (second-precision ISO): bounded
    # by the call's wall-clock window + the truncation slack.
    until = datetime.fromisoformat(marker["until"])
    assert before + timedelta(minutes=30) - timedelta(seconds=1) <= until
    assert until <= after + timedelta(minutes=30)
    # No signal, no guard stamp — the stage can still submit afterwards.
    assert aegra.signal() is None
    assert not aegra.items[(REGISTRY, "ses_1")].get("submitted_at")


def test_report_waiting_is_repeatable_and_extends_the_window():
    """A later call OVERWRITES the marker (extend/refresh — no one-shot
    guard): the second window replaces the first, and a blank reason is
    recorded as empty (diagnostic text never carries into a verdict)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        first = await _report_waiting(store, "ses_1", 30, "live test run")
        marker_after_first = aegra.waiting()
        second = await _report_waiting(store, "ses_1", 5, "   ")
        return first, marker_after_first, second

    first, marker_after_first, second = _run(go())
    assert first.startswith("Recorded")
    assert second.startswith("Recorded")
    marker = aegra.waiting()
    assert marker["minutes"] == 5
    assert marker["reason"] == ""
    # The window was recomputed from the SECOND call, not extended past it.
    assert marker["until"] < marker_after_first["until"]


def test_report_waiting_is_allowed_for_every_stage():
    """The tool needs no stage authorization beyond registration (any kind
    can hit a long-running wait — the test stage's live run is the motive
    case, but plan/implement/pr can wait too)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", kind="plan", stage_id="plan", stage_key="plan")
    store = StoreClient("http://aegra", transport=aegra.transport())

    ack = _run(_report_waiting(store, "ses_1", 10, ""))
    assert ack.startswith("Recorded")
    assert aegra.waiting() is not None


def test_report_waiting_refuses_a_non_positive_window():
    """``minutes`` must be a positive whole number: 0/negative/garbage are
    refused WITHOUT a write (the agent resubmits a real window)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        zero = await _report_waiting(store, "ses_1", 0, "")
        negative = await _report_waiting(store, "ses_1", -5, "")
        garbage = await _report_waiting(store, "ses_1", "abc", "")
        return zero, negative, garbage

    zero, negative, garbage = _run(go())
    for ack in (zero, negative, garbage):
        assert ack.startswith("NOT RECORDED")
        assert "minutes" in ack
    assert aegra.waiting() is None


def test_report_waiting_rejects_unregistered_and_missing_sessions():
    """The resolution contract is the submit path's: no session id and an
    unregistered session are refused with the SAME actionable strings (the
    agent's recovery affordances must not depend on which tool it called)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        no_session = await _report_waiting(store, None, 10, "")
        unregistered = await _report_waiting(store, "ses_unknown", 10, "")
        return no_session, unregistered

    no_session, unregistered = _run(go())
    assert no_session.startswith("ERROR")
    assert "no OpenCode session id" in no_session
    assert unregistered.startswith("ERROR")
    assert "not registered" in unregistered
    assert aegra.waiting() is None


def test_report_waiting_registry_read_failure_asks_for_a_retry():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.fail_registry_gets = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    ack = _run(_report_waiting(store, "ses_1", 10, ""))
    assert ack.startswith("ERROR")
    assert "Retry the same tool call" in ack


def test_report_waiting_stamp_failure_asks_for_a_retry():
    """The stamp is NOT best-effort (unlike the guard stamp): the marker IS
    the tool's entire product, so a failed write answers the retryable error
    — and the retry is safe (no partial state meets it)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        aegra.fail_registry_puts = True
        ack = await _report_waiting(store, "ses_1", 10, "")
        marker_after_failure = aegra.waiting()
        aegra.fail_registry_puts = False
        retry = await _report_waiting(store, "ses_1", 10, "")
        return ack, marker_after_failure, retry

    ack, marker_after_failure, retry = _run(go())
    assert ack.startswith("ERROR")
    assert "Retry the same tool call" in ack
    assert marker_after_failure is None
    assert retry.startswith("Recorded")
    assert aegra.waiting() is not None


# -- the late-report agent-error marker (the escape hatch's second position) --


def test_report_error_after_a_recorded_submit_writes_the_marker():
    """The issue's bug: the agent submitted its result (the guard is stamped
    — the waiting node already consumed the signal), then escalates with
    report_error. The signal alone would be dead-lettered (no wait reads it
    anymore — the thread sits at the gate), so the server ALSO writes the
    thread-level agent-error marker: the carrier the queue worker's
    escalation pass, the gate's escalate merge, and the wait loops consume."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        first = await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "the result"},
        )
        err = await _submit(
            store,
            "ses_1",
            "report_error",
            {"status": STATUS_ERROR, "message": "wrong result", "kind": "blocked"},
        )
        return first, err

    first, err = _run(go())
    assert first.startswith("Recorded")
    assert err.startswith("Recorded")
    assert "escalating the thread" in err
    marker = aegra.agent_error()
    assert marker is not None
    assert marker["message"] == "wrong result"
    assert marker["kind"] == "blocked"
    assert marker["session_id"] == "ses_1"
    assert marker["stage_id"] == "review"
    assert marker["stage_key"] == "review:0"
    # The signal still holds the error payload (the escape hatch overwrites
    # it — last-write-wins); the marker is the carrier that REACHES anyone.
    sig = aegra.signal()
    assert sig is not None
    assert sig["status"] == STATUS_ERROR


def test_report_error_without_a_prior_submit_writes_no_marker():
    """The normal path is untouched: the stage has NOT reported (the guard
    is unstamped), so its OWN wait is still reading the signal key and
    raises directly — a marker there would be a stale request that a later
    gate or stage would mis-consume."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return await _submit(
            store,
            "ses_1",
            "report_error",
            {"status": STATUS_ERROR, "message": "cannot finish", "kind": "blocked"},
        )

    ack = _run(go())
    assert ack.startswith("Recorded")
    assert aegra.signal()["status"] == STATUS_ERROR
    assert aegra.agent_error() is None


def test_marker_write_failure_asks_for_a_retry():
    """The marker is NOT best-effort: a lost marker silently re-creates the
    reported bug (the thread sits at the gate forever), so the write failure
    answers the retryable error. The retry is safe — report_error never
    stamps the guard, so it never meets the one-shot refusal."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        # The stage reports first (the guard gets stamped).
        await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "the result"},
        )
        aegra.fail_event_puts = True
        ack = await _submit(
            store,
            "ses_1",
            "report_error",
            {"status": STATUS_ERROR, "message": "wrong"},
        )
        # The state BETWEEN the attempts: the failed write left no marker.
        marker_after_failure = aegra.agent_error()
        aegra.fail_event_puts = False
        retry = await _submit(
            store,
            "ses_1",
            "report_error",
            {"status": STATUS_ERROR, "message": "wrong"},
        )
        return ack, marker_after_failure, retry

    ack, marker_after_failure, retry = _run(go())
    assert ack.startswith("ERROR")
    assert "Retry the same tool call" in ack
    assert marker_after_failure is None
    assert retry.startswith("Recorded")
    marker = aegra.agent_error()
    assert marker is not None
    assert marker["message"] == "wrong"


# -- the event-bus publisher --------------------------------------------------------


def test_submit_publishes_a_poke_after_the_store_write():
    """The wake-up layer: after the marker is in the store (the truth), the
    server pokes the thread's channel — the waiting node re-reads on the poke
    (milliseconds instead of the fallback cadence)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")  # thread "7", stage_key "review:0"
    store = StoreClient("http://aegra", transport=aegra.transport())
    redis = FakeAsyncRedis()
    publisher = SignalPublisher(client=redis)

    async def go():
        return await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "report"},
            publisher,
        )

    ack = _run(go())
    assert ack.startswith("Recorded")
    assert len(redis.published) == 1
    channel, message = redis.published[0]
    assert channel == "pipeline:events:7"
    body = json.loads(message)
    assert body["status"] == STATUS_COMPLETE
    assert body["stage_key"] == "review:0"
    # The marker is in the store AND the poke rode after it (store-first
    # ordering: a node woken by the poke always finds the marker).
    assert aegra.signal() is not None


def test_publish_failure_never_fails_the_submit():
    """Redis down: the poke is lost by contract — the ack still succeeds (the
    store write is the truth; the node's fallback cadence covers the rest)."""

    class BrokenRedis:
        async def publish(self, channel, message):
            raise RuntimeError("redis down")

    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())
    publisher = SignalPublisher(client=BrokenRedis())

    async def go():
        return await _submit(
            store,
            "ses_1",
            "review_submit",
            {"status": STATUS_COMPLETE, "output": "x"},
            publisher,
        )

    assert _run(go()).startswith("Recorded")


def test_publisher_without_redis_is_a_noop():
    """Unconfigured event bus (no REDIS_URL, no client): publishing does
    nothing and raises nothing — the stack runs store-polling only."""
    publisher = SignalPublisher()
    _run(publisher.publish("7", STATUS_COMPLETE, "review:0"))
    publisher2 = SignalPublisher(redis_url=None)
    _run(publisher2.publish("7", STATUS_COMPLETE, "review:0"))


# -- the server: tool schemas --------------------------------------------------------


def test_tool_schemas_hide_the_context_and_expose_the_contract():
    aegra = FakeAegra()
    store = StoreClient("http://aegra", transport=aegra.transport())
    server = build_server(store)

    async def go():
        return {t.name: t for t in await server.list_tools()}

    tools = _run(go())
    assert set(tools) == {
        "plan_submit",
        "implement_submit",
        "review_submit",
        "test_submit",
        "pr_submit",
        "report_error",
        "report_waiting",
    }
    for name, tool in tools.items():
        props = tool.input_schema.get("properties") or {}
        assert "ctx" not in props, f"context leaked into {name}'s schema"
    assert sorted(tools["plan_submit"].input_schema["properties"]) == ["plan"]
    assert sorted(tools["implement_submit"].input_schema["properties"]) == [
        "summary",
        "verify_command",
    ]
    assert sorted(tools["pr_submit"].input_schema["properties"]) == [
        "body",
        "deploy_command",
        "pr_number",
        "pr_url",
    ]
    assert sorted(tools["report_waiting"].input_schema["properties"]) == [
        "minutes",
        "reason",
    ]
    # The window is REQUIRED (the agent states the expected wait); the reason
    # is diagnostic and optional.
    assert sorted(tools["report_waiting"].input_schema.get("required") or []) == [
        "minutes"
    ]
    # The reported commands are REQUIRED: the shell stages run what the
    # agents report — no configured command, no default/placeholder.
    assert sorted(tools["implement_submit"].input_schema.get("required") or []) == [
        "summary",
        "verify_command",
    ]
    assert sorted(tools["pr_submit"].input_schema.get("required") or []) == [
        "body",
        "deploy_command",
    ]
    review = tools["review_submit"].input_schema["properties"]["verdict"]
    assert sorted(review["enum"]) == ["clean", "findings"]
    test = tools["test_submit"].input_schema["properties"]["verdict"]
    assert sorted(test["enum"]) == ["fail", "pass"]
    assert "kind" in tools["report_error"].input_schema["properties"]


def test_tool_descriptions_carry_the_signature_and_the_one_shot_rule():
    """The description IS the surface that sits next to the tool the agent is
    about to call: every submit tool's description states its SIGNATURE
    (the parameter names the schema carries) and the ONE-SHOT rule (only the
    FIRST submission is recorded; later ones are refused — point at
    report_error), report_error's states its signature, its guard exemption
    (every stage, callable after a recorded submit) and the escalation
    outcome, and report_waiting's states its signature, the nudge
    postponement, the guard exemption and the absolute deadline."""
    aegra = FakeAegra()
    store = StoreClient("http://aegra", transport=aegra.transport())
    server = build_server(store)

    async def go():
        return {t.name: t for t in await server.list_tools()}

    tools = _run(go())
    # Descriptions keep the docstring's line breaks — collapse whitespace so
    # the phrase assertions survive re-wrapping.
    desc_of = {name: " ".join((t.description or "").split()) for name, t in tools.items()}
    submits = {
        "plan_submit": ["plan"],
        "implement_submit": ["summary", "verify_command"],
        "review_submit": ["verdict", "findings", "report"],
        "test_submit": ["verdict", "findings", "report"],
        "pr_submit": ["body", "deploy_command", "pr_number", "pr_url"],
    }
    for name, params in submits.items():
        desc = desc_of[name]
        # The signature: the tool name followed by its parameter list.
        assert f"{name}(" in desc, f"{name}'s description lacks its signature"
        for param in params:
            assert param in desc, f"{name}'s description lacks '{param}'"
        # The one-shot rule, in the description next to the tool.
        assert "ONCE" in desc, f"{name}'s description lacks the one-shot rule"
        assert "FIRST" in desc
        assert "refused" in desc
        assert "NOT RECORDED" in desc
        assert "report_error" in desc

    err = desc_of["report_error"]
    assert "report_error(" in err  # the signature
    assert "message" in err and "kind" in err
    assert "EVERY stage" in err  # allowed for every stage
    assert "NEVER subject to the one-shot guard" in err  # the exemption
    assert "escalation comes from THIS calling stage" in err  # source attribution
    assert "even when a later stage consumes the report" in err
    assert "escalation decision point" in err  # the outcome
    assert "STOP working" in err  # stop after calling

    wait = desc_of["report_waiting"]
    assert "report_waiting(" in wait  # the signature
    assert "minutes" in wait and "reason" in wait
    assert "will NOT nudge" in wait  # the effect
    assert "EVERY stage" in wait  # allowed for every stage
    assert "NEVER subject to the one-shot guard" in wait  # the exemption
    assert "repeatable" in wait  # a later call extends/refreshes the window
    assert "timeout is NOT extended" in wait  # the deadline stays absolute


def test_call_without_a_request_context_degrades_gracefully():
    """A call that carries no request context (no ``_meta`` session id) gets
    the actionable error string — never a crash."""
    aegra = FakeAegra()
    store = StoreClient("http://aegra", transport=aegra.transport())
    server = build_server(store)

    async def go():
        return await server.call_tool("plan_submit", {"plan": "x"}, context=None)

    result = _run(go())
    text = result.content[0].text if result.content else ""
    assert text.startswith("ERROR")


# -- the agents' reported commands ------------------------------------------------------


def test_implement_submit_records_the_verify_command_and_refuses_a_blank():
    """The shell stages' commands are agent-reported: implement_submit
    REQUIRES ``verify_command`` — the recorded signal carries it (the verify
    node runs exactly it), and a blank/whitespace-only one is refused with
    an actionable string BEFORE anything is recorded (no signal, no guard
    stamp — the refusal precedes every store write)."""
    aegra = FakeAegra()
    aegra.seed_registry(
        "ses_1", kind="implement", stage_id="implement", stage_key="implement"
    )
    store = StoreClient("http://aegra", transport=aegra.transport())
    server = build_server(store)

    async def call(arguments):
        return await server.call_tool(
            "implement_submit", arguments, context=StubCtx(
                {"ai.opencode/sessionID": "ses_1"}
            )
        )

    blank = _run(call({"summary": "done", "verify_command": "   "}))
    text = blank.content[0].text if blank.content else ""
    assert text.startswith("NOT RECORDED")
    assert "verify_command" in text
    # Nothing recorded by the refused call.
    assert aegra.signal(stage_key="implement") is None
    assert not aegra.items[(REGISTRY, "ses_1")].get("submitted_at")

    ok = _run(call({"summary": "done", "verify_command": " pytest -q "}))
    ok_text = ok.content[0].text if ok.content else ""
    assert ok_text.startswith("Recorded")
    sig = aegra.signal(stage_key="implement")
    assert sig is not None
    assert sig["status"] == STATUS_COMPLETE
    assert sig["verify_command"] == "pytest -q"  # stored stripped


def test_pr_submit_records_the_deploy_command_and_refuses_a_blank():
    """pr_submit REQUIRES ``deploy_command`` (the deploy node runs exactly
    what the pr agent reports — the placeholder echo is gone). The
    conflict-resolution shape may still omit the PR identity, but the
    command must ride along; a blank one is refused before any write."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", kind="pr", stage_id="pr", stage_key="pr")
    store = StoreClient("http://aegra", transport=aegra.transport())
    server = build_server(store)

    async def call(arguments):
        return await server.call_tool(
            "pr_submit", arguments, context=StubCtx({"ai.opencode/sessionID": "ses_1"})
        )

    blank = _run(call({"body": "resolved", "deploy_command": "  "}))
    text = blank.content[0].text if blank.content else ""
    assert text.startswith("NOT RECORDED")
    assert "deploy_command" in text
    assert aegra.signal(stage_key="pr") is None
    assert not aegra.items[(REGISTRY, "ses_1")].get("submitted_at")

    ok = _run(call({"body": "resolved", "deploy_command": "make ship"}))
    ok_text = ok.content[0].text if ok.content else ""
    assert ok_text.startswith("Recorded")
    sig = aegra.signal(stage_key="pr")
    assert sig is not None
    assert sig["status"] == STATUS_COMPLETE
    assert sig["deploy_command"] == "make ship"
    assert sig.get("pr_number") is None  # the PR identity stayed optional
    assert sig.get("pr_url") is None


# -- the auth middleware ---------------------------------------------------------------


class _EchoApp:
    """Downstream stand-in: 200 for anything that reaches it."""

    async def __call__(self, scope, receive, send):
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})


def _call(app: object, path: str, auth: str | None) -> int:
    """Drive the ASGI app directly; returns the response status."""
    headers = [] if auth is None else [(b"authorization", auth.encode())]
    scope = {"type": "http", "path": path, "method": "POST", "headers": headers}
    status: dict = {}

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        if message["type"] == "http.response.start":
            status["code"] = message["status"]

    asyncio.run(app(scope, receive, send))  # type: ignore[arg-type]
    return status.get("code", 0)


def test_bearer_middleware_gates_everything_but_health():
    app = BearerAuthMiddleware(_EchoApp(), "tok")
    assert _call(app, "/mcp", None) == 401
    assert _call(app, "/mcp", "Bearer wrong") == 401
    assert _call(app, "/mcp", "Basic tok") == 401
    assert _call(app, "/mcp", "Bearer tok") == 200
    assert _call(app, "/health", None) == 200
