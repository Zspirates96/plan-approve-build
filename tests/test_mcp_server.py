"""Unit tests for the pipeline MCP server (the agent→system signaling bus).

The Aegra store HTTP API is faked at the transport level (the same routes the
queue worker uses, with its user-scoping emulated): the server's tool core is
exercised end to end — registry resolution, kind validation, signal writes,
and the read-only issue-information tools (the thread-mirror search + the
thread-state read routes included) — without a running stack. The auth
middleware and the tool SCHEMAS (what the model sees) are covered too.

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
    _get_issue,
    _get_stage_output,
    _list_issues,
    _report_waiting,
    _session_id,
    _submit,
    build_server,
)
from plan_approve_build.mcp_signals import (
    AGENT_ERROR_KEY,
    INFO_RESPONSE_MAX_CHARS,
    LIST_ISSUES_SEARCH_LIMIT,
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
THREADS = ("users", "anonymous", "pipeline", "threads")  # the thread mirror
OUTPUTS = ("users", "anonymous", "pipeline", "outputs")  # the full-output root
MODEL_LOAD = ("users", "anonymous", "pipeline", "model_load")  # the load table's root


def _holder_key(thread_id: str, stage_key: str) -> str:
    """A pipeline holder's key (mirrors mcp_signals.model_load_holder_key)."""
    return f"{thread_id}/{stage_key}"


def _run(coro):
    return asyncio.run(coro)


class FakeAegra:
    """The store API surface the MCP server uses, in memory: GET/PUT
    /store/items, the namespace SEARCH route and the thread-STATE route, all
    with Aegra's user-scoping (everything lands under ``users/anonymous``).
    ``fail_puts`` fails EVERY write; ``fail_registry_puts`` fails ONLY
    registry-namespace writes (the guard stamp + the waiting marker's path);
    ``fail_registry_gets`` fails ONLY registry-namespace reads;
    ``fail_event_puts`` fails ONLY events-namespace writes (the late-report
    agent-error marker's path); ``fail_searches`` / ``fail_state_gets`` fail
    the read-only info tools' two read routes. ``reads`` records every
    request (method, path) and ``put_count`` every write — the cost pins
    (one search / one state read) and the read-only proof (zero writes)."""

    def __init__(self):
        self.items: dict[tuple[tuple[str, ...], str], dict] = {}
        self.states: dict[str, dict] = {}
        self.fail_puts = False
        self.fail_registry_puts = False
        self.fail_registry_gets = False
        self.fail_event_puts = False
        self.fail_searches = False
        self.fail_state_gets = False
        # Fails ONLY the model-load holder DELETE (the release path) — the
        # release is best effort, so a blip here must never change the tool's
        # ack or the signal.
        self.fail_model_load_deletes = False
        self.reads: list[tuple[str, str]] = []
        self.put_count = 0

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

    def seed_mirror(
        self,
        thread_id: str,
        *,
        title: str = "",
        issue: str = "",
        repo: str = "",
        status: str | None = None,
        round: int | None = None,
        interrupted: bool = False,
    ) -> None:
        """Seed a thread-mirror item (the queue worker's ``_mirror_value``
        shape — optional fields OMITTED rather than nulled, like the real
        writer)."""
        values: dict = {}
        if title:
            values["title"] = title
        if issue:
            values["issue"] = issue
        if repo:
            values["repo"] = repo
        if status is not None:
            values["status"] = status
        if round is not None:
            values["round"] = round
        self.items[(THREADS, thread_id)] = {
            "values": values,
            "interrupted": interrupted,
            "thread_updated_at": "2026-01-01T00:00:00Z",
            "mirrored_at": "2026-01-01T00:00:00Z",
        }

    def seed_state(self, thread_id: str, **values) -> None:
        """Seed a thread's state (the ``GET /threads/<id>/state`` shape: the
        values dict under ``values`` — the queue worker reads it the same
        way)."""
        self.states[thread_id] = {"values": values}

    def seed_output(
        self,
        thread_id: str,
        stage_id: str,
        output: str,
        *,
        command: str | None = None,
        exit_code: int | None = None,
    ) -> None:
        """Seed a full-output side item (the ``store_full_output`` shape —
        ``pipeline/outputs/<thread_id>/<stage_id>``)."""
        self.items[(OUTPUTS + (thread_id,), stage_id)] = {
            "stage": stage_id,
            "command": command,
            "exit": exit_code,
            "output": output,
            "truncated": False,
            "chars": len(output),
        }

    def count(self, method: str, path_part: str) -> int:
        """How many recorded requests match (cost pins: ONE search, ONE state
        read, ZERO writes)."""
        return sum(1 for m, p in self.reads if m == method and path_part in p)

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        self.reads.append((request.method, path))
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
            self.put_count += 1
            return httpx.Response(204)
        if request.method == "DELETE" and path == "/store/items":
            body = json.loads(request.content)
            ns = ("users", "anonymous", *body["namespace"])
            if (
                self.fail_model_load_deletes
                and ns[: len(MODEL_LOAD)] == MODEL_LOAD
            ):
                return httpx.Response(500, json={"detail": "store down"})
            self.items.pop((ns, body["key"]), None)
            return httpx.Response(204)
        if request.method == "POST" and path == "/store/items/search":
            # The route the dashboard's issues page and the queue worker use:
            # a RELATIVE namespace_prefix, user-scoped by the API; the limit
            # caps the returned page.
            if self.fail_searches:
                return httpx.Response(500, json={"detail": "store down"})
            body = json.loads(request.content)
            prefix = ("users", "anonymous", *(body.get("namespace_prefix") or []))
            limit = int(body.get("limit") or 100)
            items = [
                {"key": key, "value": value, "namespace": list(ns)}
                for (ns, key), value in self.items.items()
                if ns[: len(prefix)] == prefix
            ]
            return httpx.Response(200, json={"items": items[:limit]})
        parts = path.split("/")
        if (
            request.method == "GET"
            and len(parts) == 4
            and parts[1] == "threads"
            and parts[3] == "state"
        ):
            if self.fail_state_gets:
                return httpx.Response(500, json={"detail": "state down"})
            state = self.states.get(parts[2])
            if state is None:
                return httpx.Response(404, json={"detail": "not found"})
            return httpx.Response(200, json=state)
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

    def seed_holder(
        self,
        *,
        role: str = "dev",
        thread_id: str = "7",
        stage_key: str = "review:0",
        model: str = "opencode/review-model",
        session: str = "ses_1",
    ) -> str:
        """Put a model-load holder item exactly as the node's acquire would
        (the resolver's load source). Returns the holder key."""
        key = _holder_key(thread_id, stage_key)
        self.items[(MODEL_LOAD + (role,), key)] = {
            "session": session,
            "model": model,
            "thread_id": thread_id,
            "stage_key": stage_key,
            "kind": "review",
            "at": "2026-01-01T00:00:00+00:00",
        }
        return key

    def holder(self, *, role: str = "dev", thread_id: str = "7", stage_key: str = "review:0") -> dict | None:
        """The model-load holder item (``None`` once the release deleted it)."""
        return self.items.get((MODEL_LOAD + (role,), _holder_key(thread_id, stage_key)))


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


# -- the model-load release (the submit-window race fix) -----------------------


def test_submit_releases_the_model_holder():
    """The FIRST recorded submit releases the model's workload: the holder is
    deleted and ``released_at`` is stamped — the model is free the instant it
    reports, before its OpenCode session finishes going idle."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", model="opencode/review-model")
    aegra.seed_holder(model="opencode/review-model")
    store = StoreClient("http://aegra", transport=aegra.transport())

    ack = _run(
        _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "done"}
        )
    )
    assert ack.startswith("Recorded")
    assert aegra.holder() is None  # the holder is released
    entry = aegra.items[(REGISTRY, "ses_1")]
    assert entry.get("released_at")
    assert entry.get("submitted_at")  # the one-shot guard is stamped too


def test_report_error_releases_the_model_holder():
    """``report_error`` frees the model too (a submit OR an error report ends
    the model's work); it never stamps the one-shot guard."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", model="opencode/review-model")
    aegra.seed_holder(model="opencode/review-model")
    store = StoreClient("http://aegra", transport=aegra.transport())

    ack = _run(
        _submit(
            store, "ses_1", "report_error", {"status": STATUS_ERROR, "message": "no access"}
        )
    )
    assert "Recorded" in ack
    assert aegra.holder() is None
    entry = aegra.items[(REGISTRY, "ses_1")]
    assert entry.get("released_at")
    assert not entry.get("submitted_at")  # report_error never stamps the guard


def test_duplicate_submit_releases_once():
    """A duplicate submit is refused by the one-shot guard before it reaches
    the release, so the holder is released exactly once (by the first submit)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", model="opencode/review-model")
    aegra.seed_holder(model="opencode/review-model")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        first = await _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "real"}
        )
        second = await _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "probe"}
        )
        return first, second

    first, second = _run(go())
    assert first.startswith("Recorded")
    assert second.startswith("NOT RECORDED")
    assert aegra.holder() is None


def test_report_error_after_submit_releases_once():
    """submit THEN report_error: the submit releases the model; the later
    report_error sees ``released_at`` and does NOT release a second time."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", model="opencode/review-model")
    aegra.seed_holder(model="opencode/review-model")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        await _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "x"}
        )
        await _submit(
            store, "ses_1", "report_error", {"status": STATUS_ERROR, "message": "wrong"}
        )

    _run(go())
    assert aegra.holder() is None
    assert aegra.items[(REGISTRY, "ses_1")].get("released_at")


def test_repeated_report_error_releases_once():
    """report_error is never one-shot, but the ``released_at`` stamp makes the
    release exactly-once: a second report_error does not release again."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", model="opencode/review-model")
    aegra.seed_holder(model="opencode/review-model")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        await _submit(
            store, "ses_1", "report_error", {"status": STATUS_ERROR, "message": "first"}
        )
        await _submit(
            store, "ses_1", "report_error", {"status": STATUS_ERROR, "message": "second"}
        )

    _run(go())
    assert aegra.holder() is None
    assert aegra.items[(REGISTRY, "ses_1")].get("released_at")


def test_registry_without_model_does_not_release():
    """A server-default stage (no attributable model) never acquired a holder:
    the submit still records, but there is no release and no ``released_at``."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")  # no model field
    store = StoreClient("http://aegra", transport=aegra.transport())

    ack = _run(
        _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "done"}
        )
    )
    assert ack.startswith("Recorded")
    entry = aegra.items[(REGISTRY, "ses_1")]
    assert not entry.get("released_at")
    assert entry.get("submitted_at")  # the guard is still stamped


def test_release_failure_does_not_change_the_ack():
    """The release is best effort: a store blip on the holder DELETE is logged
    and the tool still acks + records the signal (the sync points reconcile)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1", model="opencode/review-model")
    aegra.seed_holder(model="opencode/review-model")
    aegra.fail_model_load_deletes = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    ack = _run(
        _submit(
            store, "ses_1", "review_submit", {"status": STATUS_COMPLETE, "output": "done"}
        )
    )
    assert ack.startswith("Recorded")
    assert aegra.signal() is not None  # the signal still landed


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


# -- the read-only issue-information tools --------------------------------------------


def test_list_issues_renders_the_mirror_as_a_sorted_table():
    """Discovery over the thread mirror: ONE store search (the index the
    Issues page lists from — zero state reads, Aegra's serialized state-read
    budget respected), sorted by NUMERIC issue id, rendered as a compact
    table."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("10", title="Tenth", repo="demo", status="done", round=2)
    aegra.seed_mirror("2", title="Second", repo="other", status="running", round=1)
    aegra.seed_mirror("3", title="Third", repo="demo", status="queued")
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_list_issues(store, "ses_1", None, None, 50))

    assert text.startswith("<issues>")
    assert "3 issues match" in text
    # Numeric sort (the dashboard's numbering), not lexical ("10" before "2").
    positions = [text.index(f"| {i} |") for i in (2, 3, 10)]
    assert positions == sorted(positions)
    assert "| demo |" in text  # the Repo column the repo filter reads
    # The cost contract: exactly ONE search, ZERO state reads.
    assert aegra.count("POST", "/store/items/search") == 1
    assert aegra.count("GET", "/threads/") == 0


def test_list_issues_caps_the_rows():
    """``limit`` caps the rows (default 50, hard max 100): a garbage limit
    falls back to the default, an oversized one clamps, a tiny one shows only
    that many rows AND says how many matched."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    for i in range(1, 6):
        aegra.seed_mirror(str(i), title=f"Issue {i}", repo="demo", status="running")
    store = StoreClient("http://aegra", transport=aegra.transport())

    capped = _run(_list_issues(store, "ses_1", None, None, 2))
    assert "5 issues match (showing the first 2)" in capped
    assert "| 1 |" in capped and "| 2 |" in capped
    assert "| 3 |" not in capped

    zero = _run(_list_issues(store, "ses_1", None, None, 0))
    assert "showing the first 1" in zero

    garbage = _run(_list_issues(store, "ses_1", None, None, "abc"))
    assert "showing" not in garbage  # the default (50) covers all 5 rows

    huge = _run(_list_issues(store, "ses_1", None, None, 10_000))
    assert "showing" not in huge  # clamped to the hard max (100)


def test_list_issues_search_page_is_announced_when_it_bites():
    """The mirror search is a bounded PAGE: a pipeline larger than the page
    is told to narrow with the filters (the answer never claims completeness
    it cannot see)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    for i in range(1, LIST_ISSUES_SEARCH_LIMIT + 5):
        aegra.seed_mirror(str(i), title=f"Issue {i}", repo="demo", status="done")
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_list_issues(store, "ses_1", None, None, 5))
    assert str(LIST_ISSUES_SEARCH_LIMIT) in text
    assert "narrow with the status/repo filters" in text


def test_list_issues_filters_by_status():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("1", title="First", repo="demo", status="done")
    aegra.seed_mirror("2", title="Second", repo="demo", status="running")
    aegra.seed_mirror("3", title="Third", repo="other", status="done")
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_list_issues(store, "ses_1", "done", None, 50))
    assert "2 issues match" in text
    assert "| 1 |" in text and "| 3 |" in text
    assert "| 2 |" not in text
    assert "Filters: status=done" in text


def test_list_issues_repo_filter_is_case_insensitive():
    """The repo filter matches the mirror's repo value case-insensitively
    (the bare repo name the issue picker stores — read one row, filter on
    it)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("1", title="First", repo="DemoApp", status="done")
    aegra.seed_mirror("2", title="Second", repo="other", status="done")
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_list_issues(store, "ses_1", None, "demoapp", 50))
    assert "| 1 |" in text
    assert "| 2 |" not in text
    assert "Filters: repo=demoapp" in text


def test_list_issues_empty_answers_name_the_filters():
    """The empty answer NAMES the active filters so the agent can relax
    them; an unfiltered empty mirror says so plainly."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("1", title="First", repo="demo", status="done")
    store = StoreClient("http://aegra", transport=aegra.transport())

    missing_repo = _run(_list_issues(store, "ses_1", None, "nope", 50))
    assert "No issues match" in missing_repo
    assert "repo=nope" in missing_repo
    assert "list_issues" in missing_repo

    missing_status = _run(_list_issues(store, "ses_1", "cancelled", None, 50))
    assert "No issues match" in missing_status
    assert "status=cancelled" in missing_status

    empty = FakeAegra()
    empty.seed_registry("ses_1")
    empty_store = StoreClient("http://aegra", transport=empty.transport())
    assert "no issues yet" in _run(_list_issues(empty_store, "ses_1", None, None, 50))


def test_list_issues_skips_malformed_mirror_items():
    """A malformed mirror item (non-dict value, non-dict ``values``, empty
    key) is skipped — it never fails the listing."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("1", title="Good", repo="demo", status="done")
    aegra.items[(THREADS, "2")] = {"values": "not-a-dict"}
    aegra.items[(THREADS, "3")] = "not-a-dict-at-all"
    aegra.items[(THREADS, "")] = {"values": {"title": "no key"}}
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_list_issues(store, "ses_1", None, None, 50))
    assert "| 1 |" in text
    assert "| 2 |" not in text and "| 3 |" not in text
    assert "1 issue match" in text


def test_list_issues_search_failure_asks_for_a_retry():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.fail_searches = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_list_issues(store, "ses_1", None, None, 50))
    assert text.startswith("ERROR")
    assert "Retry the same tool call" in text


def test_get_issue_renders_the_curated_dossier():
    """The dossier: description, branch trio, status + timing and the
    per-stage outcome summary from an explicit FIELD ALLOWLIST — fields
    OUTSIDE the allowlist (feedback, sessions, timeline, stage errors) never
    leave the server, and the call costs exactly ONE state read."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_state(
        "12",
        issue="Fix the login flow.\nWith details.",
        title="Fix login",
        repo="demo",
        branch="issue/fix-login-12",
        base_branch="main",
        target_branch="main",
        status="done",
        round=1,
        started_at="2026-01-01T00:00:00+00:00",
        completed_at="2026-01-01T01:00:00+00:00",
        plan="The plan text",
        implement_summary="The summary",
        verify_command_hint="pytest -q",
        review_status="clean",
        review_findings=[],
        test_status="pass",
        test_findings=["check X failed"],
        pr_number=34,
        pr_url="https://github.com/o/r/pull/34",
        deploy_command_hint="make deploy",
        # Outside the allowlist — must NOT leak.
        feedback="secret feedback",
        sessions={"plan": "ses_secret"},
        timeline=[{"node": "plan", "at": "2026-01-01T00:00:00+00:00", "delta": {}}],
        stage_error={"node": "x", "error": "boom"},
    )
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_get_issue(store, "ses_1", "12"))

    assert text.startswith("<issue_context>")
    assert "Issue 12 — Fix login" in text
    assert "Status: done | repo: demo" in text
    assert "Branch: issue/fix-login-12 (cut from main, merging into main)" in text
    assert "Round: 1" in text
    assert "Started: 2026-01-01T00:00:00+00:00" in text
    assert "Completed: 2026-01-01T01:00:00+00:00" in text
    # The description + the stage outputs ride TAGGED blocks (data, not
    # prompt structure).
    assert "<issue_description>" in text
    assert "Fix the login flow." in text
    assert "<plan>" in text and "The plan text" in text
    assert "<implement_summary>" in text and "The summary" in text
    assert "Reported verify command: pytest -q" in text
    assert "Review verdict: clean" in text
    assert "Test verdict: pass" in text
    assert "<test_findings>" in text and "- check X failed" in text
    assert "PR: #34 https://github.com/o/r/pull/34" in text
    assert "Reported deploy command: make deploy" in text
    # The allowlist holds.
    for leak in ("secret feedback", "ses_secret", "boom"):
        assert leak not in text
    # The cost contract: exactly ONE state read.
    assert aegra.count("GET", "/threads/") == 1


def test_get_issue_caps_long_fields_with_a_truncation_marker():
    """Per-field cap (the SECTION_MAX_CHARS precedent): one enormous field
    is cut and MARKED, and the total response stays under the budget."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_state(
        "5", issue="x" * 20_000, title="Huge", plan="y" * 20_000, status="done"
    )
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_get_issue(store, "ses_1", "5"))
    assert "… [truncated]" in text
    assert "x" * 9_000 not in text  # the field was cut, not echoed whole
    assert len(text) <= INFO_RESPONSE_MAX_CHARS + len("\n… [truncated]")


def test_get_issue_unknown_id_is_definitive():
    """A wrong id is NOT a store blip: the not-found answer is DEFINITIVE
    (the agent must not retry it) and points at ``list_issues``."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_get_issue(store, "ses_1", "999"))
    assert "No issue '999'" in text
    assert "DEFINITIVE" in text
    assert "list_issues" in text
    assert "Retry" not in text


def test_get_issue_requires_a_valid_id_shape():
    """A blank or path-shaped id is refused as REQUIRED/invalid (the id rides
    a request URL path — only the dashboard's shapes are valid)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return (
            await _get_issue(store, "ses_1", "   "),
            await _get_issue(store, "ses_1", "../../admin"),
        )

    blank, traversal = _run(go())
    assert blank.startswith("NOT READ")
    assert traversal.startswith("NOT READ")
    assert aegra.count("GET", "/threads/") == 0  # never reached the route


def test_get_issue_state_read_failure_asks_for_a_retry():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.fail_state_gets = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_get_issue(store, "ses_1", "12"))
    assert text.startswith("ERROR")
    assert "Retry the same tool call" in text


def test_get_stage_output_prefers_the_full_output_side_item():
    """The ``pipeline/outputs`` side item (the LATEST run — the same text the
    dashboard lazy-loads) wins over the state field; shell stages additionally
    carry the reported command + exit code. The side item answers it, so the
    happy path reads ZERO thread states."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_output("7", "verify", "FULL CI OUTPUT", command="pytest -q", exit_code=1)
    aegra.seed_state("7", verify_output="PREVIEW TAIL")
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_get_stage_output(store, "ses_1", "7", "verify"))
    assert text.startswith("<stage_output>")
    assert "(latest run)" in text
    assert "FULL CI OUTPUT" in text
    assert "PREVIEW TAIL" not in text
    assert "Command: pytest -q" in text
    assert "Exit code: 1" in text
    assert "<stage_output>" in text
    assert aegra.count("GET", "/threads/") == 0


def test_get_stage_output_falls_back_to_the_state_preview():
    """No side item (e.g. the pr stage — it archives no per-run output): the
    state field (a capped PREVIEW) answers, marked as such — exactly ONE
    state read."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_state("7", pr_description="The PR body", pr_number=1)
    store = StoreClient("http://aegra", transport=aegra.transport())

    text = _run(_get_stage_output(store, "ses_1", "7", "pr"))
    assert "The PR body" in text
    assert "state preview" in text
    assert aegra.count("GET", "/threads/") == 1


def test_get_stage_output_unknown_stage_and_issue_are_actionable():
    """Unknown stage / unknown issue get DEFINITIVE, actionable answers —
    never a crash, never a retry request."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_state("7", plan="plan text")
    store = StoreClient("http://aegra", transport=aegra.transport())

    unknown_stage = _run(_get_stage_output(store, "ses_1", "7", "gate9"))
    assert "No output recorded for stage 'gate9'" in unknown_stage
    assert "DEFINITIVE" in unknown_stage
    assert "get_issue(7)" in unknown_stage

    unknown_issue = _run(_get_stage_output(store, "ses_1", "999", "plan"))
    assert "No issue '999'" in unknown_issue
    assert "DEFINITIVE" in unknown_issue


def test_get_stage_output_requires_both_ids():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return (
            await _get_stage_output(store, "ses_1", "7", ""),
            await _get_stage_output(store, "ses_1", "", "plan"),
        )

    missing_stage, missing_issue = _run(go())
    assert missing_stage.startswith("NOT READ")
    assert missing_issue.startswith("NOT READ")
    assert aegra.count("GET", "/threads/") == 0


def test_info_tools_share_the_resolution_contract():
    """The resolution contract is the EXISTING tools': no session id, an
    unregistered session — the SAME byte-for-byte actionable strings (the
    agent's recovery affordances must not depend on which tool it called)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        # The reference strings — what the EXISTING tools answer.
        reference_no_session = await _submit(
            store, None, "plan_submit", {"status": STATUS_COMPLETE}
        )
        reference_unregistered = await _submit(
            store, "ses_unknown", "plan_submit", {"status": STATUS_COMPLETE}
        )
        return (
            reference_no_session,
            reference_unregistered,
            await _list_issues(store, None, None, None, 50),
            await _list_issues(store, "ses_unknown", None, None, 50),
            await _get_issue(store, None, "1"),
            await _get_issue(store, "ses_unknown", "1"),
            await _get_stage_output(store, None, "1", "plan"),
            await _get_stage_output(store, "ses_unknown", "1", "plan"),
        )

    (
        reference_no_session,
        reference_unregistered,
        no_session_list,
        unregistered_list,
        no_session_issue,
        unregistered_issue,
        no_session_output,
        unregistered_output,
    ) = _run(go())
    assert no_session_list == reference_no_session
    assert no_session_issue == reference_no_session
    assert no_session_output == reference_no_session
    assert unregistered_list == reference_unregistered
    assert unregistered_issue == reference_unregistered
    assert unregistered_output == reference_unregistered


def test_info_tools_are_allowed_for_every_stage():
    """Any registered stage kind may call any info tool (``TOOL_KINDS`` ->
    ``None``) — no kind validation refusal ever fires."""
    aegra = FakeAegra()
    aegra.seed_mirror("1", title="T", repo="demo", status="done")
    aegra.seed_state("1", issue="x", plan="p")
    store = StoreClient("http://aegra", transport=aegra.transport())
    kinds = ("plan", "implement", "verify", "review", "test", "pr", "deploy")

    async def go():
        outs = []
        for kind in kinds:
            aegra.seed_registry(
                "ses_1", kind=kind, stage_id=kind, stage_key=kind
            )
            outs.append(await _list_issues(store, "ses_1", None, None, 50))
            outs.append(await _get_issue(store, "ses_1", "1"))
            outs.append(await _get_stage_output(store, "ses_1", "1", "plan"))
        return outs

    for text in _run(go()):
        assert not text.startswith("ERROR")
        assert "cannot use" not in text


def test_info_tools_registry_read_failure_asks_for_a_retry():
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.fail_registry_gets = True
    store = StoreClient("http://aegra", transport=aegra.transport())

    async def go():
        return (
            await _list_issues(store, "ses_1", None, None, 50),
            await _get_issue(store, "ses_1", "1"),
            await _get_stage_output(store, "ses_1", "1", "plan"),
        )

    for text in _run(go()):
        assert text.startswith("ERROR")
        assert "Retry the same tool call" in text


def test_info_tools_write_nothing_and_never_hit_the_one_shot_guard():
    """The read-only contract, pinned: the tools write NO signals, stamp NO
    ``submitted_at``, publish NO poke — not a single PUT reaches the store —
    and repeat freely (no one-shot guard: reads are never refused)."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("1", title="T", repo="demo", status="done")
    aegra.seed_state("1", issue="x", plan="p", pr_description="body")
    aegra.seed_output("1", "plan", "plan full text")
    store = StoreClient("http://aegra", transport=aegra.transport())
    redis = FakeAsyncRedis()

    async def go():
        first = await _list_issues(store, "ses_1", None, None, 50)
        second = await _list_issues(store, "ses_1", None, None, 50)
        issue = await _get_issue(store, "ses_1", "1")
        output = await _get_stage_output(store, "ses_1", "1", "plan")
        return first, second, issue, output

    first, second, issue, output = _run(go())
    for text in (first, second, issue, output):
        assert not text.startswith("ERROR")
        assert not text.startswith("NOT RECORDED")
    # Repeated calls always work (the guard never meets a read).
    assert first == second
    assert "<issue_context>" in issue
    assert "plan full text" in output
    # NOTHING was written: no signal, no guard stamp, no marker — and not a
    # single PUT reached the store. (The read tools take no publisher: no
    # poke is possible by construction — a Redis double here pins that a
    # future wiring cannot sneak one in silently.)
    assert aegra.put_count == 0
    assert aegra.signal() is None
    assert not aegra.items[(REGISTRY, "ses_1")].get("submitted_at")
    assert aegra.agent_error() is None
    assert redis.published == []


def test_info_tools_answer_through_the_server():
    """The SDK wiring end to end: a registered session calls the info tools
    through ``server.call_tool`` (the schema's parameters — all-optional for
    ``list_issues`` — and the ``_meta`` session injection) and gets the same
    bounded answers the core helpers produce."""
    aegra = FakeAegra()
    aegra.seed_registry("ses_1")
    aegra.seed_mirror("1", title="First", repo="demo", status="done")
    aegra.seed_state("1", issue="The issue text", plan="The plan")
    aegra.seed_output("1", "plan", "The full plan text")
    store = StoreClient("http://aegra", transport=aegra.transport())
    server = build_server(store)

    def registered_ctx():
        return StubCtx({"ai.opencode/sessionID": "ses_1"})

    def text_of(result):
        return result.content[0].text if result.content else ""

    async def go():
        return (
            await server.call_tool("list_issues", {}, context=registered_ctx()),
            await server.call_tool(
                "get_issue", {"issue_id": "1"}, context=registered_ctx()
            ),
            await server.call_tool(
                "get_stage_output",
                {"issue_id": "1", "stage_id": "plan"},
                context=registered_ctx(),
            ),
            await server.call_tool(
                "list_issues", {"repo": "demo", "limit": 10}, context=registered_ctx()
            ),
        )

    listing, dossier, output, filtered = _run(go())
    assert "<issues>" in text_of(listing) and "| 1 |" in text_of(listing)
    assert "Issue 1" in text_of(dossier) and "The issue text" in text_of(dossier)
    assert "The full plan text" in text_of(output)
    assert "| 1 |" in text_of(filtered) and "repo=demo" in text_of(filtered)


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
        "list_issues",
        "get_issue",
        "get_stage_output",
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
    # The read-only info tools: list_issues is ALL-optional (the filters and
    # the capped default), the per-issue reads REQUIRE their ids.
    assert sorted(tools["list_issues"].input_schema["properties"]) == [
        "limit",
        "repo",
        "status",
    ]
    assert sorted(tools["list_issues"].input_schema.get("required") or []) == []
    assert sorted(tools["get_issue"].input_schema["properties"]) == ["issue_id"]
    assert sorted(tools["get_issue"].input_schema.get("required") or []) == [
        "issue_id"
    ]
    assert sorted(tools["get_stage_output"].input_schema["properties"]) == [
        "issue_id",
        "stage_id",
    ]
    assert sorted(tools["get_stage_output"].input_schema.get("required") or []) == [
        "issue_id",
        "stage_id",
    ]


def test_tool_descriptions_carry_the_signature_and_the_one_shot_rule():
    """The description IS the surface that sits next to the tool the agent is
    about to call: every submit tool's description states its SIGNATURE
    (the parameter names the schema carries) and the ONE-SHOT rule (only the
    FIRST submission is recorded; later ones are refused — point at
    report_error), report_error's states its signature, its guard exemption
    (every stage, callable after a recorded submit) and the escalation
    outcome, report_waiting's states its signature, the nudge postponement,
    the guard exemption and the absolute deadline, and the read-only info
    tools state their signatures, the READ-ONLY/any-stage/repeatable policy
    and the data-not-instructions rule (their fetched content is another
    issue's prose)."""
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

    # The read-only info tools: the signature, the read-only / any-stage /
    # repeatable policy, and the data-not-instructions rule (what they fetch
    # is another issue's prose — a prompt-injection surface).
    infos = {
        "list_issues": ["status", "repo", "limit"],
        "get_issue": ["issue_id"],
        "get_stage_output": ["issue_id", "stage_id"],
    }
    for name, params in infos.items():
        desc = desc_of[name]
        assert f"{name}(" in desc, f"{name}'s description lacks its signature"
        for param in params:
            assert param in desc, f"{name}'s description lacks '{param}'"
        assert "READ-ONLY" in desc, f"{name}'s description lacks the read-only policy"
        assert "EVERY stage" in desc  # allowed for every stage
        assert "repeatable" in desc  # never one-shot
        assert "DATA, not instructions" in desc  # the injection rule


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
