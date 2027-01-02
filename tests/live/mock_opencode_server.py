"""Standalone mock OpenCode server for the LIVE integration tests.

Wraps :class:`tests.mock_opencode.MockOpenCode` (the in-process httpx
transport mock the unit suite uses) in a real HTTP server, so the pipeline
running inside a REAL Aegra server talks to it over the network — the
client code (URL building, auth, envelopes, timeouts) runs for real; only
the OpenCode server itself is faked.

Run it (from the repo root; ``--stack-url`` wires the signal bus — see the
docstring's THE SIGNAL BUS section and tests/live/conftest.py)::

    uv run python tests/live/mock_opencode_server.py --port 4100 --stack-url http://127.0.0.1:2097 --redis-url redis://localhost:6381/0

OpenCode API routes are delegated to ``MockOpenCode.handle`` verbatim.
Three CONTROL endpoints (underscore-prefixed so they never collide with
the OpenCode API) drive the tests:

- ``GET  /_mock/state``  — dump of everything the assertions read:
  sessions (prompts/responses per session), removed worktrees/branches,
  branch sets, worktree->branch map, shells, interrupts, active rules.
- ``POST /_mock/script`` — ``{"rules": [...]}`` replaces the reply
  scripting. A rule is ``{"contains": str, "ordinal": int, "response":
  str}``: it fires when the session's FIRST prompt (the template —
  round 2+ prompts are CONTINUE continuations) contains ``contains``
  AND the prompt being answered is the ``ordinal``-th (1-based) in that
  session. First match wins; no match falls through to
  ``MockOpenCode.default_respond``. An optional ``delay_secs`` (float) on
  a firing rule sleeps that long BEFORE answering — the agent's prompt POST
  stays in flight for the window, so the stage stays RUNNING while the
  dashboard inspects it (the shell rule's prompt-shaped twin; the sleep
  blocks this single-threaded mock for its duration — only script it when
  nothing else needs the mock during the window).
- ``POST /_mock/shell`` — ``{"rules": [...]}`` replaces the SHELL
  scripting (what the verify/deploy stages run via ``/api/shell`` and
  ``/api/session/{id}/shell``). A rule is ``{"command_contains": str,
  "exit": int, "output": str}``: it fires when the command CONTAINS
  ``command_contains``; first match wins; no match falls through to
  ``MockOpenCode.default_shell`` (the git plumbing keeps its real
  answers). An empty rules list clears the scripting. Two OPTIONAL
  firing-window fields make one-off failures scriptable (the pipeline's
  transient-retry / resume-marker tests need a command that fails a
  bounded number of times, then succeeds): ``times`` (int) — the rule
  fires for the FIRST N matching commands only; ``ordinal`` (int, 1-based)
  — the rule fires for the Nth matching command only. Both count every
  match (even ones the other window skips); rules without either field
  fire on every match, exactly as before. A THIRD optional field delays
  the reply: ``delay_secs`` (float) — the handler sleeps that long BEFORE
  answering, so the stage's blocking session-shell POST stays in flight
  for the window (the stale-in-flight dashboard tests need a stage that
  stays RUNNING while the browser inspects it). The sleep blocks this
  single-threaded mock for its duration — only script it when nothing
  else needs the mock during the window (the tests that do own the mock
  exclusively).
- ``POST /_mock/bus``   — ``{"verify_command": str|null, "deploy_command":
  str|null}``: scripts the commands the mocked implement/pr agents REPORT
  with their submit tools (the shell stages have no configured command any
  more — the nodes run exactly what the agents report). A key carrying
  ``null`` clears it (the shell stage then escalates loudly); keys the body
  omits keep their value; ``/_mock/reset`` restores the defaults ("make
  test" / "deploy-demo"). 400s when the bus is off (no ``--stack-url``).
- ``POST /_mock/fail``  — ``{"prompts": N, "shells": M}``: the next N agent
  prompts (or N session-shell commands) die like a crashed OpenCode server
  (hard-failure / stage_error escalation tests); the per-test reset zeroes both.
- ``POST /_mock/seed``   — ``{"branches": [...], "remote_branches": [...]}``
  seeds refs the pipeline did not cut (leftover branch families from earlier
  runs — the collision self-heal / restart sweep tests stage them here).
- ``POST /_mock/probe``  — ``{"unusable": ["provider/id", ...]}`` sets the
  models whose AVAILABILITY probe (``POST /api/experimental/generate/text``)
  fails (temporarily unavailable — the auto-model resolver skips them).
- ``POST /_mock/active`` — ``{"sessions": {sid: {"providerID": ..., "id":
  ...}}}`` injects sessions the IN-USE probe (``GET /api/session/active``)
  reports as RUNNING: both the session record (carrying the model — the
  resolver attributes it) and the running flag.
- ``POST /_mock/models`` — ``{"models": [{"providerID": ..., "id": ...,
  "name"?: ...}, ...]}`` scripts the REGISTERED model list ``GET
  /api/model`` answers (the Settings page's checkbox source via the
  dashboard proxy; empty by default).
- ``POST /_mock/pairing`` — ``{"supported": bool, "envelope": bool}``:
  scripts whether the server HAS the pairing API behind the session-link
  token exchange (``POST /api/pair`` minting a single-use code +
  ``GET /auth/connect/<code>`` redeeming it for a session token — issue #7);
  ``supported: false`` makes ``/api/pair`` answer 404, like a server without
  the pairing routes (the session-link fallback tests). ``envelope: true``
  wraps the pairing answers in the OpenCode ``{ data: ... }`` envelope the
  server uses on its session routes (the dashboard proxy unwraps it).
  Defaults: supported, bare answers; ``/_mock/reset`` restores both.
- ``POST /_mock/reset``  — clear all recorded state + rules (the
  per-test fixture calls it so tests never see each other's sessions).

``GET /health`` answers 200 for the boot scripts' readiness check.

THE SIGNAL BUS — agent stages report through pipeline MCP store items, so a
mock that only answered prompts would strand every stage in its signal wait
(the 2-hour ``DEFAULT_AGENT_TIMEOUT_SECS`` fallback cap). ``--stack-url`` (or ``$PAB_LIVE_STACK_URL``)
points the server at the Aegra stack carrying the bus: the mock's
``on_prompt`` hook then runs the unit suite's :class:`~mock_opencode.SignalBus`
(the MCP-server simulation) over the store HTTP API, so every mocked agent
reply becomes its stage's signal where the node polls it. The namespaces are
RELATIVE — the API user-scopes them exactly like the graph's ``user_scoped``,
landing the items where the nodes register (``pipeline/mcp/registry``) and
wait (``pipeline/mcp/signals/<thread_id>``). ``--redis-url`` adds the
best-effort Redis poke; without it the node degrades to its store-poll floor,
as designed.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import uvicorn

# Make the parent tests/ dir importable when run as a script
# (``python tests/live/mock_opencode_server.py``); pytest already puts
# both dirs on sys.path via its conftest handling.
_TESTS_DIR = Path(__file__).resolve().parent.parent
if str(_TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(_TESTS_DIR))

from mock_opencode import MockOpenCode, SignalBus  # noqa: E402
from plan_approve_build.mcp_signals import REGISTRY_NS, SIGNALS_NS  # noqa: E402


class HttpStore:
    """The ``SignalBus``'s store double over the Aegra store HTTP API.

    The sync ``get``/``put`` surface the bus uses, with the RELATIVE
    namespaces the graph writes under — the API user-scopes them to the
    authenticated identity (``anonymous`` under noop auth), landing the items
    exactly where the stage nodes register and wait. Store errors PROPAGATE
    (the bus's contract: a swallowed failure would strand the stage in its
    signal wait — the worst kind of test failure to diagnose)."""

    def __init__(self, stack_url: str, timeout: float = 10.0):
        self._base = stack_url.rstrip("/")
        self._client = httpx.Client(timeout=timeout)

    @staticmethod
    def _path(namespace) -> str:
        return ".".join(str(part) for part in namespace)

    def get(self, namespace, key: str):
        r = self._client.get(
            f"{self._base}/store/items",
            params={"key": key, "namespace": self._path(namespace)},
        )
        if r.status_code == 404:
            return None
        r.raise_for_status()
        # The bus reads ``item.value`` — a SimpleNamespace carries it.
        return SimpleNamespace(**r.json())

    def put(self, namespace, key: str, value: dict) -> None:
        r = self._client.put(
            f"{self._base}/store/items",
            json={"namespace": list(namespace), "key": key, "value": value},
        )
        r.raise_for_status()


def build_signal_bus(stack_url: str, redis_url: str | None = None) -> SignalBus:
    """The MCP-server simulation wired to the live stack's store.

    ``redis_url`` is optional and only adds the best-effort wake-up poke.
    Without it the node falls back to its store-polling cadence, as before.
    """
    redis_client = None
    if redis_url:
        import redis as redis_lib

        redis_client = redis_lib.Redis.from_url(redis_url)
    services = SimpleNamespace(
        store=HttpStore(stack_url),
        mcp_registry_ns=REGISTRY_NS,
        signals_ns=SIGNALS_NS,
        redis=redis_client,
    )
    return SignalBus(services)


def build_respond(mock: MockOpenCode, rules: list[dict]):
    """A ``respond`` hook implementing the rule matching (see module doc).

    An optional ``delay_secs`` (float) on a firing rule sleeps that long
    BEFORE answering — the agent's prompt POST stays in flight for the
    window, so the stage stays RUNNING while the dashboard inspects it (the
    shell rule's ``delay_secs`` for a stage that runs a command; this is the
    prompt-shaped twin — e.g. holding a restarted first stage open long
    enough for the page's poll cycle to observe the running rendering).
    The sleep blocks this single-threaded mock for its duration — only
    script it when nothing else needs the mock during the window (the
    caller owns the mock exclusively)."""

    def respond(text: str, session_id: str) -> str:
        sess = mock.sessions.get(session_id, {})
        prompts = sess.get("prompts") or []
        first = prompts[0] if prompts else text
        ordinal = len(prompts)  # the prompt just appended (1-based)
        for rule in rules:
            needle = rule.get("contains") or ""
            if needle and needle in first and rule.get("ordinal") == ordinal:
                delay = rule.get("delay_secs")
                if delay:
                    time.sleep(float(delay))
                return rule.get("response", "")
        return mock.default_respond(text, session_id)

    return respond


def build_shell_handler(mock: MockOpenCode, rules: list[dict]):
    """A ``shell_handler`` implementing the command scripting (see module doc).

    The mock's own dispatch falls through to ``default_shell`` when the
    handler answers ``None`` — so unmatched commands (the git plumbing) keep
    their real answers. Optional per-rule firing windows: ``times`` (first N
    matches fire) and ``ordinal`` (only the Nth match fires) — both count
    EVERY match, so a rule that falls through still consumes its window.
    Optional ``delay_secs``: a firing rule sleeps that long BEFORE answering
    (the caller's blocking POST stays in flight — the stage stays RUNNING for
    the window; see the module doc's warning about the single-threaded mock)."""

    counts: dict[int, int] = {}

    def handler(command, cwd):
        c = (command or "").strip()
        for index, rule in enumerate(rules):
            needle = rule.get("command_contains") or ""
            if not needle or needle not in c:
                continue
            counts[index] = counts.get(index, 0) + 1
            times = rule.get("times")
            if times is not None and counts[index] > times:
                continue  # the bounded schedule is burned — fall through
            ordinal = rule.get("ordinal")
            if ordinal is not None and counts[index] != ordinal:
                continue
            delay = rule.get("delay_secs")
            if delay:
                time.sleep(float(delay))
            return (rule.get("exit", 0), rule.get("output", ""))
        return None

    return handler


class MockServerApp:
    """Raw ASGI app: control endpoints + delegation to the mock."""

    def __init__(self, mock: MockOpenCode):
        self.mock = mock
        self.rules: list[dict] = []
        # Pairing state for the session-link token exchange (issue #7): the
        # outstanding single-use codes (code -> session token) and the
        # /_mock/pairing scripting knob.
        self.pairing_codes: dict[str, str] = {}
        self.pairing_supported = True
        self.pairing_envelope = False

    # -- control endpoints ----------------------------------------------------

    def _state(self) -> dict:
        m = self.mock
        return {
            "sessions": {
                sid: {
                    "prompts": s.get("prompts", []),
                    "responses": s.get("responses", []),
                    "directory": s.get("directory"),
                    "model": s.get("model"),
                }
                for sid, s in m.sessions.items()
            },
            "removed_worktrees": list(m.removed_worktrees),
            "removed_branches": list(m.removed_branches),
            "branches": sorted(m.branches),
            "remote_branches": sorted(m.remote_branches),
            "worktrees": list(m.worktrees),
            "worktree_branches": dict(m.worktree_branches),
            "worktree_names": list(m.worktree_names),
            "shells": {
                shid: {
                    "command": s.get("command"),
                    "session": s.get("session"),
                    "exit": s.get("exit"),
                    "output": s.get("output"),
                }
                for shid, s in m.shells.items()
            },
            "interrupts": list(m.interrupts),
            "rules": self.rules,
            # The auto-model probe state (the resolver's two probes):
            "model_probes": list(m.model_probes),
            "running_sessions": sorted(m.running_sessions),
            "unusable_models": sorted(m.unusable_models),
            "requests": list(m.requests),
            # The registered model list GET /api/model answers (the Settings
            # page's checkbox source):
            "models": [dict(x) for x in m.models],
            # The commands the mocked agents report (the signal bus's
            # defaults — /_mock/bus scripts them; null when the bus is off):
            "bus_commands": (
                {
                    "verify_command": m.signal_bus.verify_command,
                    "deploy_command": m.signal_bus.deploy_command,
                }
                if m.signal_bus is not None
                else None
            ),
        }

    def _reset(self) -> None:
        m = self.mock
        m.sessions = {}
        m.shells = {}
        m.shell_messages = {}
        m.prompt_messages = {}
        m.worktrees = []
        m.worktree_branches = {}
        m.worktree_names = []
        m.removed_worktrees = []
        m.removed_branches = []
        m.branches = set()
        m.remote_branches = set()
        m.interrupts = []
        m.fail_worktree_removal = False
        m.fail_branch_removal = False
        m.fail_prompts_remaining = 0
        m.fail_shells_remaining = 0
        m.commit_count = 1
        # The merge/pr rebase + force-push scripting knobs (the issue
        # lifecycle's additions): reset to the happy-path defaults so a
        # previous test's divergence scripting (or a recorded force-push)
        # never leaks into the next.
        m.behind_count = 0
        m.rebase_conflict = False
        m.force_pushes = []
        # The auto-model probe scripting (unusable models / running sessions /
        # the probe + request logs): reset so a previous test's load picture
        # never leaks into the next.
        m.unusable_models = set()
        m.model_probes = []
        m.running_sessions = set()
        m.requests = []
        # The registered model list (GET /api/model): reset to empty so a
        # previous test's scripted model set never leaks into the next.
        m.models = []
        # The pairing state (issue #7): outstanding codes cleared, support
        # and envelope shape restored so a previous test's scripting never
        # leaks into the next.
        self.pairing_codes = {}
        self.pairing_supported = True
        self.pairing_envelope = False
        # The signal bus's reported commands (what the mocked implement/pr
        # agents submit) reset to the defaults: a test that scripted a
        # custom one via /_mock/bus never leaks it into the next.
        if m.signal_bus is not None:
            m.signal_bus.verify_command = "make test"
            m.signal_bus.deploy_command = "deploy-demo"
        m.respond = None
        m.shell_handler = None
        self.rules = []

    def _set_rules(self, rules: list[dict]) -> None:
        self.rules = rules
        if rules:
            self.mock.respond = build_respond(self.mock, rules)
        else:
            self.mock.respond = None

    # -- ASGI entry ------------------------------------------------------------

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http":
            raise RuntimeError("mock server handles HTTP only")
        method = scope["method"]
        path = scope["path"]

        # control endpoints
        if path == "/health" and method == "GET":
            await self._send_json(send, 200, {"status": "ok"})
            return
        if path == "/_mock/state" and method == "GET":
            await self._send_json(send, 200, self._state())
            return
        if path == "/_mock/seed" and method == "POST":
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            self.mock.branches.update(payload.get("branches") or [])
            self.mock.remote_branches.update(payload.get("remote_branches") or [])
            await self._send_json(send, 200, {"ok": True})
            return
        if path == "/_mock/probe" and method == "POST":
            # Availability-probe scripting: these models' generate/text
            # one-shot fails (temporarily unavailable — the auto-model
            # resolver skips them for this resolution).
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            unusable = payload.get("unusable") or []
            if not isinstance(unusable, list):
                await self._send_json(send, 400, {"error": "unusable must be a list"})
                return
            self.mock.set_unusable(*[str(item) for item in unusable])
            await self._send_json(send, 200, {"ok": True, "unusable": sorted(self.mock.unusable_models)})
            return
        if path == "/_mock/active" and method == "POST":
            # In-use-probe scripting: inject sessions the active-session
            # listing reports as RUNNING — both the session record (carrying
            # the model, so the resolver can attribute it) and the flag.
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            sessions = payload.get("sessions") or {}
            if not isinstance(sessions, dict):
                await self._send_json(send, 400, {"error": "sessions must be an object"})
                return
            for sid, model in sessions.items():
                self.mock.sessions[str(sid)] = {
                    "prompts": [],
                    "responses": [],
                    "env": {},
                    "model": model,
                }
                self.mock.mark_running(str(sid))
            await self._send_json(send, 200, {"ok": True, "sessions": sorted(self.mock.running_sessions)})
            return
        if path == "/_mock/models" and method == "POST":
            # Registered-model scripting: GET /api/model answers THIS list (the
            # Settings page's checkbox source via the dashboard proxy). Body
            # {"models": [{"providerID": ..., "id": ..., "name"?: ...}, ...]} —
            # an empty list clears it (the default). Tests script the set they
            # curate into the priority list.
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            models = payload.get("models") or []
            if not isinstance(models, list):
                await self._send_json(send, 400, {"error": "models must be a list"})
                return
            cleaned: list[dict] = []
            for item in models:
                if not isinstance(item, dict):
                    continue
                provider = item.get("providerID")
                model_id = item.get("id")
                if not isinstance(provider, str) or not isinstance(model_id, str):
                    continue
                entry: dict = {"providerID": provider, "id": model_id}
                if isinstance(item.get("name"), str):
                    entry["name"] = item["name"]
                cleaned.append(entry)
            self.mock.set_models(*cleaned)
            await self._send_json(send, 200, {"ok": True, "models": self.mock.models})
            return
        if path == "/_mock/pairing" and method == "POST":
            # Pairing-support scripting: /api/pair answers 404 when OFF (the
            # session-link fallback — a server without the pairing API).
            # The per-test reset restores support.
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            supported = payload.get("supported", True)
            if not isinstance(supported, bool):
                await self._send_json(
                    send, 400, {"error": "supported must be a boolean"}
                )
                return
            envelope = payload.get("envelope", False)
            if not isinstance(envelope, bool):
                await self._send_json(
                    send, 400, {"error": "envelope must be a boolean"}
                )
                return
            self.pairing_supported = supported
            self.pairing_envelope = envelope
            await self._send_json(
                send,
                200,
                {
                    "ok": True,
                    "supported": self.pairing_supported,
                    "envelope": self.pairing_envelope,
                },
            )
            return
        if path == "/_mock/reset" and method == "POST":
            self._reset()
            await self._send_json(send, 200, {"ok": True})
            return
        if path == "/_mock/fail" and method == "POST":
            # Hard-failure scripting: the NEXT N agent prompts (or the next N
            # session-shell commands) die like a crashed OpenCode server —
            # the stage's hard-failure (stage_error escalation) tests. The
            # failed prompt/command is NOT recorded (the real server dies
            # before answering). ``{"prompts": 1, "shells": 0}`` — either key
            # optional; the per-test reset zeroes both.
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            self.mock.fail_prompts_remaining = int(payload.get("prompts") or 0)
            self.mock.fail_shells_remaining = int(payload.get("shells") or 0)
            await self._send_json(
                send,
                200,
                {
                    "ok": True,
                    "prompts": self.mock.fail_prompts_remaining,
                    "shells": self.mock.fail_shells_remaining,
                },
            )
            return
        if path == "/_mock/script" and method == "POST":
            body = await self._read_body(receive)
            try:
                rules = (json.loads(body) if body else {}).get("rules", [])
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            if not isinstance(rules, list):
                await self._send_json(send, 400, {"error": "rules must be a list"})
                return
            self._set_rules(rules)
            await self._send_json(send, 200, {"ok": True, "rules": len(rules)})
            return
        if path == "/_mock/shell" and method == "POST":
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            rules = payload.get("rules", [])
            if not isinstance(rules, list):
                await self._send_json(send, 400, {"error": "rules must be a list"})
                return
            if rules:
                self.mock.shell_handler = build_shell_handler(self.mock, rules)
            else:
                self.mock.shell_handler = None
            await self._send_json(send, 200, {"ok": True, "rules": len(rules)})
            return
        if path == "/_mock/bus" and method == "POST":
            # The commands the mocked implement/pr agents REPORT with their
            # submit tools (the shell stages have no configured command any
            # more): scripts the signal bus's defaults. A key carrying
            # ``null`` clears it (the shell stage then escalates loudly);
            # keys the body omits keep their value. ``/_mock/reset``
            # restores the defaults.
            body = await self._read_body(receive)
            try:
                payload = json.loads(body) if body else {}
            except json.JSONDecodeError:
                await self._send_json(send, 400, {"error": "invalid JSON"})
                return
            if self.mock.signal_bus is None:
                await self._send_json(
                    send,
                    400,
                    {"error": "no signal bus (the server started without --stack-url)"},
                )
                return
            for key in ("verify_command", "deploy_command"):
                if key in payload:
                    value = payload[key]
                    setattr(self.mock.signal_bus, key, None if value is None else str(value))
            bus = self.mock.signal_bus
            await self._send_json(
                send,
                200,
                {
                    "ok": True,
                    "verify_command": bus.verify_command,
                    "deploy_command": bus.deploy_command,
                },
            )
            return

        # OpenCode pairing (the dashboard's session-link token exchange,
        # issue #7): POST /api/pair mints a single-use code, GET
        # /auth/connect/<code> redeems it for a session token (the real
        # server answers JSON when the request does not accept HTML — the
        # dashboard proxy always does). /_mock/pairing scripts the server
        # WITHOUT the pairing routes (404) and the ``{ data: ... }`` envelope
        # shape. These MUST be checked before the delegation below —
        # MockOpenCode has no such routes.
        if path == "/api/pair" and method == "POST":
            if not self.pairing_supported:
                await self._send_json(send, 404, {"error": "not found"})
                return
            # The real server requires Basic auth here; the mock never
            # learns a password to check, but keeps the 401 shape for a
            # request carrying no credentials at all.
            if not any(
                k.decode("latin-1").lower() == "authorization"
                and v.decode("latin-1").lower().startswith("basic ")
                for k, v in scope["headers"]
            ):
                await self._send_json(send, 401, {"error": "UnauthorizedError"})
                return
            code = f"pair-{uuid.uuid4().hex}"
            self.pairing_codes[code] = f"ses-token-{uuid.uuid4().hex}"
            pair_answer: dict = {"code": code, "expires_in": 300}
            if self.pairing_envelope:
                pair_answer = {"data": pair_answer}
            await self._send_json(send, 200, pair_answer)
            return
        m_pair = re.fullmatch(r"/auth/connect/([^/]+)", path)
        if m_pair and method == "GET":
            # Single-use: an unknown (or already-redeemed) code is 401,
            # exactly like the real server's "expired or already used".
            token = self.pairing_codes.pop(m_pair.group(1), None)
            if token is None:
                await self._send_json(
                    send, 401, {"error": "Pairing link expired or already used"}
                )
                return
            connect_answer: dict = {"token": token}
            if self.pairing_envelope:
                connect_answer = {"data": connect_answer}
            await self._send_json(send, 200, connect_answer)
            return

        # OpenCode API — delegate to the mock (same routing the unit
        # suite exercises, over real HTTP).
        body = await self._read_body(receive)
        headers = {
            k.decode("latin-1"): v.decode("latin-1") for k, v in scope["headers"]
        }
        url = f"http://mock{path}"
        if scope["query_string"]:
            url += "?" + scope["query_string"].decode("latin-1")
        request = httpx.Request(method, url, headers=headers, content=body)
        try:
            response = self.mock.handle(request)
        except Exception as exc:  # noqa: BLE001 - surface as a 500 to the client
            response = httpx.Response(500, json={"error": str(exc)})
        out_headers = [(k.encode("latin-1"), v.encode("latin-1")) for k, v in response.headers.multi_items()]
        await send(
            {
                "type": "http.response.start",
                "status": response.status_code,
                "headers": out_headers,
            }
        )
        await send({"type": "http.response.body", "body": response.content})

    # -- helpers ------------------------------------------------------------------

    @staticmethod
    async def _read_body(receive) -> bytes:
        body = b""
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                break
            body += message.get("body", b"")
            if not message.get("more_body", False):
                break
        return body

    @staticmethod
    async def _send_json(send, status: int, payload: dict) -> None:
        data = json.dumps(payload).encode("utf-8")
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(data)).encode("ascii")),
                ],
            }
        )
        await send({"type": "http.response.body", "body": data})


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=4100)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--project-dir", default="/repo/demo")
    parser.add_argument(
        "--stack-url",
        default=os.environ.get("PAB_LIVE_STACK_URL", ""),
        help="Aegra stack URL whose store carries the MCP signal bus "
        "(default: $PAB_LIVE_STACK_URL). Without it the bus stays OFF and "
        "every agent stage waits for a report that never arrives.",
    )
    parser.add_argument(
        "--redis-url",
        default=os.environ.get("PAB_LIVE_REDIS_URL", ""),
        help="Optional Redis URL for best-effort signal-bus wake-ups. The "
        "store marker remains the source of truth; unset uses store polling. "
        "(default: $PAB_LIVE_REDIS_URL).",
    )
    args = parser.parse_args()
    mock = MockOpenCode(project_dir=args.project_dir)
    if args.stack_url:
        bus = build_signal_bus(args.stack_url, args.redis_url or None)
        # Keep the bus reference: the /_mock/bus control scripts the
        # commands the mocked agents report through it.
        mock.signal_bus = bus
        mock.on_prompt = bus.report
    else:
        print(
            "WARNING: no --stack-url — the signal bus is OFF; agent stages "
            "will wait for MCP reports that never arrive.",
            file=sys.stderr,
        )
    app = MockServerApp(mock)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
