"""LIVE integration tests — auto-model session tracking and live metadata.

These tests exercise the surfaces that only a RUNNING system proves:

- a real graph run publishes its resolved model on the store's session
  tracking item before the stage returns;
- the thread page's metadata row prefers that live tracked model over an
  older completed ``stage_models`` entry.

The auto-model resolver's selection and probe contracts are covered by
``tests/live/test_auto_model_live.py``; this module keeps only the tracking /
metadata surfaces that survived removal of the degraded-load warning banner.

Boots per :mod:`tests.live.conftest`. Run with the gate open::

    $env:PAB_LIVE="1"; $env:PAB_DASHBOARD_URL="http://localhost:3123";
    $env:PAB_DASHBOARD_PASSWORD="<pw>";
    uv run --with playwright pytest tests/live/test_auto_model_tracking_live.py -q
"""

from __future__ import annotations

import os
import time
from datetime import datetime

import httpx
import pytest

from tests.live.conftest import STACK_URL as STACK

DASHBOARD_URL = os.environ.get("PAB_DASHBOARD_URL", "http://localhost:3123")
DASHBOARD_PASSWORD = os.environ.get("PAB_DASHBOARD_PASSWORD", "")

PINS_NS = ["pipeline", "pins"]
META_NS = ["pipeline", "meta"]
SESSIONS_NS = ["pipeline", "sessions"]

MODEL_A = "acme/auto-a"
MODEL_B = "acme/beta"
LIVE_MODEL = "acme/live-in-use"
OLD_MODEL = "acme/completed-earlier"


def _put(client: httpx.Client, namespace: list[str], key: str, value: object) -> None:
    r = client.put(
        f"{STACK}/store/items",
        json={"namespace": namespace, "key": key, "value": value},
    )
    assert r.status_code < 300, f"store put {namespace}/{key} failed: {r.status_code} {r.text}"


def _get(client: httpx.Client, namespace: list[str], key: str) -> object:
    r = client.get(
        f"{STACK}/store/items",
        params={"namespace": ".".join(namespace), "key": key},
    )
    if r.status_code == 404:
        return None
    assert r.status_code < 300, f"store get {namespace}/{key} failed: {r.status_code} {r.text}"
    return (r.json() or {}).get("value")


def _delete(client: httpx.Client, namespace: list[str], key: str) -> None:
    try:
        client.request(
            "DELETE",
            f"{STACK}/store/items",
            json={"namespace": namespace, "key": key},
        )
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _delete_thread(client: httpx.Client, tid: str) -> None:
    try:
        r = client.delete(f"{STACK}/threads/{tid}")
        if r.status_code >= 400:
            rr = client.get(f"{STACK}/threads/{tid}/runs")
            for run in rr.json() if rr.status_code < 300 else []:
                client.post(f"{STACK}/threads/{tid}/runs/{run['run_id']}/cancel")
            time.sleep(1)
            client.delete(f"{STACK}/threads/{tid}")
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _auto_config(name: str) -> dict:
    return {
        "name": name,
        "stages": [
            {"id": "plan", "kind": "plan", "work": {"model": "auto"}},
            {"id": "gate1", "kind": "gate"},
        ],
    }


def _create_thread(client: httpx.Client) -> str:
    """Create a thread with BOTH graph metadata keys this Aegra version needs
    before a seeded state write is accepted."""
    r = client.post(
        f"{STACK}/threads",
        json={"metadata": {"graph": "pipeline", "graph_id": "pipeline"}},
    )
    assert r.status_code < 300, f"thread create failed: {r.status_code} {r.text}"
    return r.json()["thread_id"]


@pytest.fixture(scope="module")
def page(dashboard_pages):
    """One logged-in browser page for the module, taken from the SHARED
    session browser (conftest's ``dashboard_pages``). FAILS (never skips)
    without Playwright, the dashboard password, or a reachable dashboard —
    the shared session's own gate.

    This module must NOT start its own ``sync_playwright()`` driver: once any
    earlier browser module has the session driver alive, its greenlet bridge
    keeps an asyncio loop running on the main thread, and a second synchronous
    driver raises "Playwright Sync API inside the asyncio loop". Sharing the
    session browser (module-isolated context, same as every other dashboard
    live module) is the pattern the live conftest standardized on."""
    with dashboard_pages.open_page(
        DASHBOARD_URL,
        DASHBOARD_PASSWORD,
        viewport=(1280, 800),
        default_timeout=20_000,
    ) as pg:
        yield pg


@pytest.fixture
def cleanup(_client: httpx.Client):
    """Track created threads and store items for teardown."""
    threads: list[str] = []
    items: list[tuple[list[str], str]] = []
    yield threads, items
    for tid in threads:
        _delete_thread(_client, tid)
        for namespace, key in [
            (PINS_NS, tid),
            ([*SESSIONS_NS, tid], "plan"),
        ]:
            _delete(_client, namespace, key)
    _delete(_client, META_NS, "models")
    for namespace, key in items:
        _delete(_client, namespace, key)


def test_real_agent_run_publishes_the_resolved_model_to_tracking(
    stack, _client: httpx.Client, cleanup
) -> None:
    """A real graph run's auto resolution reaches the REAL store on the
    session-tracking item before the stage returns: the dashboard can render
    the model in use without waiting for checkpointed state."""
    threads, items = cleanup
    _put(_client, META_NS, "models", {"models": [MODEL_A, MODEL_B]})
    items.append((META_NS, "models"))
    tid = stack.create_thread()
    threads.append(tid)
    config_name = f"it-auto-model-tracking-{tid}"
    config = stack.put_config(config_name, _auto_config(config_name)["stages"])

    stack.start(
        tid,
        "Tracking publishes the resolved model",
        config_name=config_name,
        config=config,
    )
    assert stack.interrupt_kind(tid) == "gate1"
    values = stack.values(tid)
    tracked = _get(_client, [*SESSIONS_NS, tid], "plan")
    assert isinstance(tracked, dict), tracked
    assert tracked["session"] == values["sessions"]["plan"]
    assert tracked["role"] == "dev"
    assert tracked["model"] == MODEL_A
    datetime.fromisoformat(tracked["at"])  # parseable ISO-8601


def test_metadata_row_prefers_the_live_tracked_model(
    stack, _client: httpx.Client, cleanup, page
) -> None:
    """The header's model row merges sources: a newer live tracking item beats
    an older completed ``stage_models`` entry (the exact lag the issue saw)."""
    threads, items = cleanup
    tid = _create_thread(_client)
    threads.append(tid)
    _put(
        _client,
        [*SESSIONS_NS, tid],
        "plan",
        {
            "session": "ses-live",
            "role": "dev",
            "model": LIVE_MODEL,
            "at": "2026-12-21T12:00:00+00:00",
        },
    )
    r = _client.post(
        f"{STACK}/threads/{tid}/state",
        json={
            "values": {
                "title": "Live model metadata",
                "issue": "Seed the metadata merge.",
                "repo": "demo",
                "status": "done",
                "stage_models": {
                    "plan": {"model": OLD_MODEL, "at": "2026-01-01T00:00:00+00:00"}
                },
                "timeline": [],
            }
        },
    )
    assert r.status_code < 300, r.text

    page.goto(f"{DASHBOARD_URL}/issues/{tid}")
    strip = page.locator("div.flex.flex-wrap.items-baseline").first
    strip.wait_for(state="visible", timeout=30_000)
    page.wait_for_function(
        """(model) => document.body.innerText.includes(model)""",
        arg=LIVE_MODEL,
        timeout=20_000,
    )
    text = strip.inner_text()
    assert LIVE_MODEL in text, text
    assert OLD_MODEL not in text, text
    running = page.locator("span[title*='is running on']")
    assert running.count() == 1
    assert running.get_attribute("title") == "Model the plan stage is running on"
