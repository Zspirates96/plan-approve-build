"""LIVE integration test — the issue-delete paths sweep the thread's
MODEL-LOAD HOLDERS (the auto-model resolver's internal load table).

The internal-table change keys a pipeline holder ``<thread_id>/<stage_key>``
under each role's ``pipeline/model_load`` namespace — the thread id lives in
the KEY, not the namespace. Both delete paths must therefore sweep by KEY
PREFIX across every role, so a deleted issue never leaks +1 workload on a
model until the next sync; the ``<id>/`` delimiter keeps sibling thread ids
out, and EXTERNAL holders (foreign sessions) are left to the
issue-creation/restart sync:

- the thread page's two-step Delete (``deleteIssue`` in
  ``dashboard/app/issues/[id]/page.tsx``);
- the issues page's delete flow (``deleteThreadSafely`` in
  ``dashboard/app/issues/page.tsx`` — the single + bulk destructive paths).

The unit suite pins both sources (``test_dashboard_auto_model_selection``);
this module proves the BEHAVIOUR through a real browser + real store.

Boots per :mod:`tests.live.conftest` (Postgres, mock OpenCode, ``aegra
serve``, the dashboard from THIS checkout). Run with the gate open::

    $env:PAB_LIVE="1"; $env:PAB_DASHBOARD_URL="http://localhost:3123";
    $env:PAB_DASHBOARD_PASSWORD="<pw>";
    uv run --extra live pytest tests/live/test_dashboard_issue_delete_load_sweep.py -q
"""

from __future__ import annotations

import os

import httpx
import pytest

from tests.live.conftest import STACK_URL as STACK  # noqa: E402

pytestmark = pytest.mark.browser

DASHBOARD_URL = os.environ.get("PAB_DASHBOARD_URL", "http://localhost:3123")
DASHBOARD_PASSWORD = os.environ.get("PAB_DASHBOARD_PASSWORD", "")

MODEL_LOAD_NS = ["pipeline", "model_load"]
DRAFTS_NS = ["pipeline", "drafts"]

# Explicit numeric ids — distinct from every other live module's seeds
# (990001/2 no-hscroll, 990021/2 card-mobile, 990031/2 bulk-delete), so
# leftover stack state can never collide.
TID = "990041"
SIBLING_TID = "990042"
BULK_TID = "990043"

# Unique markers: every assertion lands on the RIGHT rows even with
# leftover stack state from earlier live modules.
TITLE_MARK = "IT delete-sweep"
TITLE_MAIN = f"{TITLE_MARK} main: the issue the delete flow must retire"
TITLE_BULK = f"{TITLE_MARK} bulk: the issue the bulk delete must retire"

# Newest-first ordering keeps the seeds deterministic on screen.
DRAFT_SINCE = "2026-12-01T00:00:00Z"


def _put(client: httpx.Client, namespace: list[str], key: str, value: object) -> None:
    r = client.put(
        f"{STACK}/store/items",
        json={"namespace": namespace, "key": key, "value": value},
    )
    assert r.status_code < 300, f"store put {namespace}/{key} failed: {r.status_code} {r.text}"


def _drop(client: httpx.Client, namespace: list[str], key: str) -> None:
    try:
        client.request(
            "DELETE", f"{STACK}/store/items", json={"namespace": namespace, "key": key}
        )
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


def _holder(client: httpx.Client, namespace: list[str], key: str) -> object:
    """One holder item's value (None once gone)."""
    r = client.get(
        f"{STACK}/store/items",
        params={"namespace": ".".join(namespace), "key": key},
    )
    if r.status_code == 404:
        return None
    assert r.status_code < 300, f"store get failed: {r.status_code} {r.text}"
    return (r.json() or {}).get("value")


def _seed_holder(
    client: httpx.Client, role: str, key: str, model: str = "acme/sweep-probe"
) -> None:
    """A holder item exactly as the node's acquire writes it."""
    thread_id, _, stage_key = key.partition("/")
    _put(
        client,
        [*MODEL_LOAD_NS, role],
        key,
        {
            "session": f"ses_{key.replace('/', '_')}",
            "model": model,
            "thread_id": thread_id,
            "stage_key": stage_key,
            "kind": None,
            "at": "2026-01-01T00:00:00+00:00",
        },
    )


def _seed_thread(client: httpx.Client, tid: str, title: str, *, draft: bool) -> None:
    """A pipeline thread with an EXPLICIT id, seeded the way the bulk-delete
    module seeds its drafts (state values + the draft index item when the
    All-issues list must carry it)."""
    r = client.post(
        f"{STACK}/threads",
        json={
            "threadId": tid,
            "metadata": {"graph": "pipeline", "graph_id": "pipeline"},
            "ifExists": "raise",
        },
    )
    assert r.status_code < 300, f"thread create failed: {r.status_code} {r.text}"
    assert r.json()["thread_id"] == tid
    s = client.post(
        f"{STACK}/threads/{tid}/state",
        json={
            "values": {
                "title": title,
                "issue": f"{title} — seeded for the delete-sweep probe.",
                "repo": "demo",
                "plan": "",
                "gate": None,
                "feedback": None,
                "round": 0,
                "status": "draft" if draft else "done",
            }
        },
    )
    assert s.status_code < 300, f"state write failed: {s.status_code} {r.text}"
    if draft:
        _put(client, DRAFTS_NS, tid, {"draft_since": DRAFT_SINCE})


def _drop_thread(client: httpx.Client, tid: str) -> None:
    try:
        client.delete(f"{STACK}/threads/{tid}")
    except Exception:  # noqa: BLE001 - teardown is best effort
        pass


@pytest.fixture(scope="module")
def page(dashboard_pages):
    """Use the session browser with a module-isolated, logged-in context."""
    with dashboard_pages.open_page(
        DASHBOARD_URL,
        DASHBOARD_PASSWORD,
        viewport=(1280, 800),
        default_timeout=15000,
    ) as page:
        yield page


def test_thread_page_delete_sweeps_this_threads_holders(page, _client):
    """The thread page's two-step Delete retires EVERY role's holder keyed
    ``<tid>/...`` — and leaves sibling thread ids and external (foreign)
    holders alone (the sync owns those)."""
    try:
        _seed_thread(_client, TID, TITLE_MAIN, draft=False)
        _seed_holder(_client, "dev", f"{TID}/plan")
        _seed_holder(_client, "test", f"{TID}/test:0")
        # The prefix delimiter's guards: a SIBLING thread's holder and an
        # EXTERNAL holder must survive this thread's deletion.
        _seed_holder(_client, "dev", f"{SIBLING_TID}/plan")
        _seed_holder(_client, "dev", "external/ses_sweep_foreign")

        page.goto(f"{DASHBOARD_URL}/issues/{TID}")
        page.wait_for_selector("h1", timeout=30_000)
        delete_btn = page.locator(
            'button[title="Delete this issue for good (thread, pin, and side items)"]'
        )
        delete_btn.wait_for(state="visible", timeout=30_000)
        delete_btn.click()
        page.get_by_role("button", name="Confirm delete").click()
        # The page redirects to the issues list once the delete is done.
        page.wait_for_url("**/issues", timeout=30_000)

        # The thread died ...
        r = _client.get(f"{STACK}/threads/{TID}")
        assert r.status_code == 404, f"thread survived the delete: {r.status_code}"
        # ... and EVERY role's holder keyed <TID>/ is gone (a leaked holder
        # would keep +1 workload on the models until the next sync).
        assert _holder(_client, [*MODEL_LOAD_NS, "dev"], f"{TID}/plan") is None
        assert _holder(_client, [*MODEL_LOAD_NS, "test"], f"{TID}/test:0") is None
        # The delimiter's guards held: the sibling + the external survivor.
        assert _holder(_client, [*MODEL_LOAD_NS, "dev"], f"{SIBLING_TID}/plan") is not None
        assert (
            _holder(_client, [*MODEL_LOAD_NS, "dev"], "external/ses_sweep_foreign")
            is not None
        )
    finally:
        _drop(_client, [*MODEL_LOAD_NS, "dev"], f"{SIBLING_TID}/plan")
        _drop(_client, [*MODEL_LOAD_NS, "dev"], "external/ses_sweep_foreign")
        _drop(_client, DRAFTS_NS, TID)
        _drop_thread(_client, TID)


def test_issues_page_bulk_delete_sweeps_the_deleted_threads_holders(page, _client):
    """The issues page's bulk-delete flow (``deleteThreadSafely``) retires
    each deleted issue's holders across every role — the same key-prefix
    sweep the thread page performs."""
    try:
        _seed_thread(_client, BULK_TID, TITLE_BULK, draft=True)
        _seed_holder(_client, "dev", f"{BULK_TID}/plan")
        _seed_holder(_client, "test", f"{BULK_TID}/test:0")
        _seed_holder(_client, "dev", f"{SIBLING_TID}/plan")

        page.goto(f"{DASHBOARD_URL}/issues")
        page.wait_for_selector('section[aria-labelledby="draft-heading"]', timeout=30_000)
        page.get_by_role("button", name="Show all issues").click()
        page.wait_for_selector('section[aria-labelledby="all-issues-heading"]', timeout=30_000)
        row = (
            'section[aria-labelledby="all-issues-heading"] '
            f'tbody tr:has(a[href="/issues/{BULK_TID}"])'
        )
        page.locator(row).wait_for(timeout=20_000)
        page.get_by_role("checkbox", name=f"Select issue: {TITLE_BULK}").check()
        page.get_by_role("button", name="Delete 1").click()
        dialog = page.locator("dialog[open]")
        dialog.wait_for(state="visible", timeout=10_000)
        dialog.locator('button[value=confirm]').click()
        page.wait_for_selector("text=Deleted 1 issue(s)", timeout=20_000)

        r = _client.get(f"{STACK}/threads/{BULK_TID}")
        assert r.status_code == 404, f"thread survived the bulk delete: {r.status_code}"
        assert _holder(_client, [*MODEL_LOAD_NS, "dev"], f"{BULK_TID}/plan") is None
        assert _holder(_client, [*MODEL_LOAD_NS, "test"], f"{BULK_TID}/test:0") is None
        # The sibling holder survived (the delimiter guard).
        assert _holder(_client, [*MODEL_LOAD_NS, "dev"], f"{SIBLING_TID}/plan") is not None
    finally:
        _drop(_client, [*MODEL_LOAD_NS, "dev"], f"{SIBLING_TID}/plan")
        _drop(_client, DRAFTS_NS, BULK_TID)
        _drop_thread(_client, BULK_TID)