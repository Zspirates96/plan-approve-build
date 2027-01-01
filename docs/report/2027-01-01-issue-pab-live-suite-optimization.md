# Live-suite optimization report — 2027-01-01

## Scope and measurement status

- Branch: `issue/pab-live-suite-optimization-9`
- Base commit measured for collection: `8063c8df237c731da0543940c45ac1c8cb57ac7a`
- Environment: Windows 11 build 10.0.26300 SP0, CPython 3.13.18, uv 0.14.0, Docker 29.9.3
- Current collection: **60 live test modules, 320 tests**
- Historical comparison: `docs/report/2026-12-21-issue-47-live-test-duration.md` measured 50 modules / 261 tests in **1129.97 s** with the optional kill stack booted.

The isolated Aegra/mock/dashboard endpoints were not running in this implementation environment, so no new full-suite wall time or per-test duration table is claimed. The commands below are the measurement procedure for the verify/full-validation stage; the historical report remains the only checked-in measured baseline.

```powershell
$env:PAB_LIVE="1"
$env:PAB_DASHBOARD_URL="http://localhost:3123"
$env:PAB_DASHBOARD_PASSWORD="<pw>"

# Fast iteration tier (excludes 4 slow-window tests and 1 watchdog test).
uv run --extra live pytest tests/live -m "not slow_window and not watchdog" -q --durations=0

# Full final-validation tier.
uv run --extra live pytest tests/live -q --durations=0
```

Collection evidence from this change:

| Selection | Count |
| --- | ---: |
| All live tests | 320 |
| `browser and not api` (pure browser modules) | 219 |
| `slow_window` | 4 |
| `watchdog` | 1 |
| `local` | 12 |
| `api` | 13 |

## What was slow

The historical measurement remains the useful profile: four deliberate 40–60 second shell windows consumed about 192 seconds; 33 module-scoped browser boots/login setups consumed about 50 seconds; one module's 350-item filler seed plus delete consumed about 76 seconds; the mock signal bus had no Redis client and therefore degraded every agent stage to the ~2-second store poll; newer MCP modules repeatedly started Uvicorn/OpenCode processes; and queue tests repeatedly drained the whole thread namespace.

The suite has since grown from 50 to 60 modules, including heavier local-process and dashboard tests. The optimizations below target those demonstrated costs without parallelizing against the shared stack.

## Changes

### Dependency and suite classification

- Added the optional `live` dependency group containing Playwright and documented `uv run --extra live ...`.
- Registered `stack`, `browser`, `api`, `local`, `slow_window`, and `watchdog` pytest markers and applied them: the conftest hook adds `stack` to every shared-stack item, the 37 browser modules carry `browser`, the two HTTP-only dashboard modules and the two merged tie-break tests carry `api`, the three standalone probes carry `local`, and the platform-kill module carries `watchdog`.
- Shared-stack tests now require `PAB_LIVE=1` plus healthy stack/mock endpoints. Local probes require only `PAB_LIVE=1`.
- Marked the real-git, Compose-contract, and runtime-MCP-injection modules as local. The Compose probe skips cleanly when Docker is unavailable.
- Split dashboard reachability/password validation from the optional Playwright requirement. HTTP-only dashboard modules no longer import Playwright.

### Browser and process reuse

- Added one session-scoped Playwright driver/browser and a module-isolated, logged-in context factory. All 37 browser modules now use it while retaining separate context storage and module-local seeds.
- Warm the safe `/issues/new`, `/pipeline`, and `/settings` routes once per session.
- Reused the stateless Uvicorn MCP server across each MCP guard/info module instead of starting it per test.
- Reused one OpenCode process for the runtime-injection module while keeping a fresh worktree location and pipeline MCP app per test; each test removes its location-scoped registry entries before teardown.

### Fixed real-time and polling costs

- Reduced the four deliberate shell windows from 60/40/40/45 seconds to 15 seconds each and added explicit in-flight assertions (the blocking `/runs/wait` helper thread must still be alive, and the run must not have errored) so a shortened window cannot silently become a completed-state test.
- Replaced the 350-item sequential filler seed/delete loops with an 8-worker bounded pool while preserving newest-first ordering and deterministic cleanup.
- Added optional `--redis-url` support to the mock OpenCode signal bus. The documented fast recipe uses an isolated Redis for event wake-ups while keeping `REDIS_BROKER_ENABLED=false`; store polling remains the fallback.
- Replaced the 22-second / 12-second / 11.5-second attention-sound waits with one 10.5-second production poll interval.
- Moved shared server-role and agent-timeout seeds to a session fixture; per-test `stack` setup now resets only mutable mock state. Modules that temporarily replace a registry entry (e.g. the session-link token password probe) restore the invariant instead of deleting it.
- Replaced ten whole-namespace queue drains with one module-level drain plus explicit per-test thread/queue/pin cleanup and a per-test reset of the `queue_concurrency` / `queue_paused` settings, preserving the old "default slot count, dispatching unpaused" guarantee.

### Coverage audit and cleanup

- Merged the two narrow queue numeric-tie-break tests into the API-contract section of `tests/live/test_dashboard_queue_page.py` and removed the small standalone module. Collection coverage remains 320 because both tests were retained. Their rank assertions are RELATIVE (the two seeded items must precede each other in the shared comparator's order): the standalone module cleared the whole queue namespace to make positions 1/2 absolute, but the merged module's later tests depend on its seeded rows, so the tie-break tests only pin the items' internal order.
- Renamed duplicated stale-counter tests to identify the dashboard route versus CLI allocator boundary.
- Renamed the table-wrap sanitization test so it is distinct from the node-output escaping-hook test.
- Kept all legacy/compatibility coverage, including release-flag, reject-target purge, legacy pin, legacy truncated-item, and legacy merge-alias tests.
- Kept `tests/live/test_dashboard_queue_page.py`; despite its historical name, it tests the consolidated `/issues` queue sections rather than an obsolete `/queue` implementation.

## Validation performed here

- `uv run pytest -q` — **587 passed, 323 skipped** (live tests skipped by the opt-in gate).
- `uv run pytest tests/live --collect-only -q` — **320 tests collected**, no errors.
- `PAB_LIVE=1` local classification check with the shared stack stopped:
  - real-git self-heal + Compose contract: **7 passed**
  - runtime MCP injection: **5 passed**
- HTTP-only dashboard gate check with Playwright absent from the base environment: passed without importing Playwright.
- `uv run --extra live python -c "import playwright"` — the optional live extra resolves.

## Remaining verification

The 25%-below-baseline acceptance threshold and repeated-run timing stability must be measured against the isolated recipe above. The expected deterministic reductions are at least 125 seconds from the shortened shell windows alone, before browser/process reuse, Redis wake-ups, bounded filler writes, reduced queue drains, and shared-fixture seeding are counted.
