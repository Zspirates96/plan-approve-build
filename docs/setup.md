# Setup

Everything needed to take **plan-approve-build** from a fresh clone to a
running dev / testing / production deployment: the Python environment, the
OpenCode configuration (MCP servers, agent skills, CodeGraph), the pipeline
server, the dashboard, the queue worker, both test suites, and the per-server
one-time ops.

**Doc convention**: every section pairs a high-level **"Why"** paragraph (for
humans) with the machine-readable **"Details"** (exact commands, file paths,
config). The system's mechanics live in [architecture.md](architecture.md);
this document is the single place to go to get the whole thing running.

- Product description + table of contents: [../README.md](../README.md)
- System reference: [architecture.md](architecture.md)

These instructions target **OpenCode** as the coding agent and assume a POSIX
shell unless a block is marked `powershell`.

## 1. Python environment (uv)

### Why

The pipeline is a Python package plus a web UI. [uv](https://docs.astral.sh/uv/)
manages the virtual environment and the locked dependencies, so a clone becomes
a runnable environment with one command — and the container build uses the same
lockfile, so what you test locally is what ships.

### Details

- **Dependencies**: `aegra-api` + `aegra-cli` (the self-hosted Agent Protocol
  server and its CLI — the open-source replacement for LangSmith Deployments),
  `langgraph` (the graph library Aegra runs), `langgraph-sdk` (the client the
  CLI and the dashboard use — Aegra is SDK-compatible), `mcp` (the pipeline MCP
  server), `langchain` / `langchain-anthropic` (the agent tooling), `httpx`
  (the HTTP clients), `redis` (the event bus's wake-up layer), `uvicorn` (the
  MCP server's HTTP layer), and `pytest` + `pytest-timeout` (the test runner)
  are the direct dependencies — every other package is pinned transitively in
  `uv.lock`. The optional `live` extra adds Playwright
  for browser-backed live tests; install it with `uv sync --extra live` (or run
  pytest with `--extra live`).
- **Python**: `requires-python = ">=3.12"` — local dev uses 3.13 (pinned in
  `.python-version`; the machine default is a free-threaded 3.14 build, which
  was avoided for wheel compatibility). The lower bound matches the
  aegra-generated Dockerfile base (`python:3.12-slim`): with `>=3.13` the
  in-container uv sync downloads a managed interpreter whose path doesn't exist
  in the final image, and the container crash-loops.
- **Files**: `pyproject.toml` and `uv.lock` (both committed)

Restore and run:

```sh
uv sync          # creates .venv (if missing) and installs the locked dependencies
uv run python    # run inside the project environment
```

Add a dependency:

```sh
uv add <package>
```

**Windows note — venv creation can fail (Defender vs. uv)**: on Windows with
antivirus real-time scanning (here: Windows Defender), `uv venv` — or the
venv-creation step of `uv sync` — can fail intermittently with:

```text
error: Failed to update Windows PE resources: ...\Temp\.tmpXXXX\uv-trampoline-NNNN.exe
  Caused by: The system cannot open the device or file specified. (os error -2147024786)
```

Known issue: the AV scanner races with uv's exclusive re-open of the trampoline
exe it just wrote ([astral-sh/uv#20792](https://github.com/astral-sh/uv/issues/20792)).
Workaround — pre-create the venv with the stdlib `venv` module (no trampolines
involved), then let uv install into it:

```powershell
py -3.13 -m venv .venv
uv sync
```

## 2. OpenCode configuration (project)

### Why

The agents that do the work run on **OpenCode servers**, and the configuration
they need splits in two: the documentation MCP servers travel with the clone
in `opencode.json`, while the runtime toolchain — the pipeline's reporting MCP
server, the browser-automation MCP server, and the CodeGraph index — is
injected into each issue's worktree at provisioning, so no agent ever waits
on a manual registration step. A correctly configured `opencode.json` means
anyone who opens the repo can look things up immediately; a broken injection
means agents that cannot drive a browser or — worst — cannot report their
stage's result and time out.

### Details

The project config is `opencode.json` at the repo root (committed; OpenCode
hot-reloads it on save — no restart needed). It carries ONLY the two
documentation MCP servers; the other three entries are NOT config-file
entries — the backend injects `pipeline` / `playwright` / `codegraph` into
each issue worktree's runtime MCP registry at provisioning (the jsonc blocks
below document those runtime shapes). The full set and what each entry is
for:

| Entry | Type | Where it lives | Why it exists |
| --- | --- | --- | --- |
| `aegra-docs` | remote (`https://docs.aegra.dev/mcp`) | committed `opencode.json` | Real-time access to the Aegra server docs: deployment, configuration, auth, HITL, threads/state, streaming, cron, observability |
| `docs-langchain` | remote (`https://docs.langchain.com/mcp`) | committed `opencode.json` | Real-time access to the LangGraph docs: graphs, state/reducers, `interrupt()`/`Command`, checkpointers — the graph code itself |
| `playwright` | remote (the stack's Playwright MCP service) | runtime injection at provisioning (§7) | Browser automation: the **test stage's** UI probes and any UI verification. Runs ONCE on the machine hosting the PAB stack (the `playwright_mcp` compose service, §9) and every managed session reaches it REMOTELY — the backend injects the entry into each issue worktree **automatically at provisioning** (best effort: a missing URL or an unreachable service only warns — the agent falls back to non-browser probes and reports what it could not verify; see §7) |
| `pipeline` | remote (the stack's MCP server) | runtime injection at provisioning (below) | The agent→system reporting bus — every agent stage ends by calling its `pipeline_*` tool. Registered per OpenCode server **automatically at provisioning** (see below) |
| `codegraph` | local (`codegraph serve --mcp`) | runtime injection at provisioning (§3) | Code intelligence over the checkout — symbol search, call paths, blast radius in one call (see §3) |

The two documentation MCPs need no sign-in (public docs servers). To
(re)create them:

```sh
opencode mcp add aegra-docs --url https://docs.aegra.dev/mcp
opencode mcp add docs-langchain --url https://docs.langchain.com/mcp
```

#### The `pipeline` MCP server (required on every agent-hosting OpenCode server — registration is automatic)

Every OpenCode server that hosts agent stages (dev, testing) must reach the
pipeline MCP server — and the system now **guarantees the registration**: the
backend injects the `pipeline` entry into the server at **every issue's
provisioning** (`ensure_worktree` — the first run AND every retry, on the
server that node's agent runs on) through the OpenCode MCP API
(`PUT /api/experimental/mcp/pipeline`, replace semantics), SCOPED to the
issue's worktree location (`?location[directory]=<worktree>` — the runtime
MCP registry is per-LOCATION, and agent sessions resolve their worktree's,
never the server's default: an unscoped injection lands where no session
looks). Drift,
reinstalls, `opencode serve` restarts, and token rotation self-heal at the
next node with zero operator action — no manual per-server registration
step, no drain before deploying. Worktree teardown sweeps the entries back
out of the torn-down worktree's location (`DELETE /api/experimental/mcp/{name}`,
best-effort hygiene — nothing else removes them). What REMAINS manual, once per stack:

- **`PAB_MCP_URL`** in the pipeline's backend `.env` (§9): the address the
  OpenCode servers use to REACH the MCP host. Co-located stack →
  `http://127.0.0.1:2027/mcp` (the `MCP_PORT` host port + the `/mcp` path);
  apart → the stack host's LAN/Tailscale address.
- **`MCP_AUTH_TOKEN`** in the same backend `.env` — already required (the
  MCP service refuses to boot without it) and already in the API process's
  environment: the injector resolves the entry's bearer from it.

Either value unset → provisioning fails LOUDLY at the node before any
MCP PUT (the injector names the missing variable) — agent stages cannot
report without the bus, so the run escalates instead of proceeding. Set
both for the reporting guarantee. `PAB_MCP_TOKEN` on the OpenCode servers'
machines is only needed for the MANUAL registration pattern below
(config-file entries) — the runtime injection path does not use it.

The injected entry disables OAuth (the bearer token IS the credential) and
mirrors this shape — the bearer is resolved from the backend's
`MCP_AUTH_TOKEN` at injection time:

```jsonc
{
  // runtime registry entry — NOT a config file: OpenCode's runtime MCP
  // registry is in-memory (nothing is written to disk; entries live "until
  // restart" and the next issue re-injects). Verified against opencode
  // v2.6.x: runtime entries do NOT resolve host-side {env:…} placeholders
  // (every placeholder syntax rides through raw -> the entry lands at
  // needs_auth), so the injector carries the literal bearer — see the
  // security note below.
  "pipeline": {
    "type": "remote",
    "url": "http://<pipeline-host>:2027/mcp",
    "oauth": false,
    "headers": { "Authorization": "Bearer <the stack's MCP_AUTH_TOKEN>" }
  }
}
```

**The server name must be `pipeline`** — prompts reference the tools by their
normalized names (`pipeline_<tool>`). The URL must be reachable FROM the
OpenCode server (the stack's host IP on your LAN/Tailscale when the stack runs
in Docker elsewhere); the host port is `MCP_PORT` (default 2027).

Manual registration stays available as a **troubleshooting fallback** and for
interactive (non-pipeline) sessions on the server's machine — this path DOES
use the config-file `{env:…}` placeholder (interpolation is a config-file
feature; set `PAB_MCP_TOKEN` in the OpenCode server's environment to the
stack's `MCP_AUTH_TOKEN` first):

```sh
opencode mcp add pipeline --global \
  --url http://<pipeline-host>:2027/mcp \
  --header 'Authorization=Bearer {env:PAB_MCP_TOKEN}'
```

**Where the secret may and may not live.** The injected bearer appears in NO
pap artifact — source, git, the store, the dashboard, or any config file on
any disk (the runtime registry is memory-only) — and crosses the wire only on
the authenticated backend→OpenCode API call that already carries the OpenCode
server password (Basic auth), landing only in the OpenCode server's process
memory. The committed `opencode.json` carries no secrets at all (only the
two public docs servers), and `docker-compose.override.yml` references only
`${MCP_AUTH_TOKEN:-change-me}`-style env defaults — no literal token or
address in any committed file. For config-file entries the safe pattern is
the `{env:…}` placeholder above. Rotating a live secret is an ops task,
not a doc edit — and rotation converges automatically (every provisioning
re-asserts the current token).

Failure modes:

- **The bus is DOWN when a node injects** (the deploy-blip shape —
  `docker compose up -d --build` recreates the `pipeline_mcp` container):
  the entry's connection attempt dies and the injection's **readiness
  gate** refuses to proceed — a 204 from the registry PUT proves the ENTRY
  landed, never that the OpenCode server is CONNECTED to the bus, so the
  injector now polls the worktree location's registry
  (`GET /api/mcp?location[directory]=…` — the gate must check where the
  session resolves) until the entry reports `connected`
  (5s poll; each 30s window that ends without `connected` fires the
  revival lever — `POST /api/experimental/mcp/pipeline/connect` — at most
  twice, and every lever gets one full window of observation time: ~90s
  total) before any session is
  created (and again immediately before every fresh session's create — the
  pre-creation re-assert, because a session's tool catalog is snapshotted
  at creation and never refreshes). Budget exhausted → the node fails
  LOUDLY at provisioning with the observed status + the bus URL + the
  location checked. Failing
  early there replaces the old silent 2h `AgentSignalTimeout` a missing or
  dead registration used to cause. Injection fails but the entry is ALREADY
  connected: logged, the gate passes, the run proceeds. **Empirical notes
  (opencode v2.6.7, verified live)**: a stuck entry is STICKY — no passive
  recovery when the bus comes back, and a same-config replace-PUT provokes
  NOTHING; what forces a fresh dial is `POST .../connect` (the lever: it
  revives `failed`/`disabled` entries in under a second and is a safe no-op
  on a connected one — no fallback by design: a build without the route
  degrades to the diagnosed gate timeout, never a silent proceed).
- **The bus dies WHILE a stage waits** (the channel monitor): the session's
  catalog can never heal in place — a wait whose reporting bus is dead
  cannot report at all. So every waiting agent stage runs a monitor (60s
  tick): session ACTIVE → nothing to decide; session IDLE without a report
  → it checks the registry: bus dead (absent / `failed` / `pending`) → the
  stage REPLACES the session at once (discard, gated re-assert, fresh
  session, the FULL brief re-sent under a recycle note) and keeps waiting
  on the ORIGINAL deadline — restarts consume the budget, never reset it;
  bus connected but the agent silent → a short corrective nudge
  ("report via your MCP tool"), uncapped — the deadline is the bound. The
  escalation's timeout message carries the verdict counts ("nudged Nx … /
  restarted the session Nx …"), never a bare "did not report".
- **The entry lands `needs_auth` or `disabled`**: not terminal — they ride
  the gate's same cadence (the levers get their attempts; the
  self-healing philosophy extends: a disconnected entry is re-connected,
  and `/connect` verifiably revives `disabled`). A genuine token mismatch
  (`needs_auth`) survives the re-dials — the 401ing host re-dials into the
  same rejection — and the final raise NAMES it, so "auth failures look
  identical to downtime" never costs the diagnosis.
- **Redeploying mid-issue** (`docker compose up -d --build`): compose
  recreates `pipeline_mcp` — the OpenCode servers' live connection to it
  dies. A blip BETWEEN issues costs nothing (the next injection's gate
  converges the entry against the revived host); DURING a wait, the
  monitor catches it — IF the registry degrades (a failed entry → session
  replacement, above). One residual stays: v2.6.7 can leave the status
  optimistically `connected` after a PASSIVE death (no reconnect attempt
  rides the dead connection), and a registry read cannot see through that —
  the detector there is the agent's own failing tool calls; the nudges keep
  exposing it and the deadline bounds the damage.
- **An interactive OpenCode session the pipeline never provisioned** (no
  injection ran for it): its agents cannot call the tools — a stage waits to
  its timeout and escalates with a message pointing at `opencode mcp list`.
  It never completes silently.
- **The bus is mandatory**: agent stages fail loudly when the signal bus is
  not configured — there is no fallback to reading the last message.
- **Redis (the wake-up layer) is down or unconfigured**: everything degrades
  to store polling — reports, stops, and deletes still land, within the ~2s
  fallback cadence instead of milliseconds. Nothing new to install: the
  stack's Redis already runs for Aegra's broker; `pipeline_mcp` and the API
  service both point at it (`REDIS_URL`).
- **Only the dev + test roles are injected**: the production role runs
  shell-only sessions (verify/deploy-style — no agent, nothing to report),
  so its server needs no registration for the pipeline.

The signal bus's mechanics (registry, signal items, the halt marker, the
agent-error marker) are in
[architecture.md §6 — the reporting contract](architecture.md#the-reporting-contract-the-mcp-signal-bus).

#### The `playwright` MCP server (a stack service — registration is automatic, best effort)

Browser automation is the **test stage's** UI probes (and any other UI
verification) driven through Playwright. Unlike CodeGraph — a **local** binary
each OpenCode server spawns — Playwright runs as **one long-lived service on
the machine hosting the PAB stack** (the `playwright_mcp` compose service, §9),
and every PAB-managed session reaches it **remotely**. The system
**guarantees the registration the same way it does the pipeline bus**: at every
issue's provisioning (`ensure_worktree`) the backend injects a remote
`playwright` entry into the issue worktree's runtime MCP set (`PUT
/api/experimental/mcp/playwright`, replace semantics), SCOPED to the worktree
location; worktree teardown sweeps it back out. The entry is injected on both
the dev and the testing role — any agent session may drive a browser.

What the injection carries is minimal — the stack-local service is
**unauthenticated**, so there is no bearer and no header, just the URL
(resolved from the backend's `PAB_PLAYWRIGHT_MCP_URL` at injection time):

```jsonc
{
  // runtime registry entry — NOT a config file (in-memory, "until restart").
  "playwright": {
    "type": "remote",
    "url": "http://<pab-host>:2028/mcp",
    "oauth": false
  }
}
```

The values an operator sets, once per stack (root `.env`, §9):

- **`PAB_PLAYWRIGHT_MCP_URL`** — the address the OpenCode servers use to REACH
  the service: an **HTTP(S) URL ending in `/mcp`**, reachable FROM every
  OpenCode server that hosts agent sessions. Co-located stack → the loopback
  address of the service's host port (`PLAYWRIGHT_MCP_PORT`, default 2028):
  `http://127.0.0.1:2028/mcp`. Stack apart from an OpenCode server → the PAB
  host's LAN/Tailscale address — NOT the Compose service name (unless that
  server shares the Compose network). The URL is resolved on the PAB backend
  but CONSUMED by the remote OpenCode servers, so a loopback/Compose-internal
  address that only works on the backend's own machine is the classic
  misconfiguration.
- **`PLAYWRIGHT_MCP_PORT`** — the service's HOST port (default 2028), mapped
  to the container's 8931 listener.

**Failure posture — best effort, never fatal** (CodeGraph's posture, NOT the
pipeline bus's): `PAB_PLAYWRIGHT_MCP_URL` unset → a warning and the entry is
skipped; an invalid (non-http(s)) URL or a failed registry PUT → a warning and
the run proceeds. The agents fall back to non-browser probes (HTTP/CLI) and
report what they could verify — browser automation degrades, it never blocks an
issue. ONLY the `pipeline` bus is mandatory (a stage without it cannot report,
so its absence fails provisioning loudly; the Playwright service has no such
guarantee).

**Security note.** The service runs headless Chromium with `--allowed-hosts=*`
(the wildcard host allowance) and NO authentication. Those are
controlled-network conveniences — the wildcard allowance is DNS-rebinding
protection, not an access control, and the endpoint serves any client that can
reach the port. Upstream is explicit that "Playwright MCP is not a security
boundary" and that a non-loopback bind "has no authentication — restrict
access to the port with your network configuration". So restrict exposure
with a firewall or network policy (keep the host port off untrusted networks)
rather than relying on the MCP server's own guards — see the upstream
[security model](https://github.com/microsoft/playwright-mcp/blob/main/SECURITY_MODEL.md)
before exposing it beyond a trusted network.

#### Agent skills

Two agent skills, installed **project-scoped** with the
[skills](https://github.com/vercel-labs/skills) CLI:

```sh
npx skills add https://docs.aegra.dev --agent opencode --yes
npx skills add langchain-ai/langchain-skills --agent opencode --skill langchain-build-agent --yes
```

- Skills land in `.agents/skills/` — a directory OpenCode discovers
  automatically — and are committed with the repo.
- `skills-lock.json` (committed) pins each skill to its upstream commit/digest.
  Restore with `npx skills install`; update with `npx skills update`, then
  start a new session.
- OpenCode picks up new skills live; start a new session for a clean context.

| Skill | Use for |
| --- | --- |
| `aegra` | Deploying/managing self-hosted LangGraph agents on Aegra: configuration, auth, HITL gates, streaming, threads/state, cron, observability |
| `langchain-build-agent` | Building/modifying the LangGraph graph code: graphs, state, Deep Agents, and how the libraries fit together |

Note: the skills CLI's security audit (Snyk via skills.sh) may flag content
patterns; review at <https://skills.sh> if that matters to you.

Skills and MCP servers are configured independently — installing a skill does
not register the MCP server, and vice versa. Both are needed for the full
setup.

#### Verify

```sh
opencode mcp list            # aegra-docs + docs-langchain connected (the `pipeline` entry is per-worktree, injected at provisioning — §2)
npx skills list              # aegra + langchain-build-agent, project scope
```

## 3. CodeGraph, per worktree

### Why

[CodeGraph](https://www.npmjs.com/package/codegraph) keeps a per-directory
code index (`.codegraph/`) — symbols, call paths, blast radius — so agents
answer "how does X work" and "what breaks if I touch Y" in one call instead of
a grep/read loop. The index is **per directory, not shared**: the pipeline cuts
one git worktree per issue, and humans work in worktrees too — so every
worktree an agent (or you) operates in needs its own index, or agents search
stale or missing code.

### Details

- **Per-worktree init is AUTOMATIC**: the system runs `codegraph init` on
  every freshly provisioned issue worktree (dev + test) during provisioning —
  before any agent session starts — best-effort and bounded (a host without
  the binary logs a warning and the worktree stays unindexed; agents degrade
  to grep — never a stage failure). **The agents never initialize**: both
  MCP surfaces are query-only by design, and the plan tier's permissions deny
  a catch-all shell, so an agent could not run it where it would be needed.
  Manual init remains for worktrees the system did not provision (human
  worktrees, checkouts that predate this behavior); once per directory, the
  index builds from the current checkout:

  ```sh
  codegraph init        # or: codegraph index — rebuilds from scratch
  ```

- **The MCP entry is injected at provisioning** (§2): the backend injects a
  local `codegraph` entry (`codegraph serve --mcp`) into each issue worktree's
  runtime MCP set; it serves the index of the directory OpenCode was started
  in. In a session the tools are named
  `codegraph_codegraph_explore` and friends; the shell equivalent
  (`codegraph explore "<query>"`) always works.
- **Keep it fresh**: the file watcher syncs ~1s after writes; after a long
  pause or a rebase that rewrote many files, run `codegraph sync` (incremental)
  or `codegraph index` (full rebuild). `codegraph status` shows index health.
- **Staleness banners**: when the index lags the working tree, tool responses
  carry a banner naming the affected files — trust the unflagged ones, re-read
  the flagged ones. A "changed on disk after the last index sync" file means
  the served slice may be wrong; read the file directly.
- **The index is local tooling state — nothing to commit**: the tracked
  `.codegraph/.gitignore` ignores everything in `.codegraph/` except itself
  (the database, daemon pid, sockets, and logs never show up in git). No root
  `.gitignore` entry is needed; a fresh clone or worktree simply runs
  `codegraph init` again.
- The root `AGENTS.md` (committed) tells every agent session to reach for
  CodeGraph before grep/find in indexed repos — that convention only pays off
  when each worktree is indexed.

## 4. Running the pipeline — dev server

### Why

The orchestration server is **Aegra** (`aegra.json` declares the `pipeline`
graph). `aegra dev` is the fast loop: it boots the API plus an auto-managed
PostgreSQL (Docker) and leaves the broker in-memory, so you can drive issues
through the CLI or the dashboard without standing up the full stack. The queue
worker and the pipeline MCP server run as separate processes (or compose
services in the full stack, §9).

### Details

First run: copy `.env.example` to `.env` (the `POSTGRES_*` values must match
the container `aegra dev` creates). Then:

```sh
uv run aegra dev      # dev server + auto-managed PostgreSQL (Docker), http://localhost:2026
uv run aegra down     # stop the compose services
uv run aegra up       # production-like full stack (server + Postgres + Redis)
```

Health: `GET /health`. Note: `docker-compose.yml` and `Dockerfile` in the repo
root are generated and maintained by the Aegra CLI (`aegra dev`/`aegra up`) —
committed, but treat them as tool-managed. `aegra up` passes `-f` explicitly
and does **not** merge `docker-compose.override.yml` — for the full stack
(with dashboard, queue worker, MCP server) use plain
`docker compose up -d --build` (§9).

Interact with the pipeline via the CLI (same API the dashboard uses):

```sh
uv run cli.py start --issue "Add rate limiting to /api/build"
uv run cli.py status <thread_id>        # state + pending gate interrupt
uv run cli.py approve <thread_id>       # resume: approved
uv run cli.py reject <thread_id> --note "..." --target <stage>
uv run cli.py list
```

**The pipeline is data, not code.** `src/plan_approve_build/graph.py` is an
Aegra *factory graph*: per request it loads a `PipelineConfig` (JSON) from the
Aegra store, compiles it with `compiler.py`, and runs it. For running the
pipeline you only need three things:

- **Configs live in the store** — `pipeline/configs`, one item per config
  name; `pipeline/meta` → `default` names the config new runs use.
- **Empty store → the built-in baseline**: `DEFAULT_PIPELINE_CONFIG`, named
  `base` — the full README pipeline (`plan → gate1 → implement → verify →
  test → review → gate2 → pr → gate3 → deploy`; test runs BEFORE review, so
  its report rides into the review as evidence). Gate3 is the **pr gate**:
  approving it ALWAYS merges the PR (then deploys); skipping it MERGES the PR
  and skips the deploy stage (deploy is always optional) — merge, don't
  deploy. The `base` config on the dashboard is a read-only baseline;
  **Duplicate** it to customize.
- **Pinning**: each thread pins its resolved config (name + snapshot) on its
  first run, so config edits never disturb in-flight issues. The factory
  writes pins only for real runs — a state read never (re-)creates a pin.

Configs are edited on the dashboard's `/pipeline` page (a topology view plus
an "Edit JSON" mode; the store API `PUT /store/items` works too). The full
technical detail — [store layout](architecture.md#9-store-layout),
[config resolution and per-thread pinning](architecture.md#2-entry-point--config-resolution),
[the config schema](architecture.md#3-pipeline-config-schema), and
[the compiler's routing](architecture.md#4-the-compiler--routing) — is in
[architecture.md](architecture.md).

### The queue worker (issue queue)

Pressing **Start** on an issue doesn't run it directly — the issue enters a
FIFO queue (ordered by when Start was pressed) and a **queue worker** starts
queued issues as concurrency slots free. The concurrency is set on the
dashboard's Settings page (default 1 = strictly serial); an issue holds its
slot from its first run until it's done or cancelled (gate pauses included).
Run the worker locally against a dev server with:

```sh
uv run python -m plan_approve_build.queue_worker
```

Env: `AEGRA_URL` (default `http://localhost:2026`), `QUEUE_POLL_INTERVAL`
(seconds between dispatch ticks, default 5), `QUEUE_USER_ID` (the store user
whose queue it serves, default `anonymous`). The compose full stack (§9) runs
the worker as a service via `docker-compose.override.yml`. The CLI's
`cli.py start` remains a direct, unqueued start. The dispatcher's tick
semantics (slots, pause, poison pills, sweeps) are in
[architecture.md §1 — Issue queue](architecture.md#issue-queue).

### The pipeline MCP server (local runs)

In the dev setup the MCP server is optional-but-recommended: agent stages
report through it, and without it every agent stage waits to its timeout. Run
it locally against the dev server with:

```sh
uv run python -m plan_approve_build.mcp_server   # MCP_AUTH_TOKEN gates it
```

(Env: `AEGRA_URL`, `MCP_AUTH_TOKEN` — the bearer the OpenCode servers present,
`MCP_PORT` default 2027, `REDIS_URL` optional wake-up layer.) In the full
stack it runs as the `pipeline_mcp` compose service (§9). Registration on the
OpenCode servers: §2.

## 5. Unit tests

### Why

The unit suite is the fast, server-free guarantee: the REAL graph code runs
against mocked OpenCode/GitHub/store transports, so every loop, gate, retry,
and crash-recovery path is pinned without a server, an agent, or a network.
`uv run pytest` is green on a fresh clone — that is the contract.

### Details

```sh
uv run pytest                          # everything (live suites skip themselves)
uv run pytest tests/test_graph.py      # one file
uv run pytest tests/test_graph.py -k <name-substring>   # one test
```

What runs server-free:

- **`tests/test_graph.py`** — the orchestration machinery: approve/reject
  loops, the pr gate (merge/don't-ship), escalation decisions, the automatic
  loops and their caps, the MCP signal bus + its Redis wake-up, shell-stage
  sessions, crash recovery, the deploy sync, worktree naming/cleanup, the
  permission fence. Mocked at the **transport level**
  (`tests/mock_opencode.py`: `httpx.MockTransport`), so the real client code
  (URL building, auth headers, envelopes, cursor pagination) runs.
- **`tests/test_pipeline.py`** — schema + compiler + factory: config
  validation, merge-node wiring, agent-reported shell commands, pin lifecycle.
- **`tests/test_queue.py`** — the FIFO dispatcher, tick-by-tick over a fake
  Aegra: FIFO order, slot holding, concurrency, pause, poison pills, the
  zombie-run sweep, the agent-error escalation pass.
- **`tests/test_mcp_server.py`** — the pipeline MCP server: registry
  resolution, kind validation, the one-shot guard, the read-only info tools
  (`list_issues` / `get_issue` / `get_stage_output`), the publisher, the bearer
  auth middleware.
- **`tests/test_auto_model.py`, `tests/test_node_metadata.py`** — model
  resolution and node metadata.
- **Dashboard-source pinning** (`tests/test_dashboard_*.py`) — Python tests
  that read the dashboard's TypeScript source and pin its behavior (attempt
  counts, auto-model selection, card styles, pipeline labels, output copy,
  notification sound, thread config resolution): the dashboard has no JS test
  runner of its own (see [docs/todo/test-coverage-everything.md](todo/test-coverage-everything.md)).
- **Default-fixture drift** (`tests/test_default_fixture.py`) — fails when
  `dashboard/lib/default-pipeline.json` drifts from the Python
  `DEFAULT_PIPELINE_CONFIG`; regenerate with `uv run python -m
  plan_approve_build.export_default`.
- **`tests/test_queue_order_parity.py`** — the queue ORDER rule's
  cross-language parity: the Python dispatch key (`queue_worker.py`) and the
  dashboard's TypeScript comparator (`lib/queue.ts`, run under Node's type
  stripping) must agree — manual order first, FIFO ties, and the
  malformed-rank tolerance on both sides.
- **`tests/test_docs_links.py`** — the doc set's link + anchor-integrity
  guard (issue #40): every relative link target exists with GitHub's exact
  casing and every `#anchor` resolves under GitHub's slug rules, across
  README / AGENTS / `docs/**` / `dashboard/*.md` — a move or rename cannot
  silently 404 on GitHub.
- **`conftest.py`** (root) pins the package under test to THIS checkout —
  the suite always imports the code it sits next to, even when the venv
  belongs to another checkout's editable install.

## 6. Live / integration tests

### Why

Mock transports prove the code is correct; the live suites prove the SYSTEM is
correct: the real graph inside a real Aegra server (real Postgres
checkpointer, real interrupt/resume, real store), real HTTP clients, and — in
`tests/live/` — the dashboard driven through a real browser. They opt in via
an environment gate so the default suite stays green server-free.

### Details

**`tests/test_resume.py`** — the minimal integration file: health,
start-pauses-at-gate, a reject cycle persisting across runs, thread listing.
It skips itself when no server is reachable, so it is safe in the default
run:

- `LANGGRAPH_URL` — the server URL (default `http://localhost:2026`);
  unreachable → every test skips.
- `PAB_OPENCODE_URL` — an OpenCode server the store's `pipeline/servers` must
  point at; pipeline-dependent tests additionally require it.

Stand up the minimal server for them: `uv run aegra dev` (§4), then
`uv run pytest tests/test_resume.py`.

**`tests/live/`** — the full live suite (61 modules / 327 collected tests as
of 2027-01-02): the real stack over real HTTP, with the OpenCode server itself
faked by `tests/live/mock_opencode_server.py` (the unit suite's `MockOpenCode`
handler wrapped in real HTTP), plus Playwright-driven dashboard modules.
Three modules are local probes and need only `PAB_LIVE=1`, not the shared
stack: `test_runtime_mcp_injection_live.py` (local OpenCode + CodeGraph),
`test_branch_self_heal_realgit.py` (local git), and
`test_playwright_compose_contract.py` (local Docker Compose configuration; it
skips cleanly when the Docker CLI is unavailable).

The shared-stack gate is `PAB_LIVE=1` plus healthy endpoints
(`PAB_LIVE_STACK_URL` default `http://127.0.0.1:2097`,
`PAB_LIVE_MOCK_URL` default `http://127.0.0.1:4100`). Dashboard-backed and
API-only dashboard tests fail loudly when the gate is open but the dashboard
is not reachable (`PAB_DASHBOARD_URL` default `http://localhost:3123`,
`PAB_DASHBOARD_PASSWORD` required). Every live test carries a 5-minute
timeout.

**The boot recipe lives in [`tests/live/conftest.py`](../tests/live/conftest.py)'s
module docstring** — it is the authoritative, step-by-step version. In short
(the live ports are deliberately NOT the deployment ports — 2026/2027/3000/5432/6379
belong to the dev stack; never point these tests at it):

1. An isolated PostgreSQL (`pgvector/pgvector:pg18` on host port 5433, db
   `pab_it`) and an isolated Redis for signal wake-ups (host port 6381).
2. The mock OpenCode server: `uv run python tests/live/mock_opencode_server.py
   --port 4100 --stack-url http://127.0.0.1:2097 --redis-url
   redis://localhost:6381/0`. `--stack-url` is required for the MCP signal
   bus; `--redis-url` only replaces the ~2-second store poll with an event
   wake-up. Keep `REDIS_BROKER_ENABLED=false` unless a test deliberately
   exercises broker behavior.
3. The Aegra server from THIS checkout on port 2097 (fresh database:
   `uv run aegra db upgrade` then `uv run aegra serve --port 2097`, with the
   `POSTGRES_*` / `AUTH_TYPE=noop` / `REDIS_URL` / `REDIS_BROKER_ENABLED=false`
   env from the docstring).
4. The dashboard from THIS checkout pointed at step 3's stack (port 3123).
   Prefer `npm install`, `npm run build`, then
   `node .next/standalone/server.js`; `npm run dev -- --port 3123` remains a
   fallback. Wait for `/login` to answer before running pytest.
5. OPTIONAL — the kill-capable stack for `test_watchdog_platform_kill` (its
   own database, a low `BG_JOB_TIMEOUT_SECS`, a hang-mode mock, and its own
   Redis; gated by `PAB_LIVE_KILL_STACK_URL` + `PAB_LIVE_KILL_MOCK_URL`).

Then run with the gate open. The fast tier excludes the deliberate real-time
window tests and the optional platform-kill watchdog:

```powershell
$env:PAB_LIVE="1";
$env:PAB_DASHBOARD_URL="http://localhost:3123";
$env:PAB_DASHBOARD_PASSWORD="<pw>";
uv run --extra live pytest tests/live -m "not slow_window and not watchdog" -q
# Full validation:
uv run --extra live pytest tests/live -q
```

Playwright is an optional live dependency. Install its browser once with
`uv run --extra live playwright install chromium`. HTTP-only dashboard tests
do not import Playwright; browser-backed tests fail loudly when the extra or
Chromium is missing.

## 7. Server roles: dev / testing / production

### Why

The pipeline drives **three OpenCode servers** with fixed roles, because the
work has different trust and environment needs: the **dev** server plans,
implements, reviews, and opens PRs inside the issue's worktree; the **testing**
server boots the branch and integration-tests it (and nothing else — its
environment is ephemeral); **production** is the live system that receives code
only through the deploy stage behind gate 3. Keeping them separate is what
lets review be read-only, test be isolated, and deploy be a decision rather
than a default.

### Details

Configure the roles on the dashboard's **Settings** page (store namespace
`pipeline/servers`, one item per role — `dev` / `test` / `production` — each
`{"url", "password", "workspace"}`): the URL + password of each OpenCode
server, and its **workspace** (a folder of repos — servers carry a workspace,
not a repo; which repo an issue works on is an issue property). The settings
page also curates: the GitHub owner/token (test-connection button), the repos
that appear in the new-issue repo picker (`pipeline/meta` → `repos`), the
queue concurrency, the auto-model
priority list + agent/shell timeouts (`pipeline/meta`). The shell stages'
commands are NOT configured anywhere: the implement agent reports the verify
command (`implement_submit` `verify_command`) and the pr agent the deploy
command (`pr_submit` `deploy_command`) — the nodes run exactly what they
report, and a missing report fails the stage into the escalation point. The stage-kind →
role mapping is fixed: `plan`/`implement`/`verify`/`review`/`pr` → **dev**,
`test` → **testing**, `deploy` → its configured target (`work.server`, default
production).

One-time ops **per server machine**:

- **GitHub credentials**: set `GITHUB_TOKEN` in the server's environment (a
  scoped, expiring fine-grained PAT — Contents + Pull-requests write, limited
  to the managed repos) and configure the git credential helper once, so it
  reads that env. No session ever receives the token in a command text, URL,
  or config; `gh` reads the same env. Trade-off (accepted for the
  accidents-not-intent model): any shell-capable session could read the env
  var — the scoped, expiring token bounds a leak.
- **GitHub CLI (`gh`) on the dev server**: install `gh` on the machine
  hosting the **dev** role's OpenCode server (<https://cli.github.com>; e.g.
  `winget`, `brew`, or your distro's package manager) — the pr stage's whole
  PR lifecycle runs through it (`gh pr create`). Nothing else to configure:
  `gh` authenticates with the same `GITHUB_TOKEN` env as the credential
  helper above. No other stage shells out to `gh` — git network ops go
  through the credential helper, and the post-gate3 merge is the pipeline's
  own API call. If `gh` is missing the pr stage degrades: the agent
  escalates or falls back to raw REST via `curl` — so treat a missing `gh`
  as a broken dev server, not a supported fallback. Verify with
  `gh --version` / `gh auth status`.
- **Reachability**: to reach the dashboard — and so the session deep links —
  from other machines, the OpenCode server must listen beyond loopback
  (`opencode serve --hostname 0.0.0.0`) with its port allowed through the
  firewall. The session links additionally need the OpenCode server
  REACHABLE FROM THE DASHBOARD: a plain click signs the web UI in through
  OpenCode's pairing API (`POST /api/pair` -> `GET /auth/connect/<code>`,
  proxied same-origin by the dashboard — the exchanged session token rides
  the link, the server password never does). A server without the pairing API
  (or a stale password) falls back to the plain deep link + sign-in panel —
  the session row's Copy-password button covers that path.
- **Pipeline MCP URL + token**: what remains manual for the reporting bus (§2)
  — `PAB_MCP_URL` in the backend `.env` (§9), and the stack's
  `MCP_AUTH_TOKEN` (already required — the MCP service won't boot without it;
  the injector resolves the pipeline entry's bearer from it). `PAB_MCP_TOKEN`
  in each OpenCode server's environment is needed only for the MANUAL
  registration fallback (config-file entries — §2). The registration itself
  is automatic (injected at every issue's provisioning; required on the dev +
  testing roles — the production role runs shell-only sessions).
- **CodeGraph binary**: recommended on the machines hosting the dev/testing
  OpenCode servers — the injected local entry spawns `codegraph serve --mcp`
  (missing binary → the entry shows `failed`, agents degrade to grep,
  provisioning is unaffected), and provisioning runs `codegraph init` on
  every fresh worktree (§3). Co-location recipe: CodeGraph installed on the
  machines hosting the servers; stack co-located → loopback
  `PAB_MCP_URL=http://127.0.0.1:2027/mcp`; stack apart → the stack host's
  LAN/Tailscale address.
- **Playwright MCP (a stack service)**: the test agent's browser checks (and
  any other UI verification) drive the booted app through the stack's
  Playwright MCP server — a single `playwright_mcp` container on the machine
  hosting PAB (§9) that every managed session reaches REMOTELY. The backend
  injects the entry automatically at provisioning (§2), so there is nothing to
  configure on the testing server; the only knob is `PAB_PLAYWRIGHT_MCP_URL`
  in the backend `.env` (§9) — the address the OpenCode servers use to reach
  the service. PAB neither requires nor blocks the browser tools: without a
  reachable service the agent falls back to non-browser probes (HTTP/CLI), so
  a UI-only change reports what it could verify — and a check it cannot run
  fails the stage rather than passing silently.

What the pipeline does with the servers at run time (so you know what NOT to
set up by hand): the first work stage clones a missing repo into
`workspace/<name>` (token from settings; a bare repo name resolves
`workspace/<name>` → `workspace/repo/<name>`), cuts the issue's deterministic
branch `issue/<slug>-<number>` + worktree on the dev server, and **publishes
the branch to origin immediately**; the test stage gets its own worktree on
the testing server (provisioned local-only — the test agent fetches origin and
checks the issue branch out itself); **every provisioning injects the agent
toolchain** (the `pipeline` + `codegraph` + `playwright` MCP entries —
§2/§3) **and indexes the fresh worktree with CodeGraph**; worktrees AND the
branch are removed when an issue ends (the teardown sweeps the worktree's
runtime MCP entries too — §2; done keeps the branch; cancel/failed delete it —
the merged PR is the record). The full lifecycle — repo resolution, branch
naming/self-heal, worktree cleanup at every exit, the three permission tiers,
the security posture — is in
[architecture.md §7](architecture.md#7-git--workspace-lifecycle); the client
and session models in
[§8](architecture.md#8-opencode-integration-layer) and
[§6](architecture.md#6-stage-execution).

## 8. Dashboard

### Why

The dashboard is the human surface: issue entry, the live run timeline over
SSE, the three gates, the escalation cards, the pipeline-config editor, and
the infrastructure settings. It is a Next.js app that proxies everything to
Aegra behind a single-password login — the browser never talks to the
orchestration server directly.

### Details

A Next.js 16 (TypeScript, Tailwind 4) web UI in `dashboard/`. What it offers
(issue entry with repo + config pickers, the thread page's panels and gate
cards, `/pipeline` config management, `/settings` infrastructure) is
summarized in [architecture.md §10](architecture.md#10-dashboard); the UI's
own conventions (mobile-first rules, component patterns) live in
[dashboard/README.md](../dashboard/README.md) and
[dashboard/AGENTS.md](../dashboard/AGENTS.md) — note `dashboard/AGENTS.md` is
**tool-managed** (`next dev` rewrites its generated blocks) and stays inside
the app by requirement.

### Run it (development)

```sh
cd dashboard
# create .env.local (no example file is committed — set the two values):
#   DASHBOARD_PASSWORD=<the shared login password>
#   AEGRA_URL=http://localhost:2026     (the dev server from §4)
npm install
npm run dev                        # http://localhost:3000
```

### Run it (production / compose)

```sh
# from the repo root — plain `docker compose` merges docker-compose.override.yml
docker compose up -d --build       # dashboard on http://localhost:3000
```

Note: `aegra up` passes `-f` explicitly and does **not** merge the override —
for the full stack (with dashboard) use plain `docker compose up -d --build`.
Set `DASHBOARD_PASSWORD` (and optionally `DASHBOARD_PORT`) in the root `.env`.

### How auth works

Single shared password (`DASHBOARD_PASSWORD`) → session cookie (7-day JWT,
HttpOnly) → Next.js proxy (`proxy.ts`) gates every route. The browser never
talks to Aegra directly; all API calls go through `/api/aegra/*` route handlers
that stream responses (SSE included) back. Aegra itself stays open on :2026
for the CLI/tests (trusted-network tradeoff). The session cookie's `Secure`
flag follows the scheme the request arrived with (override with
`DASHBOARD_COOKIE_SECURE`) — phones and LAN addresses on plain http work out
of the box, because browsers reject `Secure` cookies over http and the login
would silently bounce back to /login.

### Gotchas

- `output: "standalone"` in `next.config.ts` — `next start` does not work with
  it; run `node .next/standalone/server.js` (the Docker image does this).
- The dashboard's SSE client sends `on_disconnect: "continue"` — Aegra defaults
  to *cancelling* the run when the stream client disconnects, which would reset
  the thread out of `interrupted` and block resume. Runs must survive tab
  closes and network drops.

## 9. Full stack (compose)

### Why

One command should bring up the whole system — orchestration server, database,
cache, dashboard, dispatcher, and the agent-reporting MCP server — with the
same wiring the production deployment uses. Plain `docker compose` merges the
hand-written `docker-compose.override.yml` on top of the Aegra-generated
`docker-compose.yml`, which is what adds the three project services.

### Details

```sh
docker compose up -d --build       # from the repo root; .env supplies the secrets
```

Services:

| Service | Image / build | Port | What it is |
| --- | --- | --- | --- |
| `plan_approve_build` | repo `Dockerfile` (`python:3.12-slim`, uv builder, non-root) | 2026 (`PORT`) | The Aegra API server — `AEGRA_CONFIG=aegra.json`, `AUTH_TYPE=noop` default, `REDIS_BROKER_ENABLED=true`; mounts `./src` + `aegra.json` read-only; `BG_JOB_TIMEOUT_SECS=21600` (6h platform job cap — a run exceeding it is killed and the queue worker's watchdog escalates the thread) |
| `postgres` | `pgvector/pgvector:pg18` | 5432 (`POSTGRES_PORT`) | The checkpointer + store database (credentials from `.env` / defaults) |
| `redis` | `redis:7-alpine` | 6379 | Aegra's job broker + the event bus's wake-up layer |
| `dashboard` | `dashboard/Dockerfile` (Next.js standalone) | 3000 (`DASHBOARD_PORT`) | The web UI (§8); `AEGRA_URL=http://plan_approve_build:2026` |
| `queue_worker` | repo `Dockerfile` | — | The FIFO dispatcher: `python -m plan_approve_build.queue_worker` (§4) |
| `pipeline_mcp` | repo `Dockerfile` | 2027 (`MCP_PORT`) | The agent→system signal bus AND the read-only issue-information tools (`list_issues` / `get_issue` / `get_stage_output` — any stage reads the pipeline's own issue inventory, dossier and node outputs): `python -m plan_approve_build.mcp_server`; `MCP_AUTH_TOKEN` (must match `PAB_MCP_TOKEN` on the OpenCode servers — §2), `REDIS_URL=redis://redis:6379/0`, `/health` unauthenticated for the healthcheck |
| `playwright_mcp` | `mcr.microsoft.com/playwright/mcp` | 2028 (`PLAYWRIGHT_MCP_PORT`) → container 8931 | The stack-local browser-automation MCP service every managed session reaches remotely (§2): headless Chromium, `--allowed-hosts=*`, `--isolated` (the image's entrypoint already supplies `--headless --browser chromium --no-sandbox`). Unauthenticated — a controlled-network convenience, not a security boundary |

`docker-compose.yml` + `Dockerfile` are tool-managed (Aegra CLI);
`docker-compose.override.yml` is hand-written and NOT merged by `aegra up`.

Environment variables (the full reference is
[architecture.md §11](architecture.md#11-interfaces--deployment)):

| Variable | Used by | Meaning |
| --- | --- | --- |
| `PORT` | server | API port (default 2026) |
| `POSTGRES_USER` / `POSTGRES_PASSWORD` / `POSTGRES_DB` / `POSTGRES_HOST` / `POSTGRES_PORT` | server | must match the container `aegra dev` creates |
| `DATABASE_URL`, `REDIS_URL`, `REDIS_BROKER_ENABLED` | server | external Postgres/Redis overrides (`aegra serve` / production). `REDIS_URL` is ALSO the event bus's wake-up layer: the API service and the MCP server both use it; the graph's waits degrade to store polling when it's unset |
| `AUTH_TYPE` | server | auth mode (compose default `noop`) |
| `DASHBOARD_PASSWORD` | dashboard | the single shared login password (also signs the JWT) |
| `DASHBOARD_PORT` | compose | dashboard host port (default 3000) |
| `DASHBOARD_COOKIE_SECURE` | dashboard | override the session cookie's Secure flag |
| `AEGRA_URL` | dashboard, queue worker, MCP server | where the proxy / the dispatcher / the store client sends API calls |
| `QUEUE_POLL_INTERVAL` | queue worker | seconds between dispatch ticks (default 5) |
| `QUEUE_USER_ID` | queue worker | the store user whose queue the worker serves (default `anonymous` — Aegra's no-auth mode) |
| `MCP_AUTH_TOKEN` | MCP server, server (backend) | the shared bearer token — the MCP service requires it (default `change-me`; SET IT); the runtime injection resolves the pipeline entry's bearer from it too; must match `PAB_MCP_TOKEN` on the OpenCode servers for the MANUAL registration path (§2) |
| `MCP_PORT` | MCP server / compose | the service's host port (default 2027) |
| `MCP_LOG_LEVEL` | MCP server | the service's Python logging level (default `INFO`) |
| `PAB_MCP_URL` | server (backend) | the address the OpenCode servers use to REACH the pipeline MCP host — injected into every agent server's MCP registry at provisioning (every issue's work stages, replace semantics). Co-located stack → `http://127.0.0.1:2027/mcp` (`MCP_PORT` + the `/mcp` path). Unset → provisioning FAILS LOUDLY at the node (agents cannot report without it); the entry's bearer comes from `MCP_AUTH_TOKEN` in the same `.env` |
| `PAB_PLAYWRIGHT_MCP_URL` | server (backend) | the address the OpenCode servers use to REACH the stack-local Playwright MCP service — injected as a remote `playwright` entry into every agent server's worktree registry at provisioning (best effort). An HTTP(S) URL ending in `/mcp`, reachable FROM every OpenCode server hosting agent sessions. Co-located stack → `http://127.0.0.1:2028/mcp` (`PLAYWRIGHT_MCP_PORT` + the `/mcp` path); stack apart → the PAB host's LAN/Tailscale address. Unset / invalid / unreachable → a WARNING and the entry is skipped (agents degrade to non-browser probes) — NEVER fatal |
| `PLAYWRIGHT_MCP_PORT` | compose | the Playwright MCP service's HOST port (default 2028), mapped to the container's 8931 listener |
| `LANGGRAPH_URL` | CLI / tests | server URL for integration tests (default `http://localhost:2026`) |
| `PAB_OPENCODE_URL` | tests | an OpenCode server the store's `pipeline/servers` must point at (pipeline-dependent integration tests) |

`.env.example` documents the server-side set; the dashboard reads its own
`dashboard/.env.local` in development (§8).

**Where the backend's env comes from, per run mode**: the compose stack's API
service passes the whole root `.env` through (`env_file:` in
`docker-compose.yml` — no compose edit needed for new variables); `aegra dev`
/ `aegra serve` load the same root `.env` (next to `aegra.json`) into the API
process before uvicorn starts (python-dotenv; existing shell environment
takes precedence, and `-e/--env-file` points at another file) — so the root
`.env` is the single source for dev runs and the stack alike. The
queue worker / MCP server services carry their own variables explicitly
(`docker-compose.override.yml`).

## 10. Verification checklist

### Why

A setup that "mostly works" is a setup that fails at the first gate. This
checklist proves each layer independently — dependencies, the server, the
OpenCode toolchain, the index, the test suite — so a failure points at exactly
one layer.

### Details

```sh
uv run python -c "import aegra_api, langgraph, langgraph_sdk; print('python deps OK')"
uv run aegra version         # aegra-cli + aegra-api versions
opencode mcp list            # aegra-docs + docs-langchain connected (the `pipeline` entry is per-worktree, injected at provisioning — §2)
npx skills list              # aegra + langchain-build-agent, project scope
codegraph status             # index healthy in THIS worktree (§3)
docker compose ps playwright_mcp   # the stack's browser MCP service is up (§9)
uv run pytest                # unit suite green (live suites skip without the gate)
```

- The dev server answers `GET /health` (§4); the MCP server answers
  `GET /health` unauthenticated (§9, when it runs).
- On the machine running the **dev** role's OpenCode server: `gh --version`
  answers and `gh auth status` shows the `GITHUB_TOKEN` env as the credential
  (§7) — the pr stage creates PRs with `gh`.
- The dashboard's `/login` answers (§8); logging in lands on `/issues`.
- In an OpenCode session: ask it to look up Aegra docs or LangGraph semantics
  (the MCP tools should answer) or mention a topic such as human-in-the-loop —
  the `aegra` or `langchain-build-agent` skill should be offered automatically;
  ask it a code question — the `codegraph` tools should answer from the index.
- Start an issue: the backend injected the toolchain at provisioning — the
  agent's session sees the `pipeline_*` reporting tools + the codegraph tools +
  the `playwright_*` browser tools on the role's server (§2), and `codegraph
  status` is healthy in the provisioned worktree (§3). A missing reporting bus
  fails the stage loudly at provisioning with actionable guidance — never a
  silent timeout; a missing/unreachable Playwright service only warns (the
  agents degrade to non-browser probes), it never fails the issue.
