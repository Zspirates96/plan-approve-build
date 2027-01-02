# Dashboard

The plan-approve-build web UI: issue entry, the live run timeline (SSE), the
gate and escalation cards, pipeline-config management, and infrastructure
settings. A Next.js 16 app (TypeScript, Tailwind 4) that proxies everything
to the Aegra orchestration server behind a single-password login — the
browser never talks to the server directly.

This project uses [`next/font`](https://nextjs.org/docs/app/building-your-application/optimizing/fonts) to automatically optimize and load [Geist](https://vercel.com/font), a new font family for Vercel.

## Mobile compatibility

The dashboard must work on phones as well as desktops: base styles are
mobile-first, there is no horizontal page scroll at ~360 px (wide content gets
its own `overflow-x-auto` container), header/toolbar rows wrap
(`flex-wrap`), and interactive targets stay touch-sized. The full rules — and
the pre-merge check at a 360–430 px viewport — live in
[AGENTS.md](./AGENTS.md) under "Mobile compatibility"; follow them for every
UI change.

## Run it (development)

npm is the package manager here (the repo commits `package-lock.json`).

```sh
# create .env.local (no example file is committed — set the two values):
#   DASHBOARD_PASSWORD=<the shared login password>
#   AEGRA_URL=http://localhost:2026     (the dev server from ../docs/setup.md §4)
npm install
npm run dev                        # http://localhost:3000
```

The app root (`app/page.tsx`) is a redirect to `/issues` — the real pages
live under `app/`: `/issues` (the consolidated issue + queue operations
page), `/issues/new` (issue entry), `/issues/<id>` (the thread page: panels,
gate + escalation cards), `/pipeline` (config management), `/settings`
(infrastructure), and `/login`. API route handlers live under `app/api/` —
the Aegra proxy is `app/api/aegra/[...path]/route.ts`.

## Run it (production)

The dashboard ships inside the compose stack — from the repo root, plain
`docker compose` merges `docker-compose.override.yml`, which adds the
`dashboard` service (host port `DASHBOARD_PORT`, default 3000). Set
`DASHBOARD_PASSWORD` (it also signs the session JWT) in the root `.env`:

```sh
docker compose up -d --build       # dashboard on http://localhost:3000
```

Note: `aegra up` passes `-f` explicitly and does **not** merge the override —
for the full stack (with dashboard) use plain `docker compose up -d --build`.

The image builds with `output: "standalone"` (`next.config.ts`) and runs
`node .next/standalone/server.js` — `next start` does NOT work with the
standalone output; a bare-metal production run uses the same command.

## Learn More

To learn more about Next.js, take a look at the following resources:

- [Next.js Documentation](https://nextjs.org/docs) - learn about Next.js features and API.
- [Learn Next.js](https://nextjs.org/learn) - an interactive Next.js tutorial.

The system internals (auth proxy, SSE client, store helpers, the page ↔ store
mapping) live in [docs/architecture.md §10](../docs/architecture.md#10-dashboard);
the full run/deploy story (dev server, compose stack, env vars) is in
[docs/setup.md §8–§9](../docs/setup.md).
