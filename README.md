# agng2-worker

Background job worker for AGNG2.

## What it is

A Node/TypeScript BullMQ worker (`src/index.ts`, `src/queue.ts`) that processes corpus jobs: Dropbox sync (`sync-engine.ts`), document ingestion and normalization (`ingestion-engine.ts`, `normalized-storage.ts`), synthesis, cleanup, and cloud-member processing (`cloud-member-processing-service.ts`). It writes a heartbeat to Redis, can run in a mock mode that executes deterministic in-process jobs, and includes a terminology reindex script (`src/reindex-terminology.ts`). Tests are in `tests/`.

## Source and scope

This repository is a sanitized, single-folder extract of the `apps/worker` sub-app from the private AGNG2 monorepo, published for peer review.

- It starts from a fresh git history; no history from the private repo is included.
- Workspace packages it depends on (`@agng/*`, declared as `workspace:*` in `package.json`) are **not** included, so it will not install or build on its own.
- Excluded on purpose: environment files, keys and credentials, build output, logs, local runner scripts and execution logs, ledger contents, and anything tied to a specific machine.
- Absolute host paths in the original were replaced with placeholders (`/Users/example-operator`). Paths under `/private/tmp` are the original app's fixed macOS runtime locations, kept as written.

## Status

Not green and not live. See [`STATUS.json`](./STATUS.json). Nothing here claims a green or live state.
