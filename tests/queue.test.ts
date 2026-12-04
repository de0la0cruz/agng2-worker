import { describe, expect, it } from "vitest";

import type { CorpusJob } from "@agng/shared";

import {
  corpusJobBackoffDelay,
  isRetryableWorkerError,
  runWithCorpusRootSerialization,
} from "../src/queue.js";

const syncJob: CorpusJob = {
  kind: "sync_corpus",
  tenantId: "tenant_001",
  requestedByUserId: "user_001",
  idempotencyKey: "sync-idempotency-0001",
  corpusRootId: "root_001",
  dropboxConnectionId: "connection_001",
  mode: "incremental",
};

describe("queue retry policy", () => {
  it("retries transient provider failures but not cancelled or boundary failures", () => {
    expect(
      isRetryableWorkerError(Object.assign(new Error("rate limited"), { code: "rate_limited" })),
    ).toBe(true);
    expect(
      isRetryableWorkerError(Object.assign(new Error("transient"), { code: "dropbox_transient" })),
    ).toBe(true);
    expect(
      isRetryableWorkerError(Object.assign(new Error("cancelled"), { code: "cancelled" })),
    ).toBe(false);
    expect(
      isRetryableWorkerError(
        Object.assign(new Error("unowned"), { code: "cleanup_target_unowned" }),
      ),
    ).toBe(false);
    expect(
      isRetryableWorkerError(
        Object.assign(new Error("quota"), { code: "cloud_provider_result_quota_exceeded" }),
      ),
    ).toBe(false);
    expect(
      isRetryableWorkerError(
        Object.assign(new Error("model"), { code: "cloud_provider_operation_model_mismatch" }),
      ),
    ).toBe(false);
  });

  it("honors carried Retry-After metadata with bounded deterministic jitter", () => {
    const error = Object.assign(new Error("rate limited"), {
      code: "dropbox_rate_limited",
      retryAfterMs: 15_000,
    });
    expect(corpusJobBackoffDelay(1, error, () => 0)).toBe(15_000);
    expect(
      corpusJobBackoffDelay(10, Object.assign(error, { retryAfterMs: 900_000 }), () => 1),
    ).toBe(300_000);
  });
});

describe("corpus-root serialization", () => {
  it("does not overlap operations for the same tenant and corpus root", async () => {
    const events: string[] = [];
    let releaseFirst = (): void => undefined;
    let markFirstStarted = (): void => undefined;
    const firstStarted = new Promise<void>((resolve) => {
      markFirstStarted = resolve;
    });
    const firstGate = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    const first = runWithCorpusRootSerialization(syncJob, async () => {
      events.push("first:start");
      markFirstStarted();
      await firstGate;
      events.push("first:end");
    });
    await firstStarted;
    const second = runWithCorpusRootSerialization(
      { ...syncJob, idempotencyKey: "sync-idempotency-0002" },
      async () => {
        events.push("second:start");
        events.push("second:end");
      },
    );
    await Promise.resolve();
    expect(events).toEqual(["first:start"]);
    releaseFirst();
    await Promise.all([first, second]);
    expect(events).toEqual(["first:start", "first:end", "second:start", "second:end"]);
  });
});
