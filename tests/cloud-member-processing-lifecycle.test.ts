import { describe, expect, it } from "vitest";

import {
  ArtifactTypeSchema,
  ProviderModelPolicySchema,
  providerModelPolicyChecksum,
} from "@agng/cloud-contracts";

import {
  CLOUD_SAFE_CITATION_EXCERPT_LIMIT,
  CLOUD_SAFE_CITATION_LIMIT,
  billedProviderFailureReplayDisposition,
  canonicalRecoveryPreserveLocators,
  classifyBilledProviderFailureSettlement,
  classifyPostProviderOutput,
  cloudArtifactSynthesisProfile,
  createPostStartProviderSignal,
  deriveProviderTokenCeilingsWithinBudget,
  preflightCanonicalResultPersistence,
  providerLifecycleDisposition,
  providerUncertaintyEvidenceSha256,
  shouldPublishProviderResult,
} from "../src/cloud-member-processing-service.js";

const base = {
  hasCanonicalResult: false,
  cancellationRequested: false,
  providerRequestMatches: true,
  startReceiptPresent: true,
  releaseProofPresent: false,
  abortProofPresent: false,
};

describe("cloud-member provider crash and cancellation lifecycle", () => {
  it("never preserves a tombstoned cancelled result during crash recovery", () => {
    const locators = {
      resultStorageLocator: "local-cloud-private:v1/artifacts/member/job/result-a.md",
      provenanceStorageLocator: "local-cloud-private:v1/artifacts/member/job/provenance-b.json",
    };
    expect(canonicalRecoveryPreserveLocators({ ...locators, deletedAt: null })).toEqual([
      locators.resultStorageLocator,
      locators.provenanceStorageLocator,
    ]);
    expect(
      canonicalRecoveryPreserveLocators({
        ...locators,
        deletedAt: new Date("2026-07-16T18:00:02.000Z"),
      }),
    ).toEqual([]);
  });

  it("keeps the worst-case member-safe citation detail below the 64 KiB metadata ceiling", () => {
    const citations = Array.from({ length: CLOUD_SAFE_CITATION_LIMIT }, (_, index) => ({
      citationId: `citation-${String(index).padStart(2, "0")}-${"c".repeat(72)}`,
      sourceKind: "member_upload",
      sourceLabel: "s".repeat(240),
      excerpt: "e".repeat(CLOUD_SAFE_CITATION_EXCERPT_LIMIT),
      locatorLabel: "l".repeat(160),
      evidenceSha256: "0".repeat(64),
    }));
    const detail = {
      detailVersion: "agng-member-artifact-detail-v1",
      displayName: "d".repeat(240),
      citations,
      provenance: {
        processingProfileId: "37958a5c-67a0-45d9-9156-465bf28a0990",
        processingProfileVersion: 1,
        processingProfileChecksum: "0".repeat(64),
        sourceCount: 20,
      },
    };
    // Keep headroom for PostgreSQL jsonb's textual spacing and future version keys.
    expect(Buffer.byteLength(JSON.stringify(detail), "utf8")).toBeLessThanOrEqual(60_000);
  });

  it("maps every activated portal artifact type into a bounded synthesis contract", () => {
    const profiles = ArtifactTypeSchema.options.map(
      (artifactType) => [artifactType, cloudArtifactSynthesisProfile(artifactType)] as const,
    );

    expect(profiles).toHaveLength(9);
    expect(Object.fromEntries(profiles)).toMatchObject({
      monograph: { artifactKind: "monograph", displayName: "Monograph" },
      dictionary_entry: { artifactKind: "dictionary_entry", displayName: "Dictionary Entry" },
      summary: { artifactKind: "summary", displayName: "Summary" },
      synthesis: { artifactKind: "synthesis", displayName: "Synthesis" },
      mental_map: { artifactKind: "mental_map", displayName: "Mental Map" },
      conceptual_framework: {
        artifactKind: "conceptual_framework_map",
        displayName: "Conceptual framework",
      },
      schema: { artifactKind: "schema", displayName: "Schema" },
      outline: { displayName: "Outline" },
      flowchart: { artifactKind: "flowchart", displayName: "Flowchart" },
    });
    expect(cloudArtifactSynthesisProfile("outline").artifactKind).toBeUndefined();
    expect(cloudArtifactSynthesisProfile("outline").outline).toHaveLength(4);
  });

  it("permits one call only after the exact cloud start receipt", () => {
    expect(providerLifecycleDisposition({ ...base, status: "start_authorized" })).toBe("call_once");
    expect(
      providerLifecycleDisposition({
        ...base,
        status: "start_authorized",
        startReceiptPresent: false,
      }),
    ).toBe("blocked");
    expect(
      providerLifecycleDisposition({
        ...base,
        status: "start_authorized",
        providerRequestMatches: false,
      }),
    ).toBe("blocked");
  });

  it("never reissues a provider call after the local started transition", () => {
    expect(providerLifecycleDisposition({ ...base, status: "started" })).toBe("uncertain_no_retry");
    expect(
      providerLifecycleDisposition({ ...base, status: "started", cancellationRequested: true }),
    ).toBe("uncertain_no_retry");
    expect(providerLifecycleDisposition({ ...base, status: "settlement_pending" })).toBe(
      "settlement_only",
    );
  });

  it("binds provider uncertainty evidence to the reason and optional known response without usage fabrication", () => {
    const baseEvidence = {
      authorizationId: "37958a5c-67a0-45d9-9156-465bf28a0990",
      providerAuthorizationId: "0aaeaadf-a88e-4665-bb66-36da0fa545c4",
      providerRequestSha256: "1".repeat(64),
      reason: "provider_usage_missing" as const,
      providerResultSha256: "2".repeat(64),
    };
    const first = providerUncertaintyEvidenceSha256(baseEvidence);
    expect(first).toMatch(/^[a-f0-9]{64}$/u);
    expect(providerUncertaintyEvidenceSha256(baseEvidence)).toBe(first);
    expect(
      providerUncertaintyEvidenceSha256({
        ...baseEvidence,
        reason: "provider_usage_outside_authorization",
      }),
    ).not.toBe(first);
    expect(
      providerUncertaintyEvidenceSha256({ ...baseEvidence, providerResultSha256: null }),
    ).not.toBe(first);
  });

  it("blocks cancellation before start and requires cloud unused-release proof to reauthorize", () => {
    expect(
      providerLifecycleDisposition({
        ...base,
        status: "start_authorized",
        cancellationRequested: true,
      }),
    ).toBe("blocked");
    expect(providerLifecycleDisposition({ ...base, status: "expired" })).toBe("blocked");
    expect(
      providerLifecycleDisposition({ ...base, status: "expired", releaseProofPresent: true }),
    ).toBe("reauthorize_after_release");
  });

  it("settles exact usage but suppresses publication when cancellation wins", () => {
    expect(shouldPublishProviderResult(false)).toBe(true);
    expect(shouldPublishProviderResult(true)).toBe(false);
  });

  it("accepts a result at the exact mirrored byte limit and settles without publication at limit + 1", () => {
    expect(
      classifyPostProviderOutput({
        authorizedModel: "authorized-model",
        generatedModel: "authorized-model",
        resultBytes: 1_024,
        maxResultBytes: 1_024,
      }),
    ).toBe("persist");
    expect(
      classifyPostProviderOutput({
        authorizedModel: "authorized-model",
        generatedModel: "authorized-model",
        resultBytes: 1_025,
        maxResultBytes: 1_024,
      }),
    ).toBe("settle_without_publication");
  });

  it("preflights the exact 2 MiB result before storage/result/outbox and leaves all three absent at +1", () => {
    const maximum = 2 * 1024 * 1024;
    const base = {
      authorizedModel: "authorized-model",
      generatedModel: "authorized-model",
      maxResultBytes: maximum,
      deliveryId: "7643992c-1451-4418-b5be-9a2277c59ab8",
      jobId: "37958a5c-67a0-45d9-9156-465bf28a0990",
      resultKind: "source_bounded_answer" as const,
      displayName: "Source-bounded answer",
      resultSha256: "0".repeat(64),
      citations: [],
      provenance: {
        processingProfileId: "0aaeaadf-a88e-4665-bb66-36da0fa545c4",
        processingProfileVersion: 1,
        processingProfileChecksum: "1".repeat(64),
        sourceCount: 1,
      },
      completedAt: "2026-07-16T16:00:00.000Z",
    };
    const persistedEffects = { storage: 0, resultRows: 0, outboxRows: 0 };
    const exactText = "a".repeat(maximum);
    const exact = preflightCanonicalResultPersistence({
      ...base,
      renderedText: exactText,
      resultBytes: Buffer.byteLength(exactText, "utf8"),
    });
    if (exact.disposition === "persist") {
      persistedEffects.storage += 1;
      persistedEffects.resultRows += 1;
      persistedEffects.outboxRows += 1;
      expect(exact.safeProjection.resultBytes).toBe(maximum);
    }
    expect(persistedEffects).toEqual({ storage: 1, resultRows: 1, outboxRows: 1 });

    const rejectedEffects = { storage: 0, resultRows: 0, outboxRows: 0 };
    const overQuotaText = `${exactText}a`;
    const overQuota = preflightCanonicalResultPersistence({
      ...base,
      renderedText: overQuotaText,
      resultBytes: Buffer.byteLength(overQuotaText, "utf8"),
    });
    if (overQuota.disposition === "persist") {
      rejectedEffects.storage += 1;
      rejectedEffects.resultRows += 1;
      rejectedEffects.outboxRows += 1;
    }
    expect(overQuota).toEqual({ disposition: "settle_without_publication" });
    expect(rejectedEffects).toEqual({ storage: 0, resultRows: 0, outboxRows: 0 });
  });

  it("fails a provider-reported model mismatch into non-priced uncertain reconciliation", () => {
    expect(
      classifyPostProviderOutput({
        authorizedModel: "authorized-model",
        generatedModel: "different-model",
        resultBytes: 512,
        maxResultBytes: 1_024,
      }),
    ).toBe("uncertain_without_pricing");
    expect(providerLifecycleDisposition({ ...base, status: "uncertain" })).toBe(
      "uncertain_no_retry",
    );
  });

  it("settles an exact billed validation failure and withholds pricing on model or usage mismatch", () => {
    const authorization = {
      authorizedModel: "authorized-model",
      modelPolicyId: "authorized-model-policy",
      inputMicrousdPerMillionTokens: 1_000_000,
      outputMicrousdPerMillionTokens: 2_000_000,
      maximumInputTokens: 1_000,
      maximumOutputTokens: 500,
      maximumTotalTokens: 1_500,
      maximumMicrousd: 2_000,
    };
    const exactOperation = {
      model: "authorized-model",
      durationMs: 20,
      retryCount: 0,
      usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
    };
    expect(
      classifyBilledProviderFailureSettlement({
        ...authorization,
        observedOperation: exactOperation,
      }),
    ).toEqual({
      disposition: "settle",
      usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
      actualMicrousd: 200,
    });
    expect(
      classifyBilledProviderFailureSettlement({
        ...authorization,
        observedOperation: { ...exactOperation, model: "other-model" },
      }),
    ).toMatchObject({ disposition: "uncertain", reason: "model_mismatch" });
    expect(
      classifyBilledProviderFailureSettlement({
        ...authorization,
        observedOperation: {
          ...exactOperation,
          usage: { inputTokens: 100, outputTokens: 50, totalTokens: 149 },
        },
      }),
    ).toMatchObject({ disposition: "uncertain", reason: "usage_invalid" });
    expect(
      classifyBilledProviderFailureSettlement({
        ...authorization,
        observedOperation: {
          ...exactOperation,
          usage: { inputTokens: 1_001, outputTokens: 50, totalTokens: 1_051 },
        },
      }),
    ).toMatchObject({ disposition: "uncertain", reason: "usage_invalid" });
  });

  it("replays the exact terminal failure settlement but conflicts on changed evidence", () => {
    const common = {
      currentStatus: "settlement_pending",
      currentProviderResultSha256: "a".repeat(64),
      currentInputTokens: 100,
      currentOutputTokens: 50,
      currentTotalTokens: 150,
      currentActualMicrousd: 200,
      providerResultSha256: "a".repeat(64),
      usage: { inputTokens: 100, outputTokens: 50, totalTokens: 150 },
      actualMicrousd: 200,
    };
    expect(billedProviderFailureReplayDisposition(common)).toBe("replay");
    expect(
      billedProviderFailureReplayDisposition({
        ...common,
        currentProviderResultSha256: "b".repeat(64),
      }),
    ).toBe("conflict");
    expect(billedProviderFailureReplayDisposition({ ...common, currentStatus: "started" })).toBe(
      "stage",
    );
  });

  it("does not forward user cancellation into an already-started provider call", () => {
    const processing = new AbortController();
    const providerSignal = createPostStartProviderSignal({
      processingSignal: processing.signal,
      timeoutMs: 60_000,
    });
    processing.abort(new Error("owner_cancelled_during_provider_call"));
    expect(processing.signal.aborted).toBe(true);
    expect(providerSignal.aborted).toBe(false);
  });

  it("reduces output ceilings to an exactly priced budget and rejects an unsafe minimum", () => {
    const core = {
      policyVersion: "agng-model-policy-v1" as const,
      id: "bounded-model-v1",
      model: "bounded-model",
      inputMicrousdPerMillionTokens: 1_000_000,
      outputMicrousdPerMillionTokens: 2_000_000,
    };
    const modelPolicy = ProviderModelPolicySchema.parse({
      ...core,
      checksum: providerModelPolicyChecksum(core),
    });
    expect(
      deriveProviderTokenCeilingsWithinBudget({
        modelPolicy,
        maximumInputTokens: 100,
        requestedMaximumOutputTokens: 100,
        minimumOutputTokens: 10,
        budgetMicrousd: 140,
      }),
    ).toEqual({
      maximumInputTokens: 100,
      maximumOutputTokens: 20,
      maximumTotalTokens: 120,
      maximumMicrousd: 140,
    });
    expect(
      deriveProviderTokenCeilingsWithinBudget({
        modelPolicy,
        maximumInputTokens: 100,
        requestedMaximumOutputTokens: 100,
        minimumOutputTokens: 10,
        budgetMicrousd: 119,
      }),
    ).toBeUndefined();
  });

  it("requires an exact abort receipt before replacing a cloud-started, locally uncalled authorization", () => {
    expect(providerLifecycleDisposition({ ...base, status: "abort_requested" })).toBe(
      "wait_for_abort",
    );
    expect(providerLifecycleDisposition({ ...base, status: "aborted" })).toBe("blocked");
    expect(
      providerLifecycleDisposition({ ...base, status: "aborted", abortProofPresent: true }),
    ).toBe("reauthorize_after_abort");
  });
});
