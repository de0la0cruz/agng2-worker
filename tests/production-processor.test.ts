import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { sha256, type Citation, type CorpusJob, type DocumentIdentity } from "@agng/shared";
import { afterEach, describe, expect, it, vi } from "vitest";

import { LocalNormalizedStorage } from "../src/normalized-storage.js";
import {
  createProductionJobProcessor,
  providerRetryAttemptsForJob,
  type ProductionRuntime,
} from "../src/production-processor.js";
import { classifyWorkerError, renderSynthesisArtifact } from "../src/production-runtime.js";

const tenantId = "11111111-1111-4111-8111-111111111111";
const userId = "user_001";

describe("production processor dispatch", () => {
  it("routes each validated job kind and always closes its runtime", async () => {
    const close = vi.fn(async () => undefined);
    const runtime: ProductionRuntime = {
      synchronize: vi.fn(async () => "sync"),
      ingest: vi.fn(async () => "ingest"),
      synthesize: vi.fn(async () => "synthesis"),
      cleanup: vi.fn(async () => "cleanup"),
      processCloudMember: vi.fn(async () => "cloud"),
      close,
    };
    const processor = createProductionJobProcessor(async () => runtime);
    const jobs: CorpusJob[] = [
      {
        kind: "sync_corpus",
        tenantId,
        requestedByUserId: userId,
        idempotencyKey: "sync-idempotency-0001",
        corpusRootId: "22222222-2222-4222-8222-222222222222",
        dropboxConnectionId: "33333333-3333-4333-8333-333333333333",
        mode: "initial",
      },
      {
        kind: "ingest_revision",
        tenantId,
        requestedByUserId: userId,
        idempotencyKey: "ingest-idempotency-0001",
        corpusRootId: "22222222-2222-4222-8222-222222222222",
        documentId: "44444444-4444-4444-8444-444444444444",
        dropboxFileId: "id:source-one",
        dropboxRevision: "rev-one",
        path: "/Corpus/source.txt",
      },
      {
        kind: "synthesize",
        tenantId,
        requestedByUserId: userId,
        idempotencyKey: "synthesis-idempotency-0001",
        synthesisRunId: "55555555-5555-4555-8555-555555555555",
        corpusRootId: "22222222-2222-4222-8222-222222222222",
        sourceRevisions: [
          {
            documentId: "44444444-4444-4444-8444-444444444444",
            dropboxRevision: "rev-one",
            sourceChecksum: "a".repeat(64),
          },
        ],
      },
      {
        kind: "cleanup_hosted_data",
        tenantId,
        requestedByUserId: userId,
        idempotencyKey: "cleanup-idempotency-0001",
        hostedFileId: "file_001",
        vectorStoreId: "vs_001",
      },
      {
        kind: "process_cloud_member_job",
        ownerTenantId: tenantId,
        tenantId: "77777777-7777-4777-8777-777777777777",
        cloudJobMappingId: "88888888-8888-4888-8888-888888888888",
        cloudJobId: "99999999-9999-4999-8999-999999999999",
        localRunId: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        idempotencyKey: "cloud-member-idempotency-0001",
        claimEnvelopeSha256: "a".repeat(64),
        requestKind: "source_bounded_question",
        frozenProfile: {
          profileId: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
          profileVersion: 1,
          profileChecksum: "b".repeat(64),
        },
      },
    ];

    const outcomes = [];
    for (const job of jobs) outcomes.push(await processor(job, new AbortController().signal));
    expect(outcomes).toEqual(["sync", "ingest", "synthesis", "cleanup", "cloud"]);
    expect(close).toHaveBeenCalledTimes(5);
    expect(providerRetryAttemptsForJob(jobs[0]!)).toBeUndefined();
    expect(providerRetryAttemptsForJob(jobs[4]!)).toBe(1);
  });

  it("closes the runtime after a handler failure and does not create one after cancellation", async () => {
    const close = vi.fn(async () => undefined);
    const runtime: ProductionRuntime = {
      synchronize: vi.fn(async () => {
        throw new Error("remote body must not escape");
      }),
      ingest: vi.fn(),
      synthesize: vi.fn(),
      cleanup: vi.fn(),
      processCloudMember: vi.fn(),
      close,
    };
    const factory = vi.fn(async () => runtime);
    const processor = createProductionJobProcessor(factory);
    const job: CorpusJob = {
      kind: "sync_corpus",
      tenantId,
      requestedByUserId: userId,
      idempotencyKey: "sync-idempotency-0002",
      corpusRootId: "22222222-2222-4222-8222-222222222222",
      dropboxConnectionId: "33333333-3333-4333-8333-333333333333",
      mode: "incremental",
    };
    await expect(processor(job, new AbortController().signal)).rejects.toThrow();
    expect(close).toHaveBeenCalledOnce();

    const controller = new AbortController();
    controller.abort();
    await expect(processor(job, controller.signal)).rejects.toThrow();
    expect(factory).toHaveBeenCalledOnce();
  });
});

describe("production worker redaction and normalized storage", () => {
  const directories: string[] = [];

  afterEach(async () => {
    await Promise.all(
      directories.splice(0).map((directory) => rm(directory, { recursive: true, force: true })),
    );
  });

  it("maps unknown provider failures to a body-free message", () => {
    const secret = "credential-and-document-body";
    const safe = classifyWorkerError(new Error(secret));
    expect(safe.code).toBe("worker_operation_failed");
    expect(safe.message).not.toContain(secret);
  });

  it("renders opaque synthesis markers as stable human-readable citations", () => {
    const document: DocumentIdentity = {
      tenantId,
      corpusRootId: "22222222-2222-4222-8222-222222222222",
      documentId: "44444444-4444-4444-8444-444444444444",
      dropboxFileId: "id:source-one",
      dropboxRevision: "rev-one",
      displayPath: "/Corpus/source.txt",
      sourceChecksum: "a".repeat(64),
      normalizedChecksum: "b".repeat(64),
      extension: ".txt",
    };
    const citation: Citation = {
      id: "citation_passage_one",
      passageId: "passage_one",
      document,
      locator: { heading: "Naming", lineStart: 4, lineEnd: 6 },
      excerpt: "Revision-backed text.",
      passageHash: sha256("Revision-backed text."),
    };
    const rendered = renderSynthesisArtifact({
      title: "Grounded synthesis",
      generatedAt: new Date("2026-07-14T00:00:00.000Z"),
      sources: [document],
      bodyMarkdown: "A grounded claim. [CIT:citation_passage_one]",
      limitations: ["Bounded to the source."],
      citations: [citation],
    });
    expect(rendered).not.toContain("[CIT:");
    expect(rendered).toContain(
      "[Source: /Corpus/source.txt · Dropbox rev rev-one · “Naming” · lines 4–6]",
    );
  });

  it("writes normalized Markdown atomically and returns a non-content locator", async () => {
    const directory = await mkdtemp(join(tmpdir(), "agng-normalized-test-"));
    directories.push(directory);
    const storage = new LocalNormalizedStorage(directory);
    const markdown = "# Source\n\nRevision-backed text.\n";
    const locator = await storage.write({
      tenantId,
      documentVersionId: "66666666-6666-4666-8666-666666666666",
      checksum: sha256(markdown),
      markdown,
    });
    expect(locator).toMatch(/^local-normalized:v1\//u);
    expect(locator).not.toContain("Revision-backed text");
    await expect(
      storage.write({
        tenantId,
        documentVersionId: "66666666-6666-4666-8666-666666666666",
        checksum: sha256(markdown),
        markdown,
      }),
    ).resolves.toBe(locator);
    const storedPath = join(
      directory,
      tenantId,
      "66666666-6666-4666-8666-666666666666",
      `${sha256(markdown)}.md`,
    );
    await expect(readFile(storedPath, "utf8")).resolves.toBe(markdown);
    await storage.deleteDocumentVersions(tenantId, ["66666666-6666-4666-8666-666666666666"]);
    await expect(readFile(storedPath, "utf8")).rejects.toMatchObject({ code: "ENOENT" });
  });
});
