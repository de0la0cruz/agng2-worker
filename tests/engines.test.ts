import { describe, expect, it, vi } from "vitest";

import type { DocumentChunk, NormalizedDocument } from "@agng/document-processing";
import { sha256 } from "@agng/shared";
import { RegexOntology, loadOntologyDatabase, type OntologyMatch } from "@agng/regex-ontology";

import {
  createMarkerAwareSearchProjector,
  IngestionEngine,
  type HostedMapping,
} from "../src/ingestion-engine.js";
import { chunksFromLocatorMap } from "../src/production-runtime.js";
import { CursorInvalidatedError, SyncEngine, type DropboxDelta } from "../src/sync-engine.js";

describe("ingestion lifecycle", () => {
  it("activates a new revision only after hosted processing completes", async () => {
    const events: string[] = [];
    let savedNormalized: NormalizedDocument | undefined;
    const retired: HostedMapping = {
      vectorStoreId: "vs_old",
      hostedFileId: "file_old",
      vectorStoreFileId: "file_old",
      status: "completed",
    };
    const repository = {
      reserveRevision: vi.fn(async () => ({ versionId: "version_new", alreadyActive: false })),
      saveNormalized: vi.fn(async (_versionId: string, normalized: NormalizedDocument) => {
        savedNormalized = normalized;
        events.push("normalized");
      }),
      replaceRegexHits: vi.fn(async (_versionId: string, _hits: readonly OntologyMatch[]) => {
        events.push("regex");
      }),
      activateVersion: vi.fn(async () => {
        events.push("activated");
        return { retired };
      }),
      recordFailure: vi.fn(async () => undefined),
    };
    const vectors = {
      uploadNormalized: vi.fn(async () => {
        events.push("uploaded");
        return {
          vectorStoreId: "vs_new",
          hostedFileId: "file_new",
          vectorStoreFileId: "file_new",
          status: "completed" as const,
        };
      }),
    };
    const engine = new IngestionEngine(
      repository,
      { download: async () => new TextEncoder().encode("AG:NG names the registerial monad.") },
      vectors,
      new RegexOntology(loadOntologyDatabase()),
    );
    const result = await engine.ingest({
      tenantId: "tenant_a",
      corpusRootId: "root_a",
      documentId: "doc_a",
      dropboxFileId: "id:doc_a",
      dropboxRevision: "rev_2",
      path: "/Corpus/doc.txt",
    });
    expect(result.skipped).toBe(false);
    expect(events).toEqual(["normalized", "regex", "uploaded", "activated"]);
    const indexedHits = repository.replaceRegexHits.mock.calls[0]?.[1] ?? [];
    expect(new Set(indexedHits.map((hit) => hit.scope))).toEqual(
      new Set([
        "recommended_high_specificity_alternation",
        "curated_architecture_alternation",
        "defined_terms_alternation",
        "comprehensive_named_phrases_alternation",
        "category:system_names_and_operators",
        "category:register_architecture",
        "category:monad_node_mode_mood_token",
      ]),
    );
    const canonicalHit = indexedHits.find(
      (hit) =>
        hit.scope === "recommended_high_specificity_alternation" &&
        hit.matchedSurfaceForm === "AG:NG",
    );
    expect(canonicalHit).toMatchObject({
      characterEnd: expect.any(Number),
      locator: { lineStart: 1, lineEnd: 1, chunk: 0 },
    });
    expect(canonicalHit?.context).not.toContain("AGNG_LOCATOR");
    if (!savedNormalized || !canonicalHit)
      throw new Error("Expected normalized text and AG:NG hit.");
    expect(
      savedNormalized.markdown.slice(canonicalHit.characterStart, canonicalHit.characterEnd),
    ).toBe("AG:NG");
  });

  it("uses the active marker for each block without counting generated marker lines", async () => {
    let savedNormalized: NormalizedDocument | undefined;
    let indexedHits: readonly OntologyMatch[] = [];
    const repository = {
      reserveRevision: vi.fn(async () => ({ versionId: "version_markdown", alreadyActive: false })),
      saveNormalized: vi.fn(async (_versionId: string, normalized: NormalizedDocument) => {
        savedNormalized = normalized;
      }),
      replaceRegexHits: vi.fn(async (_versionId: string, hits: readonly OntologyMatch[]) => {
        indexedHits = hits;
      }),
      activateVersion: vi.fn(async () => ({})),
      recordFailure: vi.fn(async () => undefined),
    };
    const vectors = {
      uploadNormalized: vi.fn(async () => ({
        vectorStoreId: "vs_markdown",
        hostedFileId: "file_markdown",
        vectorStoreFileId: "file_markdown",
        status: "completed" as const,
      })),
      retire: vi.fn(async () => undefined),
    };
    const engine = new IngestionEngine(
      repository,
      {
        download: async () => new TextEncoder().encode("# Naming\nAG:NG\n# Inflections\nSir Aging"),
      },
      vectors,
      new RegexOntology(loadOntologyDatabase()),
    );

    await engine.ingest({
      tenantId: "tenant_a",
      corpusRootId: "root_a",
      documentId: "doc_markdown",
      dropboxFileId: "id:doc_markdown",
      dropboxRevision: "rev_markdown",
      path: "/Corpus/doc.md",
    });

    const recommendedHits = indexedHits.filter(
      (hit) => hit.scope === "recommended_high_specificity_alternation",
    );
    const acronym = recommendedHits.find((hit) => hit.matchedSurfaceForm === "AG:NG");
    const inflection = recommendedHits.find((hit) => hit.matchedSurfaceForm === "Sir Aging");
    expect(acronym?.locator).toEqual({ heading: "Naming", lineStart: 2, lineEnd: 2, chunk: 0 });
    expect(inflection?.locator).toEqual({
      heading: "Inflections",
      lineStart: 4,
      lineEnd: 4,
      chunk: 0,
    });
    expect(acronym?.context).not.toContain("AGNG_LOCATOR");
    expect(inflection?.context).not.toContain("AGNG_LOCATOR");
    if (!savedNormalized || !acronym || !inflection) {
      throw new Error("Expected normalized Markdown and both canonical naming hits.");
    }
    expect(savedNormalized.markdown.slice(acronym.characterStart, acronym.characterEnd)).toBe(
      "AG:NG",
    );
    expect(savedNormalized.markdown.slice(inflection.characterStart, inflection.characterEnd)).toBe(
      "Sir Aging",
    );
  });
});

describe("marker-aware ontology search view", () => {
  it("removes multiple trusted markers and projects broad source coordinates conservatively", () => {
    const markdown = [
      '<!-- AGNG_LOCATOR {"page":2,"heading":"Naming","paragraph":1,"lineStart":10,"lineEnd":12} -->',
      "AG:NG alpha",
      "",
      '<!-- AGNG_LOCATOR {"page":2,"heading":"Naming","paragraph":2,"lineStart":13,"lineEnd":13} -->',
      "para-real register",
    ].join("\n");
    const chunk: DocumentChunk = {
      index: 0,
      text: markdown,
      checksum: sha256(markdown),
      locator: {
        page: 2,
        heading: "Naming",
        paragraph: 1,
        lineStart: 10,
        lineEnd: 13,
        chunk: 0,
      },
      characterStart: 0,
      characterEnd: markdown.length,
    };
    const view = createMarkerAwareSearchProjector(markdown)(chunk);

    expect(view.text).toBe("AG:NG alpha\n\npara-real register");
    expect(view.text).not.toContain("AGNG_LOCATOR");
    const firstStart = view.text.indexOf("AG:NG");
    const first = view.projectMatch(firstStart, firstStart + "AG:NG".length);
    expect(first.locator).toEqual({
      page: 2,
      heading: "Naming",
      paragraph: 1,
      lineStart: 10,
      lineEnd: 12,
      chunk: 0,
    });
    expect(markdown.slice(first.characterStart, first.characterEnd)).toBe("AG:NG");

    const secondStart = view.text.indexOf("para-real register");
    const second = view.projectMatch(secondStart, secondStart + "para-real register".length);
    expect(second.locator).toEqual({
      page: 2,
      heading: "Naming",
      paragraph: 2,
      lineStart: 13,
      lineEnd: 13,
      chunk: 0,
    });
    expect(markdown.slice(second.characterStart, second.characterEnd)).toBe("para-real register");

    const spanningStart = view.text.indexOf("alpha");
    const spanning = view.projectMatch(spanningStart, view.text.indexOf("register") + 8);
    expect(spanning.locator).toEqual({
      page: 2,
      heading: "Naming",
      lineStart: 10,
      lineEnd: 13,
      chunk: 0,
    });
    expect(spanning.locator).not.toHaveProperty("paragraph");
  });
});

describe("lexical-only overlay backfill inputs", () => {
  it("reconstructs checksum-bound normalized chunks without a source download or vector port", () => {
    const markdown = '<!-- AGNG_LOCATOR {"lineStart":1,"lineEnd":1} -->\nfield modulation';
    const chunks = chunksFromLocatorMap(markdown, {
      "0": {
        locator: { lineStart: 1, lineEnd: 1, chunk: 0 },
        characterStart: 0,
        characterEnd: markdown.length,
        checksum: sha256(markdown),
      },
    });
    expect(chunks).toEqual([
      {
        index: 0,
        text: markdown,
        checksum: sha256(markdown),
        locator: { lineStart: 1, lineEnd: 1, chunk: 0 },
        characterStart: 0,
        characterEnd: markdown.length,
      },
    ]);
  });
});

describe("cursor sync", () => {
  it("continues through every page and applies page plus cursor atomically", async () => {
    const first: DropboxDelta = {
      tag: "file",
      fileId: "id:first",
      revision: "r1",
      path: "/first.txt",
      contentHash: sha256("first"),
      serverModified: "2026-07-13T00:00:00.000Z",
      bytes: 5,
    };
    const second: DropboxDelta = { tag: "deleted", path: "/old.txt" };
    const repository = {
      getCursor: vi.fn(async () => null),
      applyPage: vi.fn(async (_tenant: string, _root: string, entries: DropboxDelta[]) => ({
        ingestionRevisions: entries.flatMap((entry) =>
          entry.tag === "file" ? [entry.revision] : [],
        ),
        deletedDocuments: entries.flatMap((entry) => (entry.tag === "deleted" ? [entry.path] : [])),
      })),
      reconcileSnapshot: vi.fn(async () => ({ deletedDocuments: [] })),
      invalidateCursor: vi.fn(async () => undefined),
    };
    const engine = new SyncEngine(repository, {
      listInitial: async () => ({ entries: [first], cursor: "cursor_1", hasMore: true }),
      listContinue: async () => ({ entries: [second], cursor: "cursor_2", hasMore: false }),
    });
    await expect(
      engine.synchronize({ tenantId: "tenant_a", corpusRootId: "root_a", sourcePath: "/Corpus" }),
    ).resolves.toEqual({
      listed: 2,
      pages: 2,
      ingestionRevisions: ["r1"],
      deletedDocuments: ["/old.txt"],
    });
    expect(repository.applyPage).toHaveBeenCalledTimes(2);
    expect(repository.reconcileSnapshot).not.toHaveBeenCalled();
  });

  it("reconciles from the source root after one invalid cursor", async () => {
    let attempts = 0;
    const repository = {
      getCursor: vi.fn(async () => "stale_cursor"),
      applyPage: vi.fn(async () => ({ ingestionRevisions: [], deletedDocuments: [] })),
      reconcileSnapshot: vi.fn(async () => ({ deletedDocuments: ["doc_absent"] })),
      invalidateCursor: vi.fn(async () => undefined),
    };
    const engine = new SyncEngine(repository, {
      listInitial: async () => ({ entries: [], cursor: "fresh_cursor", hasMore: false }),
      listContinue: async () => {
        attempts += 1;
        throw new CursorInvalidatedError();
      },
    });
    await expect(
      engine.synchronize({ tenantId: "tenant_a", corpusRootId: "root_a", sourcePath: "/Corpus" }),
    ).resolves.toMatchObject({ listed: 0, pages: 1, deletedDocuments: ["doc_absent"] });
    expect(attempts).toBe(1);
    expect(repository.invalidateCursor).toHaveBeenCalledOnce();
    expect(repository.reconcileSnapshot).toHaveBeenCalledWith("tenant_a", "root_a", []);
  });

  it("reconciles a completed full snapshot from stable Dropbox file identifiers", async () => {
    const repository = {
      getCursor: vi.fn(async () => "ignored_for_full_sync"),
      applyPage: vi.fn(async () => ({ ingestionRevisions: [], deletedDocuments: [] })),
      reconcileSnapshot: vi.fn(async () => ({ deletedDocuments: ["doc_removed"] })),
      invalidateCursor: vi.fn(async () => undefined),
    };
    const engine = new SyncEngine(repository, {
      listInitial: async () => ({
        entries: [
          {
            tag: "file" as const,
            fileId: "id:present",
            revision: "r1",
            path: "/present.txt",
            contentHash: sha256("present"),
            serverModified: "2026-07-13T00:00:00.000Z",
            bytes: 7,
          },
        ],
        cursor: "fresh_cursor",
        hasMore: false,
      }),
      listContinue: async () => {
        throw new Error("A full snapshot must start from the source root.");
      },
    });
    await expect(
      engine.synchronize({
        tenantId: "tenant_a",
        corpusRootId: "root_a",
        sourcePath: "/Corpus",
        forceFull: true,
      }),
    ).resolves.toMatchObject({ deletedDocuments: ["doc_removed"] });
    expect(repository.reconcileSnapshot).toHaveBeenCalledWith("tenant_a", "root_a", ["id:present"]);
  });
});
