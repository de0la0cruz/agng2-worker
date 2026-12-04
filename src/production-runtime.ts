import { randomUUID } from "node:crypto";

import { and, asc, desc, eq, inArray, isNull, lt, ne, notExists, or, sql } from "drizzle-orm";

import {
  artifactKindSchema,
  buildDeterministicSynthesisPlan,
  coverageModeSchema,
  documentRevisionKey,
  evidencePacketSchema,
  loadCorpus17ReadingProtocol,
  readingProtocolInstruction,
  type AiAdapter,
  type FrozenSynthesisSource,
  type SynthesisInput,
} from "@agng/ai";
import {
  activeDocumentVersions,
  auditEvents,
  cleanupRuns,
  corpusRoots,
  createTenantRepository,
  materializeCorpus17Binding,
  documentVersions,
  documents,
  documentRegexOverlayIndexes,
  dropboxConnections,
  normalizedDocuments,
  ontologyComponents,
  openaiFileMappings,
  openaiVectorStores,
  outputArtifacts,
  outputRoots,
  regexCategories,
  regexCalibrationOverlays,
  regexDatabaseVersions,
  regexTermHits,
  regexTerms,
  retrievalRunSources,
  retrievedPassages,
  syncCursors,
  syncRuns,
  synthesisCitations,
  synthesisRuns,
  synthesisSources,
  type Database,
  type NormalizedChunkLocator,
} from "@agng/db";
import {
  DropboxAdapterError,
  normalizeDropboxPath,
  RealDropboxAdapter,
  TokenEncryptionKeyring,
  type DropboxAdapter,
  type DropboxEntry,
} from "@agng/dropbox";
import {
  DocumentProcessingError,
  INGESTION_VERSION,
  type DocumentChunk,
  type NormalizedDocument,
} from "@agng/document-processing";
import {
  AUDITED_CORPUS_BOUNDARY_PROFILE,
  AUDITED_CORPUS_SOURCE_COUNT,
  FIELD_MODULATION_OVERLAY_ID,
  FIELD_MODULATION_OVERLAY_SHA256,
  FIELD_MODULATION_OVERLAY_VERSION,
  ONTOLOGY_DATABASE_SHA256,
  type OntologyMatch,
  type RegexOntology,
} from "@agng/regex-ontology";
import {
  formatCitation,
  retryAfterMsFromError,
  renderCitationMarkers,
  sha256,
  type Citation,
  type CleanupJob,
  type CloudMemberJob,
  type IngestJob,
  type SyncJob,
  type SynthesisJob,
} from "@agng/shared";

import {
  createMarkerAwareSearchProjector,
  IngestionEngine,
  type HostedMapping,
  type IngestionProgress,
  type IngestionRepository,
  type IngestionRevision,
  type IngestionVectorPort,
} from "./ingestion-engine.js";
import { LocalNormalizedStorage } from "./normalized-storage.js";
import {
  CursorInvalidatedError,
  SyncEngine,
  type DropboxDelta,
  type SyncDropboxPort,
  type SyncRepository,
} from "./sync-engine.js";
import type { ProductionRuntime } from "./production-processor.js";
import { processCloudMemberJob } from "./cloud-member-processing-service.js";

const TERMS_SHA256 = "673675af7ff6658ba350dacc3bde1d28917ba20a2df025db8d53926845d14607";
const GUIDE_SHA256 = "c7730916ae1819045feb410a2172cb1280b8c5dd7f113a259b6655826936efcc";
const TOKEN_KEY_VERSION_FALLBACK = "v1";
const VECTOR_LIFECYCLE_PREFIX = "active-v2";
const PENDING_REMOTE_PREFIX = "pending:";

interface DatabaseProductionRuntimeOptions {
  database: Database;
  closeDatabase: () => Promise<void>;
  ai: AiAdapter;
  ontology: RegexOntology;
  tokenKey: Uint8Array;
  dropbox: {
    appKey: string;
    appSecret: string;
    redirectUri: string;
  };
  storage?: LocalNormalizedStorage;
  providerModel: string;
  now?: () => Date;
}

interface ConnectionRecord {
  id: string;
  encryptedRefreshToken: string;
  tokenKeyVersion: string;
  tokenExpiresAt: Date | null;
}

interface IngestionRecord extends IngestionRevision {
  versionId: string;
  connectionId: string;
  byteSize: number;
  serverModifiedAt: Date;
}

export class DatabaseProductionRuntime implements ProductionRuntime {
  readonly #db: Database;
  readonly #closeDatabase: () => Promise<void>;
  readonly #ai: AiAdapter;
  readonly #ontology: RegexOntology;
  readonly #tokenKey: Uint8Array;
  readonly #dropboxOptions: DatabaseProductionRuntimeOptions["dropbox"];
  readonly #storage: LocalNormalizedStorage;
  readonly #providerModel: string;
  readonly #now: () => Date;

  constructor(options: DatabaseProductionRuntimeOptions) {
    this.#db = options.database;
    this.#closeDatabase = options.closeDatabase;
    this.#ai = options.ai;
    this.#ontology = options.ontology;
    this.#tokenKey = options.tokenKey;
    this.#dropboxOptions = options.dropbox;
    this.#storage = options.storage ?? new LocalNormalizedStorage();
    this.#providerModel = options.providerModel;
    this.#now = options.now ?? (() => new Date());
  }

  close(): Promise<void> {
    return this.#closeDatabase();
  }

  async synchronize(job: SyncJob, signal: AbortSignal): Promise<unknown> {
    await this.#authorize(job.tenantId, job.requestedByUserId);
    signal.throwIfAborted();
    const [run] = await this.#db
      .select()
      .from(syncRuns)
      .where(
        and(
          eq(syncRuns.tenantId, job.tenantId),
          eq(syncRuns.corpusRootId, job.corpusRootId),
          eq(syncRuns.idempotencyKey, job.idempotencyKey),
        ),
      )
      .limit(1);
    if (!run)
      throw new WorkerJobError(
        "sync_run_missing",
        "The queued synchronization run is unavailable.",
      );
    if (run.status === "completed") return { status: "completed", idempotent: true };
    if (run.status === "cancelled" || run.cancelRequestedAt) {
      await this.#markSyncCancelled(job.tenantId, run.id);
      return { status: "cancelled", idempotent: true };
    }

    const [root] = await this.#db
      .select({
        id: corpusRoots.id,
        connectionId: corpusRoots.connectionId,
        sourcePath: corpusRoots.normalizedPath,
        boundaryProfile: corpusRoots.boundaryProfile,
        includedDropboxFileIds: corpusRoots.includedDropboxFileIds,
        status: corpusRoots.status,
        consentId: corpusRoots.consentId,
      })
      .from(corpusRoots)
      .where(
        and(
          eq(corpusRoots.tenantId, job.tenantId),
          eq(corpusRoots.id, job.corpusRootId),
          isNull(corpusRoots.deletedAt),
        ),
      )
      .limit(1);
    if (!root || root.status !== "active" || !root.consentId) {
      throw new WorkerJobError(
        "corpus_root_unavailable",
        "The corpus root is inactive or lacks synchronization consent.",
      );
    }
    if (root.connectionId !== job.dropboxConnectionId) {
      throw new WorkerJobError(
        "connection_mismatch",
        "The synchronization connection does not own this corpus root.",
      );
    }
    if (
      root.boundaryProfile === AUDITED_CORPUS_BOUNDARY_PROFILE &&
      (root.includedDropboxFileIds.length !== AUDITED_CORPUS_SOURCE_COUNT ||
        new Set(root.includedDropboxFileIds).size !== AUDITED_CORPUS_SOURCE_COUNT)
    ) {
      throw new WorkerJobError(
        "corpus18_boundary_incomplete",
        "The audited Corpus-18 boundary must contain exactly 18 unique Dropbox file identities.",
      );
    }

    const dropbox = await this.#createDropbox(job.tenantId, root.connectionId);
    const syncRepository = new DatabaseSyncRepository(this.#db);
    const sync = new SyncEngine(
      syncRepository,
      createSyncDropboxPort(
        dropbox,
        signal,
        root.boundaryProfile === AUDITED_CORPUS_BOUNDARY_PROFILE
          ? new Set(root.includedDropboxFileIds)
          : undefined,
      ),
    );
    const startedAt = this.#now();
    const started = await this.#db
      .update(syncRuns)
      .set({
        status: "running",
        startedAt,
        finishedAt: null,
        errorCode: null,
        errorMessage: null,
      })
      .where(
        and(
          eq(syncRuns.tenantId, job.tenantId),
          eq(syncRuns.id, run.id),
          isNull(syncRuns.cancelRequestedAt),
        ),
      )
      .returning({ id: syncRuns.id });
    if (started.length !== 1) {
      await this.#markSyncCancelled(job.tenantId, run.id);
      return { status: "cancelled", idempotent: true };
    }
    await this.#audit(job.tenantId, job.requestedByUserId, "sync.started", "sync_run", run.id, {
      mode: job.mode,
    });

    try {
      const synchronized = await sync.synchronize({
        tenantId: job.tenantId,
        corpusRootId: job.corpusRootId,
        sourcePath: root.sourcePath,
        forceFull: job.mode === "initial" || job.mode === "reconcile",
        onPage: async ({ listed, pages }) => {
          signal.throwIfAborted();
          await this.#assertSyncNotCancelled(job.tenantId, run.id, signal);
          await this.#db
            .update(syncRuns)
            .set({ metrics: { listedFiles: listed, retries: 0, failures: 0 } })
            .where(and(eq(syncRuns.tenantId, job.tenantId), eq(syncRuns.id, run.id)));
          if (pages < 1) throw new Error("Synchronization page accounting is invalid.");
        },
      });

      let downloadedBytes = 0;
      let parsedCharacters = 0;
      let regexHitsCount = 0;
      let uploadedFiles = 0;
      const pendingVersionIds = await this.#listPendingIngestionVersionIds(
        job.tenantId,
        job.corpusRootId,
      );
      const ingestionVersionIds = [
        ...new Set([...synchronized.ingestionRevisions, ...pendingVersionIds]),
      ];
      for (const versionId of ingestionVersionIds) {
        signal.throwIfAborted();
        await this.#assertSyncNotCancelled(job.tenantId, run.id, signal);
        const ingested = await this.#ingestVersionById(
          job.tenantId,
          job.corpusRootId,
          versionId,
          dropbox,
          signal,
          async (progress: IngestionProgress) => {
            await this.#assertSyncNotCancelled(job.tenantId, run.id, signal);
            downloadedBytes += progress.metrics?.downloadedBytes ?? 0;
            parsedCharacters += progress.metrics?.parsedCharacters ?? 0;
            regexHitsCount += progress.metrics?.regexHits ?? 0;
            if (progress.stage === "uploaded") uploadedFiles += 1;
          },
        );
        void ingested;
      }
      const overlayBackfill = await this.#backfillCalibrationOverlay(
        job.tenantId,
        job.corpusRootId,
        signal,
      );
      regexHitsCount += overlayBackfill.hitCount;
      const corpus17Binding =
        root.boundaryProfile === AUDITED_CORPUS_BOUNDARY_PROFILE
          ? await materializeCorpus17Binding({
              db: this.#db,
              tenantId: job.tenantId,
              corpusRootId: job.corpusRootId,
              ontologyRuntimeSha256: this.#ontology.runtimeChecksum,
              readingProtocolSha256: loadCorpus17ReadingProtocol().checksum,
            })
          : undefined;
      const pendingDeletedDocumentIds = await this.#listPendingDeletedDocumentIds(
        job.tenantId,
        job.corpusRootId,
      );
      const deletedDocumentIds = [
        ...new Set([...synchronized.deletedDocuments, ...pendingDeletedDocumentIds]),
      ];
      for (const documentId of deletedDocumentIds) {
        signal.throwIfAborted();
        await this.#retireDeletedDocument(job.tenantId, documentId, signal);
      }

      const finishedAt = this.#now();
      const [cursor] = await this.#db
        .select({ cursor: syncCursors.cursor })
        .from(syncCursors)
        .where(
          and(
            eq(syncCursors.tenantId, job.tenantId),
            eq(syncCursors.corpusRootId, job.corpusRootId),
          ),
        )
        .limit(1);
      await this.#db
        .update(syncRuns)
        .set({
          status: "completed",
          finishedAt,
          cursorAfter: cursor?.cursor ?? null,
          metrics: {
            listedFiles: synchronized.listed,
            downloadedBytes,
            parsedCharacters,
            regexHits: regexHitsCount,
            uploadedFiles,
            failures: 0,
            retries: 0,
            durationMs: Math.max(0, finishedAt.valueOf() - startedAt.valueOf()),
          },
          errorCode: null,
          errorMessage: null,
        })
        .where(and(eq(syncRuns.tenantId, job.tenantId), eq(syncRuns.id, run.id)));
      await this.#audit(job.tenantId, job.requestedByUserId, "sync.completed", "sync_run", run.id, {
        listedFiles: synchronized.listed,
        ingestedRevisions: ingestionVersionIds.length,
        overlayIndexedDocuments: overlayBackfill.documentCount,
        overlayHits: overlayBackfill.hitCount,
        deletedDocuments: deletedDocumentIds.length,
        ...(corpus17Binding
          ? {
              corpus17BindingSha256: corpus17Binding.bindingSha256,
              corpus17SourceCount: corpus17Binding.entries.length,
            }
          : {}),
      });
      return {
        status: "completed",
        listed: synchronized.listed,
        pages: synchronized.pages,
        ingested: ingestionVersionIds.length,
        overlayIndexed: overlayBackfill.documentCount,
        deleted: deletedDocumentIds.length,
      };
    } catch (error) {
      const safe = classifyWorkerError(error, signal);
      if (safe.code === "authentication_required" || safe.code === "revoked") {
        await this.#db
          .update(dropboxConnections)
          .set({
            status: "reauthorization_required",
            lastErrorCode: safe.code,
            updatedAt: this.#now(),
          })
          .where(
            and(
              eq(dropboxConnections.tenantId, job.tenantId),
              eq(dropboxConnections.id, root.connectionId),
              eq(dropboxConnections.status, "active"),
            ),
          );
      }
      await this.#db
        .update(syncRuns)
        .set({
          status: safe.code === "cancelled" ? "cancelled" : "failed",
          finishedAt: this.#now(),
          errorCode: safe.code,
          errorMessage: safe.message,
        })
        .where(and(eq(syncRuns.tenantId, job.tenantId), eq(syncRuns.id, run.id)));
      await this.#audit(job.tenantId, job.requestedByUserId, "sync.failed", "sync_run", run.id, {
        errorCode: safe.code,
      });
      throw safe;
    }
  }

  async ingest(job: IngestJob, signal: AbortSignal): Promise<unknown> {
    await this.#authorize(job.tenantId, job.requestedByUserId);
    signal.throwIfAborted();
    const record = await this.#loadIngestionRecord(
      job.tenantId,
      job.corpusRootId,
      job.documentId,
      job.dropboxRevision,
    );
    if (
      record.dropboxFileId !== job.dropboxFileId ||
      record.path !== normalizeDropboxPath(job.path)
    ) {
      throw new WorkerJobError(
        "frozen_revision_mismatch",
        "The ingestion job does not match its stored Dropbox revision.",
      );
    }
    const dropbox = await this.#createDropbox(job.tenantId, record.connectionId);
    const result = await this.#ingestRecord(record, dropbox, signal);
    await this.#audit(
      job.tenantId,
      job.requestedByUserId,
      "ingestion.completed",
      "document_version",
      record.versionId,
      {
        skipped: result.skipped,
      },
    );
    return { status: "completed", ...result };
  }

  async synthesize(job: SynthesisJob, signal: AbortSignal): Promise<unknown> {
    await this.#authorize(job.tenantId, job.requestedByUserId);
    signal.throwIfAborted();
    const [run] = await this.#db
      .select()
      .from(synthesisRuns)
      .where(
        and(
          eq(synthesisRuns.tenantId, job.tenantId),
          eq(synthesisRuns.id, job.synthesisRunId),
          eq(synthesisRuns.corpusRootId, job.corpusRootId),
          eq(synthesisRuns.idempotencyKey, job.idempotencyKey),
        ),
      )
      .limit(1);
    if (!run)
      throw new WorkerJobError("synthesis_run_missing", "The queued synthesis run is unavailable.");
    if (
      run.status === "awaiting_approval" ||
      run.status === "approved" ||
      run.status === "completed"
    ) {
      return { status: run.status, idempotent: true };
    }
    if (run.status === "cancelled" || run.cancelRequestedAt) {
      await this.#db
        .update(synthesisRuns)
        .set({ status: "cancelled", completedAt: this.#now() })
        .where(and(eq(synthesisRuns.tenantId, job.tenantId), eq(synthesisRuns.id, run.id)));
      return { status: "cancelled", idempotent: true };
    }
    if (!run.retrievalRunId) {
      throw new WorkerJobError(
        "retrieval_manifest_missing",
        "Synthesis requires a frozen retrieval manifest.",
      );
    }

    const versionIds = await this.#validateSynthesisJobSources(job, run.retrievalRunId);
    const tenantRepository = createTenantRepository(this.#db, job.tenantId);
    await tenantRepository.freezeSynthesisSources(run.id, versionIds);
    const sourceRows = await this.#db
      .select({
        tenantId: synthesisSources.tenantId,
        corpusRootId: synthesisSources.corpusRootId,
        documentId: synthesisSources.documentId,
        dropboxFileId: synthesisSources.dropboxFileId,
        dropboxRevision: synthesisSources.dropboxRevision,
        displayPath: synthesisSources.displayPath,
        sourceChecksum: synthesisSources.sourceSha256,
        normalizedChecksum: synthesisSources.normalizedSha256,
        extension: documents.extension,
      })
      .from(synthesisSources)
      .innerJoin(
        documents,
        and(
          eq(documents.tenantId, synthesisSources.tenantId),
          eq(documents.id, synthesisSources.documentId),
        ),
      )
      .where(
        and(
          eq(synthesisSources.tenantId, job.tenantId),
          eq(synthesisSources.synthesisRunId, run.id),
        ),
      )
      .orderBy(asc(synthesisSources.ordinal));
    const passages = await this.#db
      .select()
      .from(retrievedPassages)
      .where(
        and(
          eq(retrievedPassages.tenantId, job.tenantId),
          eq(retrievedPassages.retrievalRunId, run.retrievalRunId),
          inArray(
            retrievedPassages.documentId,
            sourceRows.map((source) => source.documentId),
          ),
        ),
      )
      .orderBy(asc(retrievedPassages.fusedRank));
    if (passages.length === 0) {
      throw new WorkerJobError(
        "insufficient_evidence",
        "No revision-backed retrieved passages are available for this synthesis.",
      );
    }
    const sources: FrozenSynthesisSource[] = sourceRows;
    const sourceByDocument = new Map(sources.map((source) => [source.documentId, source] as const));
    const evidence: Citation[] = passages.map((passage) => {
      const source = sourceByDocument.get(passage.documentId);
      if (!source || source.dropboxRevision !== passage.dropboxRevision) {
        throw new WorkerJobError(
          "source_boundary_violation",
          "A retrieved passage is outside the frozen synthesis revisions.",
        );
      }
      return {
        id: `citation_${passage.id}`,
        passageId: passage.id,
        document: source,
        locator: passage.locator,
        excerpt: passage.excerpt.slice(0, 4_000),
        passageHash: passage.excerptSha256,
      };
    });
    const phase7 = run.artifactKind
      ? parsePhase7SynthesisConfiguration(run.retrievalConfiguration)
      : undefined;
    const protocol = phase7 ? loadCorpus17ReadingProtocol() : undefined;
    if (
      phase7 &&
      (!run.readingProtocolId ||
        run.readingProtocolId !== protocol?.protocol.protocol_id ||
        run.readingProtocolVersion !== protocol.protocol.version ||
        run.readingProtocolSha256 !== protocol.checksum ||
        run.readingPlanSha256 !== phase7.readingPlanSha256 ||
        run.evidencePacketSha256 !== phase7.evidencePacketSha256 ||
        run.evidenceContentFingerprint !== phase7.evidenceContentFingerprint ||
        run.corpus17BindingSha256 !== phase7.bindingSha256 ||
        run.ontologyRuntimeSha256 !== this.#ontology.runtimeChecksum)
    ) {
      throw new WorkerJobError(
        "phase7_runtime_identity_mismatch",
        "The synthesis protocol, binding, plan, packet, or ontology identity does not match the loaded worker.",
      );
    }
    const input: SynthesisInput = {
      runId: run.id,
      tenantId: job.tenantId,
      workspaceId: job.tenantId,
      corpusRootId: job.corpusRootId,
      corpusRootIds: [...new Set(sources.map((source) => source.corpusRootId))].sort(),
      recipe: run.recipe,
      ...(run.artifactKind ? { artifactKind: artifactKindSchema.parse(run.artifactKind) } : {}),
      ...(run.artifactTitle ? { artifactTitle: run.artifactTitle } : {}),
      coverageMode: coverageModeSchema.parse(run.coverageMode),
      goal: run.goal?.trim() || `Create a source-grounded ${run.recipe.replaceAll("_", " ")}.`,
      outline: run.requestedOutline ?? [],
      sources,
      evidence,
      regexScope: run.regexScopes[0] ?? "recommended_high_specificity_alternation",
      regexCategories: run.regexCategories,
      ...(phase7 && protocol
        ? {
            readingProtocol: {
              id: protocol.protocol.protocol_id,
              version: protocol.protocol.version,
              promptVersion: protocol.protocol.prompt_version,
              sha256: protocol.checksum,
              instructions: readingProtocolInstruction(protocol),
            },
            readingPlanSha256: phase7.readingPlanSha256,
            evidencePacketSha256: phase7.evidencePacketSha256,
            evidenceContentFingerprint: phase7.evidenceContentFingerprint,
            allowedConceptIds: phase7.evidencePacket.conceptIds,
            allowedSenseIds: phase7.evidencePacket.senseIds,
            allowedRelationIds: phase7.evidencePacket.relations.map(
              (relation) => relation.relationId,
            ),
            allowedHyperedgeIds: phase7.evidencePacket.hyperedgeIds,
            allowedRecursionIds: phase7.evidencePacket.recursionIds,
          }
        : {}),
    };
    const startedAt = this.#now();
    const started = await this.#db
      .update(synthesisRuns)
      .set({
        status: "running",
        startedAt,
        completedAt: null,
        errorCode: null,
        errorMessage: null,
      })
      .where(
        and(
          eq(synthesisRuns.tenantId, job.tenantId),
          eq(synthesisRuns.id, run.id),
          inArray(synthesisRuns.status, ["queued", "running", "failed"]),
          isNull(synthesisRuns.cancelRequestedAt),
        ),
      )
      .returning({ id: synthesisRuns.id });
    if (started.length !== 1) {
      const [current] = await this.#db
        .select({
          status: synthesisRuns.status,
          cancelRequestedAt: synthesisRuns.cancelRequestedAt,
        })
        .from(synthesisRuns)
        .where(and(eq(synthesisRuns.tenantId, job.tenantId), eq(synthesisRuns.id, run.id)))
        .limit(1);
      if (!current) {
        throw new WorkerJobError(
          "synthesis_run_missing",
          "The queued synthesis run is unavailable.",
        );
      }
      if (current.status === "cancelled" || current.cancelRequestedAt) {
        await this.#db
          .update(synthesisRuns)
          .set({ status: "cancelled", completedAt: this.#now() })
          .where(and(eq(synthesisRuns.tenantId, job.tenantId), eq(synthesisRuns.id, run.id)));
        return { status: "cancelled", idempotent: true };
      }
      if (
        current.status === "awaiting_approval" ||
        current.status === "approved" ||
        current.status === "completed"
      ) {
        return { status: current.status, idempotent: true };
      }
      throw new WorkerJobError(
        "synthesis_state_changed",
        "The synthesis state changed before processing could begin.",
      );
    }
    await this.#audit(
      job.tenantId,
      job.requestedByUserId,
      "synthesis.started",
      "synthesis_run",
      run.id,
      {
        recipe: run.recipe,
        sourceCount: sources.length,
      },
    );

    try {
      signal.throwIfAborted();
      const plan = buildDeterministicSynthesisPlan(input);
      const drafted = await this.#ai.draftSynthesis({ input, plan }, signal);
      const cited = evidence.filter((citation) =>
        drafted.value.citedCitationIds.includes(citation.id),
      );
      const finalMarkdown = renderSynthesisArtifact({
        title: drafted.value.title,
        generatedAt: this.#now(),
        sources,
        bodyMarkdown: drafted.value.bodyMarkdown,
        limitations: drafted.value.limitations,
        citations: cited,
      });
      const durationMs = Math.max(0, this.#now().valueOf() - startedAt.valueOf());
      await this.#db.transaction(async (transaction) => {
        const [current] = await transaction
          .select({
            status: synthesisRuns.status,
            cancelRequestedAt: synthesisRuns.cancelRequestedAt,
          })
          .from(synthesisRuns)
          .where(and(eq(synthesisRuns.tenantId, job.tenantId), eq(synthesisRuns.id, run.id)))
          .limit(1)
          .for("update");
        if (!current || current.status !== "running" || current.cancelRequestedAt) {
          throw new WorkerJobError(
            "cancelled",
            "The synthesis was cancelled before its draft could be committed.",
          );
        }
        await transaction
          .delete(synthesisCitations)
          .where(
            and(
              eq(synthesisCitations.tenantId, job.tenantId),
              eq(synthesisCitations.synthesisRunId, run.id),
            ),
          );
        if (cited.length > 0) {
          await transaction.insert(synthesisCitations).values(
            cited.map((citation, ordinal) => ({
              tenantId: job.tenantId,
              synthesisRunId: run.id,
              retrievalRunId: run.retrievalRunId as string,
              retrievedPassageId: citation.passageId,
              marker: `[CIT:${citation.id}]`,
              displayText: formatCitation(citation),
              ordinal,
            })),
          );
        }
        await transaction
          .update(synthesisRuns)
          .set({
            status: "awaiting_approval",
            synthesisPlan: plan,
            draftMarkdown: drafted.value.bodyMarkdown,
            finalMarkdown,
            citationValidation: {
              valid: true,
              errors: [],
              citedIds: drafted.value.citedCitationIds,
              checkedAt: this.#now().toISOString(),
            },
            ...(phase7 && protocol
              ? {
                  methodTrace: {
                    protocolId: protocol.protocol.protocol_id,
                    protocolVersion: protocol.protocol.version,
                    protocolSha256: protocol.checksum,
                    bindingSha256: phase7.bindingSha256,
                    readingPlanSha256: phase7.readingPlanSha256,
                    evidencePacketSha256: phase7.evidencePacketSha256,
                    evidenceContentFingerprint: phase7.evidenceContentFingerprint,
                    artifactKind: run.artifactKind as string,
                    coverageMode: coverageModeSchema.parse(run.coverageMode),
                    conceptIds: drafted.value.conceptIdsUsed,
                    senseIds: drafted.value.senseIdsUsed,
                    relationIds: drafted.value.relationIdsUsed,
                    hyperedgeIds: drafted.value.hyperedgeIdsUsed,
                    recursionIds: drafted.value.recursionIdsUsed,
                    coverage: phase7.evidencePacket.coverage,
                    validationIssueCodes: drafted.value.validationIssueCodes,
                    repairCount: 0,
                  },
                  validationIssueCodes: drafted.value.validationIssueCodes,
                }
              : {}),
            openaiRequestId: drafted.operation.requestId ?? drafted.operation.responseId ?? null,
            usage: compactUsage(drafted.operation.usage),
            metrics: {
              retrievedPassages: evidence.length,
              generatedBytes: Buffer.byteLength(finalMarkdown, "utf8"),
              durationMs,
              retries: drafted.operation.retryCount,
              failures: 0,
            },
            retryCount: run.retryCount + drafted.operation.retryCount,
            previewedAt: this.#now(),
            errorCode: null,
            errorMessage: null,
          })
          .where(and(eq(synthesisRuns.tenantId, job.tenantId), eq(synthesisRuns.id, run.id)));
      });
      await this.#audit(
        job.tenantId,
        job.requestedByUserId,
        "synthesis.draft_ready",
        "synthesis_run",
        run.id,
        {
          sourceCount: sources.length,
          citationCount: cited.length,
        },
      );
      return {
        status: "awaiting_approval",
        synthesisRunId: run.id,
        sourceCount: sources.length,
        citationCount: cited.length,
      };
    } catch (error) {
      const safe = classifyWorkerError(error, signal);
      await this.#db
        .update(synthesisRuns)
        .set({
          status: safe.code === "cancelled" ? "cancelled" : "failed",
          completedAt: this.#now(),
          errorCode: safe.code,
          errorMessage: safe.message,
        })
        .where(and(eq(synthesisRuns.tenantId, job.tenantId), eq(synthesisRuns.id, run.id)));
      await this.#audit(
        job.tenantId,
        job.requestedByUserId,
        "synthesis.failed",
        "synthesis_run",
        run.id,
        {
          errorCode: safe.code,
        },
      );
      throw safe;
    }
  }

  async processCloudMember(job: CloudMemberJob, signal: AbortSignal): Promise<unknown> {
    return processCloudMemberJob(
      {
        database: this.#db,
        ai: this.#ai,
        ontology: this.#ontology,
        configuredProviderModel: this.#providerModel,
        normalizedStorage: this.#storage,
        now: this.#now,
      },
      job,
      signal,
    );
  }

  async cleanup(job: CleanupJob, signal: AbortSignal): Promise<unknown> {
    await this.#authorize(job.tenantId, job.requestedByUserId);
    signal.throwIfAborted();
    if (job.connectionId) {
      const [run] = await this.#db
        .select({ id: cleanupRuns.id, status: cleanupRuns.status })
        .from(cleanupRuns)
        .where(
          and(
            eq(cleanupRuns.tenantId, job.tenantId),
            eq(cleanupRuns.idempotencyKey, job.idempotencyKey),
            eq(cleanupRuns.connectionId, job.connectionId),
          ),
        )
        .limit(1);
      if (run?.status === "completed") return { status: "completed", idempotent: true };
      const startedAt = this.#now();
      await this.#db
        .update(cleanupRuns)
        .set({
          status: "running",
          startedAt,
          finishedAt: null,
          errorCode: null,
          errorMessage: null,
        })
        .where(
          and(
            eq(cleanupRuns.tenantId, job.tenantId),
            eq(cleanupRuns.idempotencyKey, job.idempotencyKey),
          ),
        );
      try {
        const result = await this.#cleanupConnection(
          { ...job, connectionId: job.connectionId },
          signal,
        );
        const finishedAt = this.#now();
        await this.#db
          .update(cleanupRuns)
          .set({
            status: "completed",
            finishedAt,
            metrics: cleanupMetrics(result, startedAt, finishedAt),
            errorCode: null,
            errorMessage: null,
          })
          .where(
            and(
              eq(cleanupRuns.tenantId, job.tenantId),
              eq(cleanupRuns.idempotencyKey, job.idempotencyKey),
            ),
          );
        return result;
      } catch (error) {
        const safe = classifyWorkerError(error, signal);
        await this.#db
          .update(cleanupRuns)
          .set({
            status: safe.code === "cancelled" ? "cancelled" : "failed",
            finishedAt: this.#now(),
            retryCount: sql`${cleanupRuns.retryCount} + 1`,
            errorCode: safe.code,
            errorMessage: safe.message,
          })
          .where(
            and(
              eq(cleanupRuns.tenantId, job.tenantId),
              eq(cleanupRuns.idempotencyKey, job.idempotencyKey),
            ),
          );
        throw safe;
      }
    }
    if (!job.documentVersionId && !job.vectorStoreId && !job.hostedFileId) {
      throw new WorkerJobError(
        "cleanup_target_missing",
        "A cleanup job must identify hosted data to delete.",
      );
    }
    if (job.hostedFileId && !job.vectorStoreId) {
      throw new WorkerJobError(
        "cleanup_target_incomplete",
        "Hosted-file cleanup also requires its vector store identifier.",
      );
    }

    if (job.documentVersionId) {
      const [ownedVersion] = await this.#db
        .select({ id: documentVersions.id })
        .from(documentVersions)
        .where(
          and(
            eq(documentVersions.tenantId, job.tenantId),
            eq(documentVersions.id, job.documentVersionId),
          ),
        )
        .limit(1);
      if (!ownedVersion)
        throw new WorkerJobError(
          "cleanup_target_unowned",
          "The document revision is outside this tenant.",
        );
    }
    const mappings = job.documentVersionId
      ? await this.#db
          .select()
          .from(openaiFileMappings)
          .innerJoin(
            openaiVectorStores,
            and(
              eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
              eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
            ),
          )
          .where(
            and(
              eq(openaiFileMappings.tenantId, job.tenantId),
              eq(openaiFileMappings.documentVersionId, job.documentVersionId),
              isNull(openaiFileMappings.deletedAt),
            ),
          )
      : [];
    let deletedFiles = 0;
    for (const row of mappings) {
      signal.throwIfAborted();
      if (!isPendingRemoteId(row.openai_file_mappings.openaiFileId)) {
        await this.#ai.deleteHostedDocument(
          row.openai_vector_stores.openaiVectorStoreId,
          row.openai_file_mappings.openaiFileId,
          signal,
        );
      }
      await this.#markHostedFileDeleted(job.tenantId, row.openai_file_mappings.openaiFileId);
      deletedFiles += 1;
    }
    if (job.hostedFileId && job.vectorStoreId) {
      const [ownedMapping] = await this.#db
        .select({ id: openaiFileMappings.id, deletedAt: openaiFileMappings.deletedAt })
        .from(openaiFileMappings)
        .innerJoin(
          openaiVectorStores,
          and(
            eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
            eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
          ),
        )
        .where(
          and(
            eq(openaiFileMappings.tenantId, job.tenantId),
            eq(openaiFileMappings.openaiFileId, job.hostedFileId),
            eq(openaiVectorStores.openaiVectorStoreId, job.vectorStoreId),
          ),
        )
        .limit(1);
      if (!ownedMapping)
        throw new WorkerJobError(
          "cleanup_target_unowned",
          "The hosted file mapping is outside this tenant.",
        );
      if (!ownedMapping.deletedAt) {
        if (!isPendingRemoteId(job.hostedFileId)) {
          await this.#ai.deleteHostedDocument(job.vectorStoreId, job.hostedFileId, signal);
        }
        await this.#markHostedFileDeleted(job.tenantId, job.hostedFileId);
        deletedFiles += 1;
      }
    }
    let deletedVectorStore = false;
    if (job.vectorStoreId && !job.hostedFileId) {
      const [owned] = await this.#db
        .select({ id: openaiVectorStores.id, status: openaiVectorStores.status })
        .from(openaiVectorStores)
        .where(
          and(
            eq(openaiVectorStores.tenantId, job.tenantId),
            eq(openaiVectorStores.openaiVectorStoreId, job.vectorStoreId),
          ),
        )
        .limit(1);
      if (!owned)
        throw new WorkerJobError(
          "cleanup_target_unowned",
          "The vector store is outside this tenant.",
        );
      const storeMappings = await this.#db
        .select({ openaiFileId: openaiFileMappings.openaiFileId })
        .from(openaiFileMappings)
        .where(
          and(
            eq(openaiFileMappings.tenantId, job.tenantId),
            eq(openaiFileMappings.vectorStoreId, owned.id),
            isNull(openaiFileMappings.deletedAt),
          ),
        );
      for (const mapping of storeMappings) {
        signal.throwIfAborted();
        if (!isPendingRemoteId(mapping.openaiFileId)) {
          await this.#ai.deleteHostedDocument(job.vectorStoreId, mapping.openaiFileId, signal);
        }
        await this.#markHostedFileDeleted(job.tenantId, mapping.openaiFileId);
        deletedFiles += 1;
      }
      if (owned.status !== "deleted") {
        if (!isPendingRemoteId(job.vectorStoreId)) {
          await this.#ai.deleteVectorStore(job.vectorStoreId, signal);
        }
        await this.#db
          .update(openaiVectorStores)
          .set({ status: "deleted", deletedAt: this.#now() })
          .where(
            and(eq(openaiVectorStores.tenantId, job.tenantId), eq(openaiVectorStores.id, owned.id)),
          );
      }
      deletedVectorStore = true;
    }
    await this.#audit(
      job.tenantId,
      job.requestedByUserId,
      "hosted_data.cleaned",
      "cleanup_job",
      job.idempotencyKey,
      {
        deletedFiles,
        deletedVectorStore,
      },
    );
    return { status: "completed", deletedFiles, deletedVectorStore };
  }

  async #cleanupConnection(job: CleanupJob & { connectionId: string }, signal: AbortSignal) {
    const [connection] = await this.#db
      .select({
        id: dropboxConnections.id,
        status: dropboxConnections.status,
        disconnectedAt: dropboxConnections.disconnectedAt,
      })
      .from(dropboxConnections)
      .where(
        and(
          eq(dropboxConnections.tenantId, job.tenantId),
          eq(dropboxConnections.id, job.connectionId),
        ),
      )
      .limit(1);
    if (!connection) {
      const [completed] = await this.#db
        .select({ id: auditEvents.id })
        .from(auditEvents)
        .where(
          and(
            eq(auditEvents.tenantId, job.tenantId),
            eq(auditEvents.action, "dropbox.connection_data_deleted"),
            eq(auditEvents.resourceType, "dropbox_connection"),
            eq(auditEvents.resourceId, job.connectionId),
          ),
        )
        .limit(1);
      if (completed) return { status: "completed", idempotent: true };
      throw new WorkerJobError(
        "cleanup_target_unowned",
        "The Dropbox connection is outside this tenant.",
      );
    }
    if (connection.status !== "deleting" || !connection.disconnectedAt) {
      throw new WorkerJobError(
        "cleanup_connection_not_revoked",
        "The Dropbox connection must be in its deletion state before data can be deleted.",
      );
    }
    const disconnectedAt = connection.disconnectedAt;

    const rootRows = await this.#db
      .select({ id: corpusRoots.id })
      .from(corpusRoots)
      .where(
        and(eq(corpusRoots.tenantId, job.tenantId), eq(corpusRoots.connectionId, connection.id)),
      );
    const rootIds = rootRows.map((root) => root.id);
    await this.#waitForConnectionSyncsToStop(job.tenantId, rootIds, signal);
    const versionRows =
      rootIds.length === 0
        ? []
        : await this.#db
            .select({ id: documentVersions.id })
            .from(documentVersions)
            .innerJoin(
              documents,
              and(
                eq(documents.tenantId, documentVersions.tenantId),
                eq(documents.id, documentVersions.documentId),
              ),
            )
            .where(
              and(
                eq(documentVersions.tenantId, job.tenantId),
                inArray(documents.corpusRootId, rootIds),
              ),
            );
    const vectorStores =
      rootIds.length === 0
        ? []
        : await this.#db
            .select({
              id: openaiVectorStores.id,
              remoteId: openaiVectorStores.openaiVectorStoreId,
              status: openaiVectorStores.status,
            })
            .from(openaiVectorStores)
            .where(
              and(
                eq(openaiVectorStores.tenantId, job.tenantId),
                inArray(openaiVectorStores.corpusRootId, rootIds),
              ),
            );
    const vectorStoreIds = vectorStores.map((store) => store.id);
    const mappings =
      vectorStoreIds.length === 0
        ? []
        : await this.#db
            .select({
              openaiFileId: openaiFileMappings.openaiFileId,
              remoteVectorStoreId: openaiVectorStores.openaiVectorStoreId,
            })
            .from(openaiFileMappings)
            .innerJoin(
              openaiVectorStores,
              and(
                eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
                eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
              ),
            )
            .where(
              and(
                eq(openaiFileMappings.tenantId, job.tenantId),
                inArray(openaiFileMappings.vectorStoreId, vectorStoreIds),
                isNull(openaiFileMappings.deletedAt),
              ),
            );

    let deletedFiles = 0;
    for (const mapping of mappings) {
      signal.throwIfAborted();
      if (!isPendingRemoteId(mapping.openaiFileId)) {
        await this.#ai.deleteHostedDocument(
          mapping.remoteVectorStoreId,
          mapping.openaiFileId,
          signal,
        );
      }
      await this.#markHostedFileDeleted(job.tenantId, mapping.openaiFileId);
      deletedFiles += 1;
    }
    let deletedVectorStores = 0;
    for (const vectorStore of vectorStores) {
      if (vectorStore.status === "deleted") continue;
      signal.throwIfAborted();
      if (!isPendingRemoteId(vectorStore.remoteId)) {
        await this.#ai.deleteVectorStore(vectorStore.remoteId, signal);
      }
      await this.#db
        .update(openaiVectorStores)
        .set({ status: "deleted", deletedAt: this.#now() })
        .where(
          and(
            eq(openaiVectorStores.tenantId, job.tenantId),
            eq(openaiVectorStores.id, vectorStore.id),
          ),
        );
      deletedVectorStores += 1;
    }
    await this.#storage.deleteDocumentVersions(
      job.tenantId,
      versionRows.map((version) => version.id),
    );

    const outputRootRows = await this.#db
      .select({ id: outputRoots.id })
      .from(outputRoots)
      .where(
        and(eq(outputRoots.tenantId, job.tenantId), eq(outputRoots.connectionId, connection.id)),
      );
    const outputRootIds = outputRootRows.map((root) => root.id);
    const synthesisConditions = [
      ...(rootIds.length === 0 ? [] : [inArray(synthesisRuns.corpusRootId, rootIds)]),
      ...(outputRootIds.length === 0 ? [] : [inArray(synthesisRuns.outputRootId, outputRootIds)]),
    ];
    const affectedSynthesisRuns =
      synthesisConditions.length === 0
        ? []
        : await this.#db
            .select({ id: synthesisRuns.id })
            .from(synthesisRuns)
            .where(
              and(
                eq(synthesisRuns.tenantId, job.tenantId),
                synthesisConditions.length === 1
                  ? synthesisConditions[0]
                  : or(...synthesisConditions),
              ),
            );
    const sourceReferencedSynthesisRuns =
      rootIds.length === 0
        ? []
        : await this.#db
            .select({ id: synthesisSources.synthesisRunId })
            .from(synthesisSources)
            .where(
              and(
                eq(synthesisSources.tenantId, job.tenantId),
                inArray(synthesisSources.corpusRootId, rootIds),
              ),
            );
    const synthesisRunIds = [
      ...new Set([
        ...affectedSynthesisRuns.map((run) => run.id),
        ...sourceReferencedSynthesisRuns.map((run) => run.id),
      ]),
    ];
    await this.#db.transaction(async (transaction) => {
      if (synthesisRunIds.length > 0) {
        await transaction
          .delete(outputArtifacts)
          .where(
            and(
              eq(outputArtifacts.tenantId, job.tenantId),
              inArray(outputArtifacts.synthesisRunId, synthesisRunIds),
            ),
          );
        await transaction
          .delete(synthesisRuns)
          .where(
            and(
              eq(synthesisRuns.tenantId, job.tenantId),
              inArray(synthesisRuns.id, synthesisRunIds),
            ),
          );
      }
      const removed = await transaction
        .delete(dropboxConnections)
        .where(
          and(
            eq(dropboxConnections.tenantId, job.tenantId),
            eq(dropboxConnections.id, connection.id),
            eq(dropboxConnections.status, "deleting"),
            eq(dropboxConnections.disconnectedAt, disconnectedAt),
          ),
        )
        .returning({ id: dropboxConnections.id });
      if (removed.length !== 1) {
        throw new WorkerJobError(
          "cleanup_target_unavailable",
          "The Dropbox connection changed before cleanup completed.",
        );
      }
      await transaction.insert(auditEvents).values({
        tenantId: job.tenantId,
        actorUserId: job.requestedByUserId,
        action: "dropbox.connection_data_deleted",
        resourceType: "dropbox_connection",
        resourceId: connection.id,
        details: {
          deletedFiles,
          deletedVectorStores,
          deletedNormalizedVersions: versionRows.length,
        },
      });
    });
    return {
      status: "completed",
      deletedFiles,
      deletedVectorStores,
      deletedNormalizedVersions: versionRows.length,
    };
  }

  async #waitForConnectionSyncsToStop(
    tenantId: string,
    rootIds: readonly string[],
    signal: AbortSignal,
  ): Promise<void> {
    if (rootIds.length === 0) return;
    for (let attempt = 0; attempt < 120; attempt += 1) {
      signal.throwIfAborted();
      const [activeSync] = await this.#db
        .select({ id: syncRuns.id })
        .from(syncRuns)
        .where(
          and(
            eq(syncRuns.tenantId, tenantId),
            inArray(syncRuns.corpusRootId, [...rootIds]),
            eq(syncRuns.status, "running"),
          ),
        )
        .limit(1);
      const [activeIngestion] = await this.#db
        .select({ id: documentVersions.id })
        .from(documentVersions)
        .innerJoin(
          documents,
          and(
            eq(documents.tenantId, documentVersions.tenantId),
            eq(documents.id, documentVersions.documentId),
          ),
        )
        .where(
          and(
            eq(documentVersions.tenantId, tenantId),
            inArray(documents.corpusRootId, [...rootIds]),
            inArray(documentVersions.ingestionStatus, [
              "downloading",
              "parsing",
              "regex_indexing",
              "uploading",
              "vector_processing",
            ]),
          ),
        )
        .limit(1);
      if (!activeSync && !activeIngestion) return;
      await new Promise<void>((resolve) => setTimeout(resolve, 250));
    }
    throw new WorkerJobError(
      "cleanup_connection_busy",
      "Synchronization is still stopping; cleanup will retry.",
    );
  }

  async #authorize(tenantId: string, userId: string): Promise<void> {
    await createTenantRepository(this.#db, tenantId).requireMembership(userId);
  }

  async #createDropbox(tenantId: string, connectionId: string): Promise<DropboxAdapter> {
    const [connection] = await this.#db
      .select({
        id: dropboxConnections.id,
        encryptedRefreshToken: dropboxConnections.encryptedRefreshToken,
        tokenKeyVersion: dropboxConnections.tokenKeyVersion,
        tokenExpiresAt: dropboxConnections.tokenExpiresAt,
      })
      .from(dropboxConnections)
      .where(
        and(
          eq(dropboxConnections.tenantId, tenantId),
          eq(dropboxConnections.id, connectionId),
          eq(dropboxConnections.status, "active"),
          isNull(dropboxConnections.disconnectedAt),
        ),
      )
      .limit(1);
    if (!connection)
      throw new WorkerJobError(
        "dropbox_connection_unavailable",
        "The Dropbox connection requires attention.",
      );
    return this.#adapterForConnection(tenantId, connection);
  }

  #adapterForConnection(tenantId: string, connection: ConnectionRecord): DropboxAdapter {
    const keyVersion = connection.tokenKeyVersion || TOKEN_KEY_VERSION_FALLBACK;
    const keyring = new TokenEncryptionKeyring({
      activeVersion: keyVersion,
      keys: { [keyVersion]: this.#tokenKey },
    });
    const refreshToken = keyring.decrypt(connection.encryptedRefreshToken, {
      tenantId,
      connectionId: connection.id,
    });
    return new RealDropboxAdapter({
      appKey: this.#dropboxOptions.appKey,
      appSecret: this.#dropboxOptions.appSecret,
      redirectUri: this.#dropboxOptions.redirectUri,
      refreshToken,
      ...(connection.tokenExpiresAt === null
        ? {}
        : { accessTokenExpiresAt: connection.tokenExpiresAt }),
    });
  }

  async #backfillCalibrationOverlay(
    tenantId: string,
    corpusRootId: string,
    signal: AbortSignal,
  ): Promise<{ documentCount: number; hitCount: number }> {
    const databaseVersionId = await ensureOntologyDatabaseVersion(this.#db, this.#ontology);
    const calibrationOverlayId = await ensureCalibrationOverlayVersion(
      this.#db,
      this.#ontology,
      databaseVersionId,
    );
    const completedOverlayIndex = this.#db
      .select({ value: sql<number>`1` })
      .from(documentRegexOverlayIndexes)
      .where(
        and(
          eq(documentRegexOverlayIndexes.tenantId, normalizedDocuments.tenantId),
          eq(documentRegexOverlayIndexes.normalizedDocumentId, normalizedDocuments.id),
          eq(documentRegexOverlayIndexes.calibrationOverlayId, calibrationOverlayId),
          eq(documentRegexOverlayIndexes.overlaySha256, FIELD_MODULATION_OVERLAY_SHA256),
          eq(documentRegexOverlayIndexes.status, "completed"),
        ),
      );
    const pending = await this.#db
      .select({
        documentId: documents.id,
        versionId: documentVersions.id,
        dropboxRevision: documentVersions.dropboxRevision,
        normalizedDocumentId: normalizedDocuments.id,
        normalizedSha256: normalizedDocuments.normalizedSha256,
        storageLocator: normalizedDocuments.storageLocator,
        locatorMap: normalizedDocuments.locatorMap,
      })
      .from(normalizedDocuments)
      .innerJoin(
        activeDocumentVersions,
        and(
          eq(activeDocumentVersions.tenantId, normalizedDocuments.tenantId),
          eq(activeDocumentVersions.documentId, normalizedDocuments.documentId),
          eq(activeDocumentVersions.documentVersionId, normalizedDocuments.documentVersionId),
        ),
      )
      .innerJoin(
        documentVersions,
        and(
          eq(documentVersions.tenantId, normalizedDocuments.tenantId),
          eq(documentVersions.id, normalizedDocuments.documentVersionId),
          eq(documentVersions.ingestionStatus, "searchable"),
        ),
      )
      .innerJoin(
        documents,
        and(
          eq(documents.tenantId, normalizedDocuments.tenantId),
          eq(documents.id, normalizedDocuments.documentId),
          eq(documents.corpusRootId, corpusRootId),
          eq(documents.status, "searchable"),
          isNull(documents.tombstonedAt),
        ),
      )
      .where(
        and(
          eq(normalizedDocuments.tenantId, tenantId),
          eq(normalizedDocuments.ingestionVersion, INGESTION_VERSION),
          notExists(completedOverlayIndex),
        ),
      )
      .orderBy(asc(documents.id));
    let hitCount = 0;
    for (const item of pending) {
      signal.throwIfAborted();
      try {
        const markdown = await this.#storage.read({
          tenantId,
          documentVersionId: item.versionId,
          checksum: item.normalizedSha256,
          storageLocator: item.storageLocator,
        });
        const chunks = chunksFromLocatorMap(markdown, item.locatorMap);
        const projectSearchView = createMarkerAwareSearchProjector(markdown);
        const hits = chunks.flatMap((chunk) => {
          const searchView = projectSearchView(chunk);
          const scopeHits = this.#ontology.scopes.flatMap((scope) =>
            this.#ontology
              .match(searchView.text, {
                documentId: item.documentId,
                revisionId: item.dropboxRevision,
                scope,
                contextCharacters: 1_000,
              })
              .filter((hit) => hit.origin === "calibration_addendum"),
          );
          const categoryHits = this.#ontology.categories.flatMap((category) =>
            this.#ontology
              .match(searchView.text, {
                documentId: item.documentId,
                revisionId: item.dropboxRevision,
                categories: [category],
                contextCharacters: 1_000,
              })
              .filter((hit) => hit.origin === "calibration_addendum")
              .map((hit) => ({ ...hit, scope: `category:${category}` as const })),
          );
          return [...scopeHits, ...categoryHits].map((hit) => {
            const projectedMatch = searchView.projectMatch(hit.characterStart, hit.characterEnd);
            const projectedContext = searchView.projectMatch(
              hit.contextCharacterStart ?? hit.characterStart,
              hit.contextCharacterEnd ?? hit.characterEnd,
            );
            const rawContextStart = Math.max(
              projectedContext.characterStart,
              projectedMatch.characterStart - 2_000,
            );
            const rawContextEnd = Math.min(
              projectedContext.characterEnd,
              Math.max(projectedMatch.characterEnd, rawContextStart + 4_000),
            );
            return {
              ...hit,
              ...projectedMatch,
              normalizedContext: markdown.slice(rawContextStart, rawContextEnd),
              contextCharacterStart: rawContextStart,
              contextCharacterEnd: rawContextEnd,
            };
          });
        });
        const record = await this.#loadIngestionRecord(
          tenantId,
          corpusRootId,
          item.documentId,
          item.dropboxRevision,
        );
        const repository = new DatabaseIngestionRepository(
          this.#db,
          this.#storage,
          this.#ontology,
          record,
          this.#now,
        );
        await repository.replaceCalibrationOverlayHits(item.versionId, hits);
        hitCount += hits.length;
      } catch (error) {
        const message = safeWorkerMessage(error);
        await this.#db
          .insert(documentRegexOverlayIndexes)
          .values({
            tenantId,
            documentId: item.documentId,
            documentVersionId: item.versionId,
            normalizedDocumentId: item.normalizedDocumentId,
            calibrationOverlayId,
            overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
            ontologyRuntimeSha256: this.#ontology.runtimeChecksum,
            status: "failed",
            hitCount: 0,
            errorCode: "overlay_index_failed",
            errorMessage: message,
            indexedAt: this.#now(),
            updatedAt: this.#now(),
          })
          .onConflictDoUpdate({
            target: [
              documentRegexOverlayIndexes.tenantId,
              documentRegexOverlayIndexes.normalizedDocumentId,
              documentRegexOverlayIndexes.calibrationOverlayId,
            ],
            set: {
              status: "failed",
              hitCount: 0,
              overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
              ontologyRuntimeSha256: this.#ontology.runtimeChecksum,
              errorCode: "overlay_index_failed",
              errorMessage: message,
              updatedAt: this.#now(),
            },
          });
        throw error;
      }
    }
    return { documentCount: pending.length, hitCount };
  }

  async #listPendingIngestionVersionIds(tenantId: string, corpusRootId: string): Promise<string[]> {
    const currentHostedMapping = this.#db
      .select({ value: sql<number>`1` })
      .from(openaiFileMappings)
      .innerJoin(
        openaiVectorStores,
        and(
          eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
          eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
          eq(openaiVectorStores.status, "ready"),
          isNull(openaiVectorStores.deletedAt),
        ),
      )
      .where(
        and(
          eq(openaiFileMappings.tenantId, documentVersions.tenantId),
          eq(openaiFileMappings.documentVersionId, documentVersions.id),
          eq(openaiFileMappings.ingestionVersion, INGESTION_VERSION),
          eq(openaiFileMappings.status, "ready"),
          isNull(openaiFileMappings.retiredAt),
          isNull(openaiFileMappings.deletedAt),
        ),
      );
    const rows = await this.#db
      .select({ id: documentVersions.id })
      .from(documentVersions)
      .innerJoin(
        documents,
        and(
          eq(documents.tenantId, documentVersions.tenantId),
          eq(documents.id, documentVersions.documentId),
        ),
      )
      .where(
        and(
          eq(documentVersions.tenantId, tenantId),
          eq(documents.corpusRootId, corpusRootId),
          isNull(documents.tombstonedAt),
          or(
            inArray(documentVersions.ingestionStatus, [
              "pending",
              "downloading",
              "parsing",
              "regex_indexing",
              "uploading",
              "vector_processing",
              "failed",
            ]),
            and(
              eq(documentVersions.ingestionStatus, "searchable"),
              notExists(currentHostedMapping),
            ),
          ),
          lt(documentVersions.retryCount, 5),
        ),
      )
      .orderBy(asc(documentVersions.serverModifiedAt), asc(documentVersions.id));
    return rows.map((row) => row.id);
  }

  async #listPendingDeletedDocumentIds(tenantId: string, corpusRootId: string): Promise<string[]> {
    const rows = await this.#db
      .select({ id: documents.id })
      .from(documents)
      .innerJoin(
        openaiFileMappings,
        and(
          eq(openaiFileMappings.tenantId, documents.tenantId),
          eq(openaiFileMappings.documentId, documents.id),
          isNull(openaiFileMappings.deletedAt),
        ),
      )
      .where(
        and(
          eq(documents.tenantId, tenantId),
          eq(documents.corpusRootId, corpusRootId),
          sql`${documents.tombstonedAt} IS NOT NULL`,
        ),
      )
      .orderBy(asc(documents.id));
    return [...new Set(rows.map((row) => row.id))];
  }

  async #loadIngestionRecord(
    tenantId: string,
    corpusRootId: string,
    documentId: string,
    dropboxRevision: string,
  ): Promise<IngestionRecord> {
    const [record] = await this.#db
      .select({
        tenantId: documents.tenantId,
        corpusRootId: documents.corpusRootId,
        documentId: documents.id,
        dropboxFileId: documents.dropboxFileId,
        dropboxRevision: documentVersions.dropboxRevision,
        path: documents.normalizedPath,
        mimeType: documents.mimeType,
        versionId: documentVersions.id,
        connectionId: corpusRoots.connectionId,
        byteSize: documentVersions.byteSize,
        serverModifiedAt: documentVersions.serverModifiedAt,
      })
      .from(documentVersions)
      .innerJoin(
        documents,
        and(
          eq(documents.tenantId, documentVersions.tenantId),
          eq(documents.id, documentVersions.documentId),
        ),
      )
      .innerJoin(
        corpusRoots,
        and(
          eq(corpusRoots.tenantId, documents.tenantId),
          eq(corpusRoots.id, documents.corpusRootId),
        ),
      )
      .where(
        and(
          eq(documentVersions.tenantId, tenantId),
          eq(documentVersions.documentId, documentId),
          eq(documentVersions.dropboxRevision, dropboxRevision),
          eq(documents.corpusRootId, corpusRootId),
          isNull(documents.tombstonedAt),
          isNull(corpusRoots.deletedAt),
        ),
      )
      .limit(1);
    if (!record)
      throw new WorkerJobError(
        "revision_unavailable",
        "The frozen document revision is unavailable.",
      );
    return toIngestionRecord(record);
  }

  async #ingestVersionById(
    tenantId: string,
    corpusRootId: string,
    versionId: string,
    dropbox: DropboxAdapter,
    signal: AbortSignal,
    onProgress?: (progress: IngestionProgress) => Promise<void> | void,
  ) {
    const [record] = await this.#db
      .select({
        tenantId: documents.tenantId,
        corpusRootId: documents.corpusRootId,
        documentId: documents.id,
        dropboxFileId: documents.dropboxFileId,
        dropboxRevision: documentVersions.dropboxRevision,
        path: documents.normalizedPath,
        mimeType: documents.mimeType,
        versionId: documentVersions.id,
        connectionId: corpusRoots.connectionId,
        byteSize: documentVersions.byteSize,
        serverModifiedAt: documentVersions.serverModifiedAt,
      })
      .from(documentVersions)
      .innerJoin(
        documents,
        and(
          eq(documents.tenantId, documentVersions.tenantId),
          eq(documents.id, documentVersions.documentId),
        ),
      )
      .innerJoin(
        corpusRoots,
        and(
          eq(corpusRoots.tenantId, documents.tenantId),
          eq(corpusRoots.id, documents.corpusRootId),
        ),
      )
      .where(
        and(
          eq(documentVersions.tenantId, tenantId),
          eq(documentVersions.id, versionId),
          eq(documents.corpusRootId, corpusRootId),
          isNull(documents.tombstonedAt),
        ),
      )
      .limit(1);
    if (!record)
      throw new WorkerJobError(
        "revision_unavailable",
        "A discovered document revision is unavailable.",
      );
    return this.#ingestRecord(toIngestionRecord(record), dropbox, signal, onProgress);
  }

  async #ingestRecord(
    record: IngestionRecord,
    dropbox: DropboxAdapter,
    signal: AbortSignal,
    onProgress?: (progress: IngestionProgress) => Promise<void> | void,
  ) {
    const repository = new DatabaseIngestionRepository(
      this.#db,
      this.#storage,
      this.#ontology,
      record,
      this.#now,
    );
    const vectorPort = new DatabaseVectorPort(
      this.#db,
      this.#ai,
      record.tenantId,
      (vectorSignal) =>
        this.#ensureVectorStore(record.tenantId, record.corpusRootId, vectorSignal ?? signal),
      this.#now,
    );
    const engine = new IngestionEngine(
      repository,
      {
        download: async (revision, downloadSignal) => {
          downloadSignal?.throwIfAborted();
          const file = await dropbox.downloadFile({
            pathOrId: revision.dropboxFileId,
            expectedRevision: revision.dropboxRevision,
            maxBytes: 50 * 1024 * 1024,
          });
          downloadSignal?.throwIfAborted();
          return file.bytes;
        },
      },
      vectorPort,
      this.#ontology,
    );
    const result = await engine.ingest(record, {
      signal,
      ...(onProgress === undefined ? {} : { onProgress }),
    });
    await this.#retirePendingMappings(record.tenantId, record.corpusRootId, signal);
    return result;
  }

  async #ensureVectorStore(
    tenantId: string,
    corpusRootId: string,
    signal: AbortSignal,
  ): Promise<string> {
    const [existing] = await this.#db
      .select({
        id: openaiVectorStores.id,
        remoteId: openaiVectorStores.openaiVectorStoreId,
      })
      .from(openaiVectorStores)
      .where(
        and(
          eq(openaiVectorStores.tenantId, tenantId),
          eq(openaiVectorStores.corpusRootId, corpusRootId),
          eq(openaiVectorStores.status, "ready"),
          isNull(openaiVectorStores.deletedAt),
        ),
      )
      .orderBy(desc(openaiVectorStores.readyAt), desc(openaiVectorStores.createdAt))
      .limit(1);
    if (existing) {
      const remoteStatus = await this.#ai.getVectorStoreStatus(existing.remoteId, signal);
      if (remoteStatus === "ready") return existing.remoteId;
      const now = this.#now();
      await this.#db.transaction(async (transaction) => {
        await transaction
          .update(openaiVectorStores)
          .set({ status: "error", lastErrorCode: "remote_vector_store_missing" })
          .where(
            and(
              eq(openaiVectorStores.tenantId, tenantId),
              eq(openaiVectorStores.id, existing.id),
              eq(openaiVectorStores.status, "ready"),
            ),
          );
        await transaction
          .update(openaiFileMappings)
          .set({
            status: "retiring",
            retiredAt: now,
            lastErrorCode: "remote_vector_store_missing",
          })
          .where(
            and(
              eq(openaiFileMappings.tenantId, tenantId),
              eq(openaiFileMappings.vectorStoreId, existing.id),
              isNull(openaiFileMappings.deletedAt),
            ),
          );
      });
    }
    signal.throwIfAborted();
    const [creating] = await this.#db
      .select({
        id: openaiVectorStores.id,
        lifecycleKey: openaiVectorStores.lifecycleKey,
      })
      .from(openaiVectorStores)
      .where(
        and(
          eq(openaiVectorStores.tenantId, tenantId),
          eq(openaiVectorStores.corpusRootId, corpusRootId),
          eq(openaiVectorStores.status, "creating"),
          isNull(openaiVectorStores.deletedAt),
        ),
      )
      .orderBy(desc(openaiVectorStores.createdAt))
      .limit(1);
    const reservation =
      creating ??
      (await this.#db.transaction(async (transaction) => {
        await transaction.execute(
          sql`SELECT pg_advisory_xact_lock(hashtextextended(${`${tenantId}:${corpusRootId}:vector-store`}, 0))`,
        );
        const [winner] = await transaction
          .select({
            id: openaiVectorStores.id,
            lifecycleKey: openaiVectorStores.lifecycleKey,
          })
          .from(openaiVectorStores)
          .where(
            and(
              eq(openaiVectorStores.tenantId, tenantId),
              eq(openaiVectorStores.corpusRootId, corpusRootId),
              eq(openaiVectorStores.status, "creating"),
              isNull(openaiVectorStores.deletedAt),
            ),
          )
          .orderBy(desc(openaiVectorStores.createdAt))
          .limit(1);
        if (winner) return winner;
        const generation = randomUUID();
        const lifecycleKey = `${VECTOR_LIFECYCLE_PREFIX}:${generation}`;
        const [inserted] = await transaction
          .insert(openaiVectorStores)
          .values({
            tenantId,
            corpusRootId,
            openaiVectorStoreId: `${PENDING_REMOTE_PREFIX}${generation}`,
            lifecycleKey,
            status: "creating",
          })
          .returning({
            id: openaiVectorStores.id,
            lifecycleKey: openaiVectorStores.lifecycleKey,
          });
        if (!inserted) throw new Error("Vector-store generation could not be reserved.");
        return inserted;
      }));
    const created = await this.#ai.createVectorStore(
      {
        name: `AGNG corpus ${corpusRootId}`,
        idempotencyKey: reservation.lifecycleKey,
      },
      signal,
    );
    // The durable reservation and idempotency key allow the same remote
    // generation to be recovered on retry if this persistence step fails.
    const [stored] = await this.#db
      .update(openaiVectorStores)
      .set({
        openaiVectorStoreId: created.id,
        status: "ready",
        expiresAfterDays: null,
        lastErrorCode: null,
        readyAt: this.#now(),
      })
      .where(
        and(
          eq(openaiVectorStores.tenantId, tenantId),
          eq(openaiVectorStores.id, reservation.id),
          eq(openaiVectorStores.status, "creating"),
        ),
      )
      .returning({ remoteId: openaiVectorStores.openaiVectorStoreId });
    if (!stored) throw new Error("Vector-store generation reservation was lost.");
    return stored.remoteId;
  }

  async #retireDeletedDocument(
    tenantId: string,
    documentId: string,
    signal: AbortSignal,
  ): Promise<void> {
    const mappings = await this.#db
      .select({
        mappingId: openaiFileMappings.id,
        openaiFileId: openaiFileMappings.openaiFileId,
        vectorStoreId: openaiVectorStores.openaiVectorStoreId,
      })
      .from(openaiFileMappings)
      .innerJoin(
        openaiVectorStores,
        and(
          eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
          eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
        ),
      )
      .where(
        and(
          eq(openaiFileMappings.tenantId, tenantId),
          eq(openaiFileMappings.documentId, documentId),
          isNull(openaiFileMappings.deletedAt),
        ),
      );
    for (const mapping of mappings) {
      if (!isPendingRemoteId(mapping.openaiFileId)) {
        await this.#ai.deleteHostedDocument(mapping.vectorStoreId, mapping.openaiFileId, signal);
      }
      await this.#markHostedFileDeleted(tenantId, mapping.openaiFileId);
    }
  }

  async #retirePendingMappings(
    tenantId: string,
    corpusRootId: string,
    signal: AbortSignal,
  ): Promise<void> {
    const mappings = await this.#db
      .select({
        mappingId: openaiFileMappings.id,
        openaiFileId: openaiFileMappings.openaiFileId,
        vectorStoreId: openaiVectorStores.openaiVectorStoreId,
      })
      .from(openaiFileMappings)
      .innerJoin(
        openaiVectorStores,
        and(
          eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
          eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
        ),
      )
      .where(
        and(
          eq(openaiFileMappings.tenantId, tenantId),
          eq(openaiFileMappings.corpusRootId, corpusRootId),
          eq(openaiFileMappings.status, "retiring"),
          isNull(openaiFileMappings.deletedAt),
        ),
      )
      .orderBy(asc(openaiFileMappings.createdAt));
    for (const mapping of mappings) {
      signal.throwIfAborted();
      try {
        if (!isPendingRemoteId(mapping.openaiFileId)) {
          await this.#ai.deleteHostedDocument(mapping.vectorStoreId, mapping.openaiFileId, signal);
        }
        await this.#db
          .update(openaiFileMappings)
          .set({
            status: "deleted",
            deletedAt: this.#now(),
            lastErrorCode: null,
          })
          .where(
            and(
              eq(openaiFileMappings.tenantId, tenantId),
              eq(openaiFileMappings.id, mapping.mappingId),
            ),
          );
      } catch (_error) {
        await this.#db
          .update(openaiFileMappings)
          .set({ lastErrorCode: "hosted_retirement_failed" })
          .where(
            and(
              eq(openaiFileMappings.tenantId, tenantId),
              eq(openaiFileMappings.id, mapping.mappingId),
            ),
          );
        throw new WorkerJobError(
          "hosted_retirement_failed",
          "An obsolete hosted revision could not yet be removed; cleanup will retry.",
        );
      }
    }
  }

  async #markHostedFileDeleted(tenantId: string, openaiFileId: string): Promise<void> {
    await this.#db
      .update(openaiFileMappings)
      .set({ status: "deleted", deletedAt: this.#now() })
      .where(
        and(
          eq(openaiFileMappings.tenantId, tenantId),
          eq(openaiFileMappings.openaiFileId, openaiFileId),
        ),
      );
  }

  async #validateSynthesisJobSources(job: SynthesisJob, retrievalRunId: string): Promise<string[]> {
    const requestedIds = [...new Set(job.sourceRevisions.map((source) => source.documentId))];
    if (requestedIds.length !== job.sourceRevisions.length) {
      throw new WorkerJobError(
        "duplicate_source",
        "The synthesis source set contains duplicate documents.",
      );
    }
    const rows = await this.#db
      .select({
        documentId: retrievalRunSources.documentId,
        documentVersionId: retrievalRunSources.documentVersionId,
        dropboxRevision: retrievalRunSources.dropboxRevision,
        sourceSha256: retrievalRunSources.sourceSha256,
      })
      .from(retrievalRunSources)
      .innerJoin(
        normalizedDocuments,
        and(
          eq(normalizedDocuments.tenantId, retrievalRunSources.tenantId),
          eq(normalizedDocuments.documentId, retrievalRunSources.documentId),
          eq(normalizedDocuments.documentVersionId, retrievalRunSources.documentVersionId),
        ),
      )
      .where(
        and(
          eq(retrievalRunSources.tenantId, job.tenantId),
          eq(retrievalRunSources.retrievalRunId, retrievalRunId),
          inArray(retrievalRunSources.documentId, requestedIds),
        ),
      );
    const byDocument = new Map(rows.map((row) => [row.documentId, row] as const));
    return job.sourceRevisions.map((requested) => {
      const row = byDocument.get(requested.documentId);
      if (
        !row ||
        row.dropboxRevision !== requested.dropboxRevision ||
        row.sourceSha256 !== requested.sourceChecksum
      ) {
        throw new WorkerJobError(
          "stale_source_set",
          "The synthesis source set is stale or outside the corpus boundary.",
        );
      }
      return row.documentVersionId;
    });
  }

  async #assertSyncNotCancelled(
    tenantId: string,
    runId: string,
    signal: AbortSignal,
  ): Promise<void> {
    signal.throwIfAborted();
    const [run] = await this.#db
      .select({ cancelled: syncRuns.cancelRequestedAt })
      .from(syncRuns)
      .where(and(eq(syncRuns.tenantId, tenantId), eq(syncRuns.id, runId)))
      .limit(1);
    if (!run || run.cancelled)
      throw new WorkerJobError("cancelled", "The synchronization was cancelled.");
  }

  async #markSyncCancelled(tenantId: string, runId: string): Promise<void> {
    await this.#db
      .update(syncRuns)
      .set({ status: "cancelled", finishedAt: this.#now() })
      .where(and(eq(syncRuns.tenantId, tenantId), eq(syncRuns.id, runId)));
  }

  async #audit(
    tenantId: string,
    actorUserId: string,
    action: string,
    resourceType: string,
    resourceId: string,
    details: Record<string, unknown>,
  ): Promise<void> {
    await this.#db.insert(auditEvents).values({
      tenantId,
      actorUserId,
      action,
      resourceType,
      resourceId,
      details,
    });
  }
}

class DatabaseSyncRepository implements SyncRepository {
  constructor(private readonly db: Database) {}

  async getCursor(tenantId: string, corpusRootId: string): Promise<string | null> {
    const [row] = await this.db
      .select({ cursor: syncCursors.cursor })
      .from(syncCursors)
      .where(and(eq(syncCursors.tenantId, tenantId), eq(syncCursors.corpusRootId, corpusRootId)))
      .limit(1);
    return row?.cursor ?? null;
  }

  async applyPage(
    tenantId: string,
    corpusRootId: string,
    entries: readonly DropboxDelta[],
    cursor: string,
  ): Promise<{ ingestionRevisions: string[]; deletedDocuments: string[] }> {
    return this.db.transaction(async (transaction) => {
      const ingestionRevisions: string[] = [];
      const deletedDocuments = new Set<string>();
      const files = entries.filter(
        (entry): entry is Extract<DropboxDelta, { tag: "file" }> => entry.tag === "file",
      );

      for (const entry of entries) {
        if (entry.tag !== "deleted") continue;
        const path = normalizeDropboxPath(entry.path).toLocaleLowerCase("en-US");
        const tombstoned = await transaction
          .update(documents)
          .set({ status: "tombstoned", tombstonedAt: new Date(), updatedAt: new Date() })
          .where(
            and(
              eq(documents.tenantId, tenantId),
              eq(documents.corpusRootId, corpusRootId),
              eq(documents.normalizedPath, path),
              isNull(documents.tombstonedAt),
            ),
          )
          .returning({ id: documents.id });
        for (const row of tombstoned) deletedDocuments.add(row.id);
      }

      if (files.length > 0) {
        const existing = await transaction
          .select({
            id: documents.id,
            fileId: documents.dropboxFileId,
            path: documents.normalizedPath,
          })
          .from(documents)
          .where(
            and(
              eq(documents.tenantId, tenantId),
              eq(documents.corpusRootId, corpusRootId),
              inArray(
                documents.dropboxFileId,
                files.map((entry) => entry.fileId),
              ),
            ),
          );
        const targetByFile = new Map(
          files.map((entry) => [entry.fileId, entry.path.toLocaleLowerCase("en-US")] as const),
        );
        for (const row of existing) {
          if (targetByFile.get(row.fileId) !== row.path) {
            await transaction
              .update(documents)
              .set({
                displayPath: `/.__agng_sync_move__/${row.id}`,
                normalizedPath: `/.__agng_sync_move__/${row.id}`,
                updatedAt: new Date(),
              })
              .where(and(eq(documents.tenantId, tenantId), eq(documents.id, row.id)));
          }
        }

        const targetPaths = [
          ...new Set(
            files.map((entry) => normalizeDropboxPath(entry.path).toLocaleLowerCase("en-US")),
          ),
        ];
        const activePathOccupants = await transaction
          .select({
            id: documents.id,
            fileId: documents.dropboxFileId,
            path: documents.normalizedPath,
          })
          .from(documents)
          .where(
            and(
              eq(documents.tenantId, tenantId),
              eq(documents.corpusRootId, corpusRootId),
              inArray(documents.normalizedPath, targetPaths),
              isNull(documents.tombstonedAt),
            ),
          );
        const displacedDocumentIds = identifyDisplacedDocumentIds(files, activePathOccupants);
        if (displacedDocumentIds.length > 0) {
          const displaced = await transaction
            .update(documents)
            .set({ status: "tombstoned", tombstonedAt: new Date(), updatedAt: new Date() })
            .where(
              and(
                eq(documents.tenantId, tenantId),
                eq(documents.corpusRootId, corpusRootId),
                inArray(documents.id, displacedDocumentIds),
                isNull(documents.tombstonedAt),
              ),
            )
            .returning({ id: documents.id });
          for (const row of displaced) deletedDocuments.add(row.id);
        }
      }

      for (const entry of files) {
        const normalizedPath = normalizeDropboxPath(entry.path).toLocaleLowerCase("en-US");
        const filename = entry.path.slice(entry.path.lastIndexOf("/") + 1);
        const extensionIndex = filename.lastIndexOf(".");
        const extension =
          extensionIndex > 0
            ? filename.slice(extensionIndex).toLocaleLowerCase("en-US")
            : ".unknown";
        const [document] = await transaction
          .insert(documents)
          .values({
            tenantId,
            corpusRootId,
            dropboxFileId: entry.fileId,
            displayPath: normalizeDropboxPath(entry.path),
            normalizedPath,
            filename,
            extension,
            status: "discovered",
          })
          .onConflictDoUpdate({
            target: [documents.tenantId, documents.corpusRootId, documents.dropboxFileId],
            set: {
              displayPath: normalizeDropboxPath(entry.path),
              normalizedPath,
              filename,
              extension,
              status: sql`CASE WHEN ${documents.status} = 'searchable' THEN ${documents.status} ELSE 'discovered'::document_status END`,
              tombstonedAt: null,
              lastSeenAt: new Date(),
              updatedAt: new Date(),
            },
          })
          .returning({ id: documents.id });
        if (!document) throw new Error("Dropbox document metadata could not be persisted.");
        const [version] = await transaction
          .insert(documentVersions)
          .values({
            tenantId,
            documentId: document.id,
            dropboxRevision: entry.revision,
            dropboxContentHash: entry.contentHash || null,
            byteSize: entry.bytes,
            serverModifiedAt: new Date(entry.serverModified),
            ingestionStatus: "pending",
          })
          .onConflictDoUpdate({
            target: [
              documentVersions.tenantId,
              documentVersions.documentId,
              documentVersions.dropboxRevision,
            ],
            set: {
              dropboxContentHash: entry.contentHash || null,
              byteSize: entry.bytes,
              serverModifiedAt: new Date(entry.serverModified),
              updatedAt: new Date(),
            },
          })
          .returning({ id: documentVersions.id, status: documentVersions.ingestionStatus });
        if (!version) throw new Error("Dropbox document revision could not be persisted.");
        if (version.status !== "searchable" && version.status !== "retired") {
          ingestionRevisions.push(version.id);
        }
      }
      await transaction
        .insert(syncCursors)
        .values({ tenantId, corpusRootId, cursor })
        .onConflictDoUpdate({
          target: [syncCursors.tenantId, syncCursors.corpusRootId],
          set: { cursor, updatedAt: new Date() },
        });
      return { ingestionRevisions, deletedDocuments: [...deletedDocuments] };
    });
  }

  async reconcileSnapshot(
    tenantId: string,
    corpusRootId: string,
    seenFileIds: readonly string[],
  ): Promise<{ deletedDocuments: string[] }> {
    const activeDocuments = await this.db
      .select({ id: documents.id, fileId: documents.dropboxFileId })
      .from(documents)
      .where(
        and(
          eq(documents.tenantId, tenantId),
          eq(documents.corpusRootId, corpusRootId),
          isNull(documents.tombstonedAt),
        ),
      );
    const seen = new Set(seenFileIds);
    const missingDocumentIds = activeDocuments
      .filter((document) => !seen.has(document.fileId))
      .map((document) => document.id);
    const now = new Date();
    for (let offset = 0; offset < missingDocumentIds.length; offset += 500) {
      const ids = missingDocumentIds.slice(offset, offset + 500);
      await this.db
        .update(documents)
        .set({ status: "tombstoned", tombstonedAt: now, updatedAt: now })
        .where(
          and(
            eq(documents.tenantId, tenantId),
            eq(documents.corpusRootId, corpusRootId),
            inArray(documents.id, ids),
            isNull(documents.tombstonedAt),
          ),
        );
    }
    return { deletedDocuments: missingDocumentIds };
  }

  async invalidateCursor(tenantId: string, corpusRootId: string): Promise<void> {
    await this.db
      .delete(syncCursors)
      .where(and(eq(syncCursors.tenantId, tenantId), eq(syncCursors.corpusRootId, corpusRootId)));
  }
}

export function identifyDisplacedDocumentIds(
  files: readonly Extract<DropboxDelta, { tag: "file" }>[],
  activePathOccupants: readonly { id: string; fileId: string; path: string }[],
): string[] {
  const incomingFileByPath = new Map(
    files.map((entry) => [
      normalizeDropboxPath(entry.path).toLocaleLowerCase("en-US"),
      entry.fileId,
    ]),
  );
  return activePathOccupants
    .filter((occupant) => {
      const incomingFileId = incomingFileByPath.get(occupant.path);
      return incomingFileId !== undefined && incomingFileId !== occupant.fileId;
    })
    .map((occupant) => occupant.id);
}

class DatabaseIngestionRepository implements IngestionRepository {
  constructor(
    private readonly db: Database,
    private readonly storage: LocalNormalizedStorage,
    private readonly ontology: RegexOntology,
    private readonly record: IngestionRecord,
    private readonly now: () => Date,
  ) {}

  async reserveRevision(
    revision: IngestionRevision,
  ): Promise<{ versionId: string; alreadyActive: boolean }> {
    if (
      revision.tenantId !== this.record.tenantId ||
      revision.documentId !== this.record.documentId ||
      revision.dropboxRevision !== this.record.dropboxRevision
    ) {
      throw new WorkerJobError(
        "frozen_revision_mismatch",
        "The ingestion reservation changed its frozen revision.",
      );
    }
    const [active] = await this.db
      .select({ id: activeDocumentVersions.documentVersionId })
      .from(activeDocumentVersions)
      .innerJoin(
        openaiFileMappings,
        and(
          eq(openaiFileMappings.tenantId, activeDocumentVersions.tenantId),
          eq(openaiFileMappings.documentVersionId, activeDocumentVersions.documentVersionId),
          eq(openaiFileMappings.ingestionVersion, INGESTION_VERSION),
          eq(openaiFileMappings.status, "ready"),
          isNull(openaiFileMappings.retiredAt),
          isNull(openaiFileMappings.deletedAt),
        ),
      )
      .innerJoin(
        openaiVectorStores,
        and(
          eq(openaiVectorStores.tenantId, openaiFileMappings.tenantId),
          eq(openaiVectorStores.id, openaiFileMappings.vectorStoreId),
          eq(openaiVectorStores.status, "ready"),
          isNull(openaiVectorStores.deletedAt),
        ),
      )
      .where(
        and(
          eq(activeDocumentVersions.tenantId, revision.tenantId),
          eq(activeDocumentVersions.documentId, revision.documentId),
          eq(activeDocumentVersions.documentVersionId, this.record.versionId),
        ),
      )
      .limit(1);
    if (!active) {
      await this.db
        .update(documentVersions)
        .set({
          ingestionStatus: "downloading",
          errorCode: null,
          errorMessage: null,
          updatedAt: this.now(),
        })
        .where(
          and(
            eq(documentVersions.tenantId, revision.tenantId),
            eq(documentVersions.id, this.record.versionId),
          ),
        );
      await this.db
        .update(documents)
        .set({ status: "processing", updatedAt: this.now() })
        .where(
          and(eq(documents.tenantId, revision.tenantId), eq(documents.id, revision.documentId)),
        );
    }
    return { versionId: this.record.versionId, alreadyActive: active !== undefined };
  }

  async saveNormalized(
    versionId: string,
    normalized: NormalizedDocument,
    chunks: DocumentChunk[],
  ): Promise<void> {
    const storageLocator = await this.storage.write({
      tenantId: this.record.tenantId,
      documentVersionId: versionId,
      checksum: normalized.normalizedChecksum,
      markdown: normalized.markdown,
    });
    const locatorMap = Object.fromEntries(
      chunks.map((chunk) => [
        String(chunk.index),
        {
          locator: chunk.locator,
          characterStart: chunk.characterStart,
          characterEnd: chunk.characterEnd,
          checksum: chunk.checksum,
        },
      ]),
    );
    await this.db.transaction(async (transaction) => {
      await transaction
        .update(documentVersions)
        .set({
          ingestionStatus: "regex_indexing",
          sourceSha256: normalized.sourceChecksum,
          parserId: this.record.path.slice(this.record.path.lastIndexOf(".") + 1),
          parserVersion: normalized.ingestionVersion,
          updatedAt: this.now(),
        })
        .where(
          and(
            eq(documentVersions.tenantId, this.record.tenantId),
            eq(documentVersions.id, versionId),
          ),
        );
      await transaction
        .insert(normalizedDocuments)
        .values({
          tenantId: this.record.tenantId,
          documentId: this.record.documentId,
          documentVersionId: versionId,
          ingestionVersion: normalized.ingestionVersion,
          normalizedSha256: normalized.normalizedChecksum,
          sourceSha256: normalized.sourceChecksum,
          storageLocator,
          characterCount: normalized.markdown.length,
          lineCount: countLines(normalized.markdown),
          chunkCount: chunks.length,
          locatorMap,
        })
        .onConflictDoUpdate({
          target: [
            normalizedDocuments.tenantId,
            normalizedDocuments.documentVersionId,
            normalizedDocuments.ingestionVersion,
          ],
          set: {
            normalizedSha256: normalized.normalizedChecksum,
            sourceSha256: normalized.sourceChecksum,
            storageLocator,
            characterCount: normalized.markdown.length,
            lineCount: countLines(normalized.markdown),
            chunkCount: chunks.length,
            locatorMap,
          },
        });
    });
  }

  async replaceRegexHits(
    versionId: string,
    hits: readonly OntologyMatch[],
    advanceIngestion = true,
    replaceOrigin?: OntologyMatch["origin"],
  ): Promise<void> {
    const [normalized] = await this.db
      .select({ id: normalizedDocuments.id })
      .from(normalizedDocuments)
      .where(
        and(
          eq(normalizedDocuments.tenantId, this.record.tenantId),
          eq(normalizedDocuments.documentVersionId, versionId),
        ),
      )
      .orderBy(sql`${normalizedDocuments.createdAt} DESC`)
      .limit(1);
    if (!normalized) throw new Error("Normalized document metadata is unavailable.");
    const databaseVersionId = await ensureOntologyDatabaseVersion(this.db, this.ontology);
    const calibrationOverlayId = await ensureCalibrationOverlayVersion(
      this.db,
      this.ontology,
      databaseVersionId,
    );
    const terminologyComponentIds = await requireTerminologyComponentVersions(
      this.db,
      this.ontology,
      databaseVersionId,
    );
    const canonicalTerms = [...new Set(hits.map((hit) => hit.canonicalTerm))];
    if (canonicalTerms.length === 0) {
      await this.db.transaction(async (transaction) => {
        await transaction
          .delete(regexTermHits)
          .where(
            and(
              eq(regexTermHits.tenantId, this.record.tenantId),
              eq(regexTermHits.documentVersionId, versionId),
              ...(replaceOrigin === undefined ? [] : [eq(regexTermHits.origin, replaceOrigin)]),
            ),
          );
        await transaction
          .insert(documentRegexOverlayIndexes)
          .values({
            tenantId: this.record.tenantId,
            documentId: this.record.documentId,
            documentVersionId: versionId,
            normalizedDocumentId: normalized.id,
            calibrationOverlayId,
            overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
            ontologyRuntimeSha256: this.ontology.runtimeChecksum,
            status: "completed",
            hitCount: 0,
            indexedAt: this.now(),
            updatedAt: this.now(),
          })
          .onConflictDoUpdate({
            target: [
              documentRegexOverlayIndexes.tenantId,
              documentRegexOverlayIndexes.normalizedDocumentId,
              documentRegexOverlayIndexes.calibrationOverlayId,
            ],
            set: {
              status: "completed",
              hitCount: 0,
              overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
              ontologyRuntimeSha256: this.ontology.runtimeChecksum,
              errorCode: null,
              errorMessage: null,
              indexedAt: this.now(),
              updatedAt: this.now(),
            },
          });
        if (advanceIngestion) {
          await transaction
            .update(documentVersions)
            .set({ ingestionStatus: "uploading", updatedAt: this.now() })
            .where(
              and(
                eq(documentVersions.tenantId, this.record.tenantId),
                eq(documentVersions.id, versionId),
              ),
            );
        }
      });
      return;
    }
    const categoryRows = await this.db
      .select({ id: regexCategories.id, key: regexCategories.key })
      .from(regexCategories)
      .where(eq(regexCategories.regexDatabaseVersionId, databaseVersionId));
    const categoryIdByKey = new Map(
      categoryRows.map((category) => [category.key, category.id] as const),
    );
    const hitMetadata = new Map<
      string,
      {
        categoryId?: string;
        scopes: Set<string>;
        ambiguous: boolean;
        origin: OntologyMatch["origin"];
        componentId?: string;
        stableConceptId?: string;
        matchRanking?: OntologyMatch["matchRanking"];
        overlayRationale?: string;
      }
    >();
    for (const hit of hits) {
      const current = hitMetadata.get(hit.canonicalTerm) ?? {
        scopes: new Set<string>(),
        ambiguous: hit.ambiguous,
        origin: hit.origin,
      };
      if (current.origin !== hit.origin) {
        throw new Error("A canonical ontology term resolved to conflicting vocabulary origins.");
      }
      if (hit.componentId !== undefined) current.componentId = hit.componentId;
      if (hit.stableConceptId !== undefined) current.stableConceptId = hit.stableConceptId;
      if (hit.matchRanking !== undefined) current.matchRanking = hit.matchRanking;
      current.scopes.add(hit.scope);
      current.ambiguous ||= hit.ambiguous;
      const categoryId = categoryIdByKey.get(hit.category);
      if (categoryId && current.categoryId === undefined) current.categoryId = categoryId;
      if (hit.overlayRationale) current.overlayRationale = hit.overlayRationale;
      hitMetadata.set(hit.canonicalTerm, current);
    }
    for (const canonicalTerm of canonicalTerms) {
      const metadata = hitMetadata.get(canonicalTerm);
      if (!metadata) continue;
      const ontologyComponentId =
        metadata.componentId === undefined
          ? undefined
          : terminologyComponentIds.get(metadata.componentId);
      if (metadata.componentId !== undefined && ontologyComponentId === undefined) {
        throw new Error(`Ontology component is not installed: ${metadata.componentId}.`);
      }
      await this.db
        .insert(regexTerms)
        .values({
          regexDatabaseVersionId: databaseVersionId,
          ...(metadata.categoryId === undefined ? {} : { categoryId: metadata.categoryId }),
          canonicalTerm,
          normalizedTerm: canonicalTerm.normalize("NFKC").toLocaleLowerCase("en-US"),
          specificity: Math.max(1, canonicalTerm.length),
          highAmbiguity: metadata.ambiguous,
          explicitlyDefined:
            this.ontology.database.explicitly_defined_terms.includes(canonicalTerm),
          highSpecificity: !metadata.ambiguous,
          scopes: [...metadata.scopes],
          origin: metadata.origin,
          ...(ontologyComponentId === undefined ? {} : { ontologyComponentId }),
          ...(metadata.stableConceptId === undefined
            ? {}
            : { stableConceptId: metadata.stableConceptId }),
          ...(metadata.matchRanking === undefined
            ? {}
            : {
                matchPolicy: {
                  ranking: metadata.matchRanking,
                  requiresAnchor: metadata.ambiguous,
                },
              }),
          conceptProvenance:
            metadata.componentId === undefined
              ? []
              : [
                  {
                    componentId: metadata.componentId,
                    stableConceptId: metadata.stableConceptId,
                  },
                ],
          ...(metadata.origin === "calibration_addendum"
            ? {
                calibrationOverlayId,
                calibrationRationale: metadata.overlayRationale,
              }
            : {}),
        })
        .onConflictDoUpdate({
          target: [regexTerms.regexDatabaseVersionId, regexTerms.canonicalTerm],
          set: {
            ...(metadata.categoryId === undefined ? {} : { categoryId: metadata.categoryId }),
            highAmbiguity: metadata.ambiguous,
            explicitlyDefined:
              this.ontology.database.explicitly_defined_terms.includes(canonicalTerm),
            highSpecificity: !metadata.ambiguous,
            scopes: [...metadata.scopes],
            origin: metadata.origin,
            ontologyComponentId: ontologyComponentId ?? null,
            stableConceptId: metadata.stableConceptId ?? null,
            matchPolicy:
              metadata.matchRanking === undefined
                ? null
                : { ranking: metadata.matchRanking, requiresAnchor: metadata.ambiguous },
            conceptProvenance:
              metadata.componentId === undefined
                ? []
                : [
                    {
                      componentId: metadata.componentId,
                      stableConceptId: metadata.stableConceptId,
                    },
                  ],
            calibrationOverlayId:
              metadata.origin === "calibration_addendum" ? calibrationOverlayId : null,
            calibrationRationale:
              metadata.origin === "calibration_addendum"
                ? (metadata.overlayRationale ?? null)
                : null,
          },
        });
    }
    const termRows = await this.db
      .select({ id: regexTerms.id, canonicalTerm: regexTerms.canonicalTerm })
      .from(regexTerms)
      .where(
        and(
          eq(regexTerms.regexDatabaseVersionId, databaseVersionId),
          inArray(regexTerms.canonicalTerm, canonicalTerms),
        ),
      );
    const termByCanonical = new Map(termRows.map((term) => [term.canonicalTerm, term.id] as const));
    await this.db.transaction(async (transaction) => {
      await transaction
        .delete(regexTermHits)
        .where(
          and(
            eq(regexTermHits.tenantId, this.record.tenantId),
            eq(regexTermHits.documentVersionId, versionId),
            ...(replaceOrigin === undefined ? [] : [eq(regexTermHits.origin, replaceOrigin)]),
          ),
        );
      if (hits.length > 0) {
        const values = hits.map((hit) => {
          const regexTermId = termByCanonical.get(hit.canonicalTerm);
          if (!regexTermId)
            throw new Error("A matched ontology term is absent from its metadata version.");
          return {
            tenantId: this.record.tenantId,
            documentId: this.record.documentId,
            documentVersionId: versionId,
            normalizedDocumentId: normalized.id,
            regexDatabaseVersionId: databaseVersionId,
            regexTermId,
            scope: hit.scope,
            matchedSurfaceForm: hit.matchedSurfaceForm,
            relationship: hit.relationship,
            characterStart: hit.characterStart,
            characterEnd: hit.characterEnd,
            contextCharacterStart: hit.contextCharacterStart,
            contextCharacterEnd: hit.contextCharacterEnd,
            locator: hit.locator,
            boundedContext: hit.normalizedContext ?? hit.context,
            anchored: hit.anchored,
            rankingBoost:
              hit.origin === "calibration_addendum"
                ? hit.overlayBoostEligible
                  ? 0.24
                  : 0
                : hit.origin === "seed_terminology" || hit.origin === "critical_correction"
                  ? terminologyRankingBoost(hit)
                  : hit.ambiguous
                    ? hit.anchored
                      ? 0.05
                      : 0
                    : 0.2,
            origin: hit.origin,
            calibrationOverlayId:
              hit.origin === "calibration_addendum" ? calibrationOverlayId : null,
            ontologyComponentId:
              hit.componentId === undefined
                ? null
                : (terminologyComponentIds.get(hit.componentId) ?? null),
            stableConceptId: hit.stableConceptId ?? null,
            matchRanking: hit.matchRanking ?? null,
            conceptProvenance:
              hit.componentId === undefined
                ? []
                : [
                    {
                      componentId: hit.componentId,
                      componentKind: hit.componentKind,
                      stableConceptId: hit.stableConceptId,
                      checksum: hit.overlayChecksum,
                    },
                  ],
          };
        });
        for (let offset = 0; offset < values.length; offset += 250) {
          await transaction.insert(regexTermHits).values(values.slice(offset, offset + 250));
        }
      }
      await transaction
        .insert(documentRegexOverlayIndexes)
        .values({
          tenantId: this.record.tenantId,
          documentId: this.record.documentId,
          documentVersionId: versionId,
          normalizedDocumentId: normalized.id,
          calibrationOverlayId,
          overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
          ontologyRuntimeSha256: this.ontology.runtimeChecksum,
          status: "completed",
          hitCount: hits.filter((hit) => hit.origin === "calibration_addendum").length,
          indexedAt: this.now(),
          updatedAt: this.now(),
        })
        .onConflictDoUpdate({
          target: [
            documentRegexOverlayIndexes.tenantId,
            documentRegexOverlayIndexes.normalizedDocumentId,
            documentRegexOverlayIndexes.calibrationOverlayId,
          ],
          set: {
            status: "completed",
            hitCount: hits.filter((hit) => hit.origin === "calibration_addendum").length,
            overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
            ontologyRuntimeSha256: this.ontology.runtimeChecksum,
            errorCode: null,
            errorMessage: null,
            indexedAt: this.now(),
            updatedAt: this.now(),
          },
        });
      if (advanceIngestion) {
        await transaction
          .update(documentVersions)
          .set({ ingestionStatus: "uploading", updatedAt: this.now() })
          .where(
            and(
              eq(documentVersions.tenantId, this.record.tenantId),
              eq(documentVersions.id, versionId),
            ),
          );
      }
    });
  }

  async replaceCalibrationOverlayHits(
    versionId: string,
    overlayHits: readonly OntologyMatch[],
  ): Promise<void> {
    if (overlayHits.some((hit) => hit.origin !== "calibration_addendum")) {
      throw new Error("Calibration backfill accepted a non-overlay ontology hit.");
    }
    await this.replaceRegexHits(versionId, overlayHits, false, "calibration_addendum");
  }

  async activateVersion(
    versionId: string,
    mapping: HostedMapping,
  ): Promise<{ retired?: HostedMapping }> {
    return this.db.transaction(async (transaction) => {
      const [prior] = await transaction
        .select({
          priorVersionId: activeDocumentVersions.documentVersionId,
        })
        .from(activeDocumentVersions)
        .where(
          and(
            eq(activeDocumentVersions.tenantId, this.record.tenantId),
            eq(activeDocumentVersions.documentId, this.record.documentId),
          ),
        )
        .limit(1)
        .for("update");
      await transaction
        .insert(activeDocumentVersions)
        .values({
          tenantId: this.record.tenantId,
          documentId: this.record.documentId,
          documentVersionId: versionId,
          activatedAt: this.now(),
        })
        .onConflictDoUpdate({
          target: [activeDocumentVersions.tenantId, activeDocumentVersions.documentId],
          set: { documentVersionId: versionId, activatedAt: this.now() },
        });
      await transaction
        .update(documentVersions)
        .set({ ingestionStatus: "searchable", indexedAt: this.now(), updatedAt: this.now() })
        .where(
          and(
            eq(documentVersions.tenantId, this.record.tenantId),
            eq(documentVersions.id, versionId),
          ),
        );
      await transaction
        .update(documents)
        .set({ status: "searchable", updatedAt: this.now() })
        .where(
          and(
            eq(documents.tenantId, this.record.tenantId),
            eq(documents.id, this.record.documentId),
          ),
        );
      if (prior && prior.priorVersionId !== versionId) {
        await transaction
          .update(documentVersions)
          .set({ ingestionStatus: "retired", retiredAt: this.now(), updatedAt: this.now() })
          .where(
            and(
              eq(documentVersions.tenantId, this.record.tenantId),
              eq(documentVersions.id, prior.priorVersionId),
            ),
          );
      }
      await transaction
        .update(openaiFileMappings)
        .set({ status: "retiring", retiredAt: this.now() })
        .where(
          and(
            eq(openaiFileMappings.tenantId, this.record.tenantId),
            eq(openaiFileMappings.documentId, this.record.documentId),
            eq(openaiFileMappings.status, "ready"),
            ne(openaiFileMappings.openaiFileId, mapping.hostedFileId),
            isNull(openaiFileMappings.deletedAt),
          ),
        );
      return {};
    });
  }

  async recordFailure(versionId: string, code: string, _message: string): Promise<void> {
    const safe = classifyWorkerError(new WorkerJobError(code, safeIngestionMessage(code)));
    const ingestionStatus =
      code === "requires_ocr" || code === "encrypted_pdf"
        ? "requires_ocr"
        : code === "unsupported_type"
          ? "unsupported"
          : code === "empty_extraction"
            ? "empty"
            : "failed";
    const documentStatus =
      ingestionStatus === "requires_ocr"
        ? "requires_ocr"
        : ingestionStatus === "unsupported"
          ? "unsupported"
          : "error";
    await this.db.transaction(async (transaction) => {
      await transaction
        .update(documentVersions)
        .set({
          ingestionStatus,
          errorCode: safe.code,
          errorMessage: safe.message,
          retryCount: sql`${documentVersions.retryCount} + 1`,
          updatedAt: this.now(),
        })
        .where(
          and(
            eq(documentVersions.tenantId, this.record.tenantId),
            eq(documentVersions.id, versionId),
          ),
        );
      await transaction
        .update(documents)
        .set({ status: documentStatus, updatedAt: this.now() })
        .where(
          and(
            eq(documents.tenantId, this.record.tenantId),
            eq(documents.id, this.record.documentId),
          ),
        );
    });
  }
}

/**
 * Recomputes only local lexical/ontology hits for already-active normalized
 * revisions. It performs no Dropbox listing/download and no hosted AI upload.
 */
export async function reindexActiveTerminology(
  db: Database,
  ontology: RegexOntology,
  storage = new LocalNormalizedStorage(),
): Promise<{ revisions: number; hits: number }> {
  const revisions = await db
    .select({
      tenantId: documents.tenantId,
      corpusRootId: documents.corpusRootId,
      documentId: documents.id,
      dropboxFileId: documents.dropboxFileId,
      dropboxRevision: documentVersions.dropboxRevision,
      path: documents.displayPath,
      mimeType: documents.mimeType,
      versionId: documentVersions.id,
      connectionId: corpusRoots.connectionId,
      byteSize: documentVersions.byteSize,
      serverModifiedAt: documentVersions.serverModifiedAt,
      normalizedSha256: normalizedDocuments.normalizedSha256,
      storageLocator: normalizedDocuments.storageLocator,
      locatorMap: normalizedDocuments.locatorMap,
    })
    .from(activeDocumentVersions)
    .innerJoin(
      documents,
      and(
        eq(documents.tenantId, activeDocumentVersions.tenantId),
        eq(documents.id, activeDocumentVersions.documentId),
      ),
    )
    .innerJoin(
      corpusRoots,
      and(eq(corpusRoots.tenantId, documents.tenantId), eq(corpusRoots.id, documents.corpusRootId)),
    )
    .innerJoin(
      documentVersions,
      and(
        eq(documentVersions.tenantId, activeDocumentVersions.tenantId),
        eq(documentVersions.id, activeDocumentVersions.documentVersionId),
      ),
    )
    .innerJoin(
      normalizedDocuments,
      and(
        eq(normalizedDocuments.tenantId, activeDocumentVersions.tenantId),
        eq(normalizedDocuments.documentVersionId, activeDocumentVersions.documentVersionId),
        eq(normalizedDocuments.ingestionVersion, INGESTION_VERSION),
      ),
    )
    .orderBy(asc(documents.id));

  let totalHits = 0;
  for (const record of revisions) {
    const markdown = await storage.read({
      tenantId: record.tenantId,
      documentVersionId: record.versionId,
      checksum: record.normalizedSha256,
      storageLocator: record.storageLocator,
    });
    const chunks: DocumentChunk[] = Object.entries(record.locatorMap)
      .map(([index, chunk]) => ({
        index: Number(index),
        text: markdown.slice(chunk.characterStart, chunk.characterEnd),
        checksum: chunk.checksum,
        locator: chunk.locator,
        characterStart: chunk.characterStart,
        characterEnd: chunk.characterEnd,
      }))
      .sort((left, right) => left.index - right.index);
    const projectSearchView = createMarkerAwareSearchProjector(markdown);
    const hits = chunks.flatMap((chunk) => {
      const searchView = projectSearchView(chunk);
      const scopeHits = ontology.scopes.flatMap((scope) =>
        ontology.match(searchView.text, {
          documentId: record.documentId,
          revisionId: record.dropboxRevision,
          scope,
          contextCharacters: 1_000,
        }),
      );
      const categoryHits = ontology.categories.flatMap((category) =>
        ontology
          .match(searchView.text, {
            documentId: record.documentId,
            revisionId: record.dropboxRevision,
            categories: [category],
            contextCharacters: 1_000,
          })
          .map((hit) => ({ ...hit, scope: `category:${category}` as const })),
      );
      return [...scopeHits, ...categoryHits].map((hit) => {
        const projectedMatch = searchView.projectMatch(hit.characterStart, hit.characterEnd);
        const projectedContext = searchView.projectMatch(
          hit.contextCharacterStart ?? hit.characterStart,
          hit.contextCharacterEnd ?? hit.characterEnd,
        );
        const contextStart = Math.max(
          projectedContext.characterStart,
          projectedMatch.characterStart - 2_000,
        );
        const contextEnd = Math.min(
          projectedContext.characterEnd,
          Math.max(projectedMatch.characterEnd, contextStart + 4_000),
        );
        return {
          ...hit,
          ...projectedMatch,
          normalizedContext: markdown.slice(contextStart, contextEnd),
          contextCharacterStart: contextStart,
          contextCharacterEnd: contextEnd,
        };
      });
    });
    const repository = new DatabaseIngestionRepository(
      db,
      storage,
      ontology,
      {
        tenantId: record.tenantId,
        corpusRootId: record.corpusRootId,
        documentId: record.documentId,
        dropboxFileId: record.dropboxFileId,
        dropboxRevision: record.dropboxRevision,
        path: record.path,
        ...(record.mimeType === null ? {} : { mimeType: record.mimeType }),
        versionId: record.versionId,
        connectionId: record.connectionId,
        byteSize: record.byteSize,
        serverModifiedAt: record.serverModifiedAt,
      },
      () => new Date(),
    );
    await repository.replaceRegexHits(record.versionId, hits, false);
    totalHits += hits.length;
  }
  return { revisions: revisions.length, hits: totalHits };
}

class DatabaseVectorPort implements IngestionVectorPort {
  constructor(
    private readonly db: Database,
    private readonly ai: AiAdapter,
    private readonly tenantId: string,
    private readonly resolveVectorStore: (signal?: AbortSignal) => Promise<string>,
    private readonly now: () => Date,
  ) {}

  async uploadNormalized(
    input: Parameters<IngestionVectorPort["uploadNormalized"]>[0],
    signal?: AbortSignal,
  ): Promise<HostedMapping> {
    if (input.tenantId !== this.tenantId)
      throw new WorkerJobError("tenant_mismatch", "The vector upload crossed a tenant boundary.");
    const [version] = await this.db
      .select({
        versionId: documentVersions.id,
        normalizedId: normalizedDocuments.id,
      })
      .from(documentVersions)
      .innerJoin(
        normalizedDocuments,
        and(
          eq(normalizedDocuments.tenantId, documentVersions.tenantId),
          eq(normalizedDocuments.documentVersionId, documentVersions.id),
          eq(normalizedDocuments.ingestionVersion, input.ingestionVersion),
        ),
      )
      .where(
        and(
          eq(documentVersions.tenantId, this.tenantId),
          eq(documentVersions.documentId, input.documentId),
          eq(documentVersions.dropboxRevision, input.dropboxRevision),
        ),
      )
      .limit(1);
    if (!version) throw new Error("Vector upload metadata is unavailable.");
    const remoteVectorStoreId = await this.resolveVectorStore(signal);
    const [vectorStore] = await this.db
      .select({ id: openaiVectorStores.id })
      .from(openaiVectorStores)
      .where(
        and(
          eq(openaiVectorStores.tenantId, this.tenantId),
          eq(openaiVectorStores.corpusRootId, input.corpusRootId),
          eq(openaiVectorStores.openaiVectorStoreId, remoteVectorStoreId),
          eq(openaiVectorStores.status, "ready"),
          isNull(openaiVectorStores.deletedAt),
        ),
      )
      .limit(1);
    if (!vectorStore) throw new Error("The active vector-store generation is unavailable.");
    const hostedAttributes = {
      tenant_id: input.tenantId,
      corpus_root_id: input.corpusRootId,
      document_id: input.documentId,
      dropbox_revision: input.dropboxRevision,
      document_revision_key: documentRevisionKey(input.documentId, input.dropboxRevision),
      extension: input.extension,
      ingestion_version: input.ingestionVersion,
    };
    const reservationKey = `agng-upload:${sha256(
      JSON.stringify({
        tenantId: input.tenantId,
        corpusRootId: input.corpusRootId,
        documentVersionId: version.versionId,
        normalizedDocumentId: version.normalizedId,
        vectorStoreId: vectorStore.id,
        ingestionVersion: input.ingestionVersion,
      }),
    )}`;
    const pendingRemoteId = `${PENDING_REMOTE_PREFIX}${reservationKey.slice("agng-upload:".length)}`;
    const localAttributes = {
      ...hostedAttributes,
      upload_reservation_key: reservationKey,
    };
    const [inserted] = await this.db
      .insert(openaiFileMappings)
      .values({
        tenantId: this.tenantId,
        corpusRootId: input.corpusRootId,
        documentId: input.documentId,
        documentVersionId: version.versionId,
        normalizedDocumentId: version.normalizedId,
        vectorStoreId: vectorStore.id,
        openaiFileId: pendingRemoteId,
        attributes: localAttributes,
        status: "uploading",
        ingestionVersion: input.ingestionVersion,
      })
      .onConflictDoNothing({
        target: [
          openaiFileMappings.tenantId,
          openaiFileMappings.vectorStoreId,
          openaiFileMappings.documentVersionId,
          openaiFileMappings.ingestionVersion,
        ],
      })
      .returning({
        id: openaiFileMappings.id,
        openaiFileId: openaiFileMappings.openaiFileId,
        vectorStoreFileId: openaiFileMappings.openaiVectorStoreFileId,
        status: openaiFileMappings.status,
        attributes: openaiFileMappings.attributes,
        lastErrorCode: openaiFileMappings.lastErrorCode,
      });
    const reservation =
      inserted ??
      (
        await this.db
          .select({
            id: openaiFileMappings.id,
            openaiFileId: openaiFileMappings.openaiFileId,
            vectorStoreFileId: openaiFileMappings.openaiVectorStoreFileId,
            status: openaiFileMappings.status,
            attributes: openaiFileMappings.attributes,
            lastErrorCode: openaiFileMappings.lastErrorCode,
          })
          .from(openaiFileMappings)
          .where(
            and(
              eq(openaiFileMappings.tenantId, this.tenantId),
              eq(openaiFileMappings.vectorStoreId, vectorStore.id),
              eq(openaiFileMappings.documentVersionId, version.versionId),
              eq(openaiFileMappings.ingestionVersion, input.ingestionVersion),
            ),
          )
          .limit(1)
      )[0];
    if (!reservation) throw new Error("Hosted-file upload reservation could not be resolved.");
    if (
      reservation.status === "ready" &&
      !isPendingRemoteId(reservation.openaiFileId) &&
      reservation.vectorStoreFileId
    ) {
      return {
        vectorStoreId: remoteVectorStoreId,
        hostedFileId: reservation.openaiFileId,
        vectorStoreFileId: reservation.vectorStoreFileId,
        status: "completed",
      };
    }
    if (reservation.status === "retiring") {
      throw new WorkerJobError(
        "hosted_retirement_pending",
        "An obsolete hosted mapping must be retired before this revision can be reindexed.",
      );
    }
    let persistedReservationKey = reservation.attributes.upload_reservation_key;
    if (typeof persistedReservationKey !== "string" || persistedReservationKey.length < 16) {
      throw new Error("Hosted-file upload reservation metadata is invalid.");
    }
    if (reservation.status === "deleted") {
      persistedReservationKey = `${reservationKey}:${randomUUID()}`;
      const reset = await this.db
        .update(openaiFileMappings)
        .set({
          openaiFileId: pendingRemoteId,
          openaiVectorStoreFileId: null,
          attributes: {
            ...localAttributes,
            upload_reservation_key: persistedReservationKey,
          },
          status: "uploading",
          readyAt: null,
          retiredAt: null,
          deletedAt: null,
          lastErrorCode: null,
        })
        .where(
          and(
            eq(openaiFileMappings.tenantId, this.tenantId),
            eq(openaiFileMappings.id, reservation.id),
          ),
        )
        .returning({ id: openaiFileMappings.id });
      if (reset.length !== 1) throw new Error("Deleted hosted mapping could not be reset.");
    }
    if (
      reservation.lastErrorCode === "hosted_orphan_cleanup_pending" &&
      !isPendingRemoteId(reservation.openaiFileId)
    ) {
      await this.ai.deleteHostedDocument(remoteVectorStoreId, reservation.openaiFileId, signal);
      persistedReservationKey = `${reservationKey}:${randomUUID()}`;
      const reset = await this.db
        .update(openaiFileMappings)
        .set({
          openaiFileId: pendingRemoteId,
          openaiVectorStoreFileId: null,
          attributes: {
            ...localAttributes,
            upload_reservation_key: persistedReservationKey,
          },
          status: "uploading",
          lastErrorCode: null,
        })
        .where(
          and(
            eq(openaiFileMappings.tenantId, this.tenantId),
            eq(openaiFileMappings.id, reservation.id),
          ),
        )
        .returning({ id: openaiFileMappings.id });
      if (reset.length !== 1) throw new Error("Hosted orphan reservation could not be reset.");
    }
    let hosted: Awaited<ReturnType<AiAdapter["uploadNormalizedDocument"]>>;
    try {
      hosted = await this.ai.uploadNormalizedDocument(
        {
          vectorStoreId: remoteVectorStoreId,
          filename: `${input.documentId}${input.extension}.md`,
          content: input.markdown,
          attributes: hostedAttributes,
          idempotencyKey: persistedReservationKey,
        },
        signal,
      );
    } catch (error) {
      const remoteNotFound = isRemoteNotFound(error);
      const missingStore =
        remoteNotFound &&
        (await this.ai.getVectorStoreStatus(remoteVectorStoreId, signal)) === "missing";
      await this.db.transaction(async (transaction) => {
        await transaction
          .update(openaiFileMappings)
          .set({
            status: "failed",
            lastErrorCode: missingStore ? "remote_vector_store_missing" : "hosted_upload_failed",
            ...(remoteNotFound && !missingStore
              ? {
                  attributes: {
                    ...localAttributes,
                    upload_reservation_key: `${reservationKey}:${randomUUID()}`,
                  },
                }
              : {}),
          })
          .where(
            and(
              eq(openaiFileMappings.tenantId, this.tenantId),
              eq(openaiFileMappings.id, reservation.id),
            ),
          );
        if (missingStore) {
          await transaction
            .update(openaiVectorStores)
            .set({ status: "error", lastErrorCode: "remote_vector_store_missing" })
            .where(
              and(
                eq(openaiVectorStores.tenantId, this.tenantId),
                eq(openaiVectorStores.id, vectorStore.id),
              ),
            );
          await transaction
            .update(openaiFileMappings)
            .set({
              status: "retiring",
              retiredAt: this.now(),
              lastErrorCode: "remote_vector_store_missing",
            })
            .where(
              and(
                eq(openaiFileMappings.tenantId, this.tenantId),
                eq(openaiFileMappings.vectorStoreId, vectorStore.id),
                isNull(openaiFileMappings.deletedAt),
              ),
            );
        }
      });
      throw error;
    }
    try {
      const persisted = await this.db
        .update(openaiFileMappings)
        .set({
          openaiFileId: hosted.openaiFileId,
          openaiVectorStoreFileId: hosted.vectorStoreFileId,
          status: "ready",
          readyAt: this.now(),
          retiredAt: null,
          deletedAt: null,
          lastErrorCode: null,
        })
        .where(
          and(
            eq(openaiFileMappings.tenantId, this.tenantId),
            eq(openaiFileMappings.id, reservation.id),
          ),
        )
        .returning({ id: openaiFileMappings.id });
      if (persisted.length !== 1) {
        throw new Error("The hosted-file upload reservation could not be finalized.");
      }
    } catch (persistenceError) {
      try {
        await this.ai.deleteHostedDocument(hosted.vectorStoreId, hosted.openaiFileId, signal);
        const nextReservationKey = `${reservationKey}:${randomUUID()}`;
        await this.db
          .update(openaiFileMappings)
          .set({
            openaiFileId: pendingRemoteId,
            openaiVectorStoreFileId: null,
            attributes: {
              ...localAttributes,
              upload_reservation_key: nextReservationKey,
            },
            status: "failed",
            lastErrorCode: "hosted_mapping_persistence_failed",
          })
          .where(
            and(
              eq(openaiFileMappings.tenantId, this.tenantId),
              eq(openaiFileMappings.id, reservation.id),
            ),
          );
      } catch (cleanupError) {
        await this.db
          .update(openaiFileMappings)
          .set({
            openaiFileId: hosted.openaiFileId,
            openaiVectorStoreFileId: hosted.vectorStoreFileId,
            status: "failed",
            lastErrorCode: "hosted_orphan_cleanup_pending",
          })
          .where(
            and(
              eq(openaiFileMappings.tenantId, this.tenantId),
              eq(openaiFileMappings.id, reservation.id),
            ),
          );
        throw new AggregateError(
          [persistenceError, cleanupError],
          "Hosted-file mapping persistence and compensating cleanup both failed.",
        );
      }
      throw persistenceError;
    }
    return {
      vectorStoreId: hosted.vectorStoreId,
      hostedFileId: hosted.openaiFileId,
      vectorStoreFileId: hosted.vectorStoreFileId,
      status: "completed",
    };
  }
}

function createSyncDropboxPort(
  dropbox: DropboxAdapter,
  signal: AbortSignal,
  includedFileIds?: ReadonlySet<string>,
): SyncDropboxPort {
  const filterEntries = (entries: DropboxEntry[]): DropboxEntry[] =>
    includedFileIds
      ? entries.filter(
          (entry) =>
            entry.kind === "deleted" || (entry.kind === "file" && includedFileIds.has(entry.id)),
        )
      : entries;
  return {
    listInitial: async (path) => {
      signal.throwIfAborted();
      const page = await dropbox.listFolderPage({ path, recursive: true, includeDeleted: true });
      signal.throwIfAborted();
      return {
        entries: filterEntries(page.entries).map(toDropboxDelta),
        cursor: page.cursor,
        hasMore: page.hasMore,
      };
    },
    listContinue: async (cursor) => {
      signal.throwIfAborted();
      try {
        const page = await dropbox.continueFolder(cursor);
        signal.throwIfAborted();
        return {
          entries: filterEntries(page.entries).map(toDropboxDelta),
          cursor: page.cursor,
          hasMore: page.hasMore,
        };
      } catch (error) {
        if (error instanceof DropboxAdapterError && error.code === "cursor_invalid") {
          throw new CursorInvalidatedError();
        }
        throw error;
      }
    },
  };
}

function toDropboxDelta(entry: DropboxEntry): DropboxDelta {
  if (entry.kind === "file") {
    return {
      tag: "file",
      fileId: entry.id,
      revision: entry.revision,
      path: entry.displayPath,
      contentHash: entry.contentHash ?? "",
      serverModified: entry.serverModified,
      bytes: entry.size,
    };
  }
  if (entry.kind === "folder")
    return { tag: "folder", folderId: entry.id, path: entry.displayPath };
  return { tag: "deleted", path: entry.displayPath };
}

function parsePhase7SynthesisConfiguration(configuration: Record<string, unknown>): {
  bindingSha256: string;
  readingPlanSha256: string;
  evidencePacketSha256: string;
  evidenceContentFingerprint: string;
  evidencePacket: ReturnType<typeof evidencePacketSchema.parse>;
} {
  const candidate = configuration.phase7;
  if (!candidate || typeof candidate !== "object") {
    throw new WorkerJobError(
      "phase7_configuration_missing",
      "The Corpus Artifact run has no frozen Phase-7 retrieval configuration.",
    );
  }
  const record = candidate as Record<string, unknown>;
  const sha = /^[a-f0-9]{64}$/u;
  const required = [
    "bindingSha256",
    "readingPlanSha256",
    "evidencePacketSha256",
    "evidenceContentFingerprint",
  ] as const;
  for (const key of required) {
    if (typeof record[key] !== "string" || !sha.test(record[key])) {
      throw new WorkerJobError(
        "phase7_configuration_invalid",
        `The frozen Phase-7 configuration has an invalid ${key}.`,
      );
    }
  }
  const evidencePacket = evidencePacketSchema.parse(record.evidencePacket);
  return {
    bindingSha256: record.bindingSha256 as string,
    readingPlanSha256: record.readingPlanSha256 as string,
    evidencePacketSha256: record.evidencePacketSha256 as string,
    evidenceContentFingerprint: record.evidenceContentFingerprint as string,
    evidencePacket,
  };
}

async function ensureOntologyDatabaseVersion(
  db: Database,
  ontology: RegexOntology,
): Promise<string> {
  const [existing] = await db
    .select({ id: regexDatabaseVersions.id })
    .from(regexDatabaseVersions)
    .where(eq(regexDatabaseVersions.databaseSha256, ONTOLOGY_DATABASE_SHA256))
    .limit(1);
  let databaseVersionId = existing?.id;
  if (!databaseVersionId) {
    const counts = ontology.database.counts;
    const [created] = await db
      .insert(regexDatabaseVersions)
      .values({
        schemaVersion: "2026-07-13",
        databaseSha256: ONTOLOGY_DATABASE_SHA256,
        termsSha256: TERMS_SHA256,
        guideSha256: GUIDE_SHA256,
        canonicalSystemName: ontology.canonicalSystemName,
        canonicalAcronym: ontology.canonicalAcronym,
        sourceFileCount: counts.source_files,
        curatedUniqueTermCount: counts.curated_unique_terms,
        aliasSurfaceFormCount: counts.alias_surface_forms,
        explicitlyDefinedTermCount: counts.explicitly_defined_terms,
        namedPhraseCount: counts.named_phrases_and_headings,
        highSpecificityTermCount: counts.high_specificity_terms,
        comprehensiveUniqueTermCount: counts.comprehensive_unique_terms,
        categoryCount: ontology.categories.length,
      })
      .onConflictDoNothing({ target: regexDatabaseVersions.databaseSha256 })
      .returning({ id: regexDatabaseVersions.id });
    databaseVersionId = created?.id;
    if (!databaseVersionId) {
      const [winner] = await db
        .select({ id: regexDatabaseVersions.id })
        .from(regexDatabaseVersions)
        .where(eq(regexDatabaseVersions.databaseSha256, ONTOLOGY_DATABASE_SHA256))
        .limit(1);
      databaseVersionId = winner?.id;
    }
  }
  if (!databaseVersionId) throw new Error("Ontology metadata could not be initialized.");
  for (const [ordinal, key] of ontology.categories.entries()) {
    const expression = ontology.database.regex_by_category[key];
    if (!expression) throw new Error(`Ontology category expression is unavailable: ${key}`);
    await db
      .insert(regexCategories)
      .values({
        regexDatabaseVersionId: databaseVersionId,
        key,
        displayName: displayOntologyCategory(key),
        ordinal,
        expression,
      })
      .onConflictDoUpdate({
        target: [regexCategories.regexDatabaseVersionId, regexCategories.key],
        set: { displayName: displayOntologyCategory(key), ordinal, expression },
      });
  }
  return databaseVersionId;
}

async function ensureCalibrationOverlayVersion(
  db: Database,
  ontology: RegexOntology,
  regexDatabaseVersionId: string,
): Promise<string> {
  const overlay = ontology.overlays.find(
    (candidate) =>
      candidate.overlay_id === FIELD_MODULATION_OVERLAY_ID &&
      candidate.overlay_version === FIELD_MODULATION_OVERLAY_VERSION,
  );
  if (
    !overlay ||
    !ontology.overlayChecksums.includes(FIELD_MODULATION_OVERLAY_SHA256) ||
    overlay.terms.length === 0
  ) {
    throw new Error("The enabled field-modulation calibration overlay is unavailable.");
  }
  const [created] = await db
    .insert(regexCalibrationOverlays)
    .values({
      regexDatabaseVersionId,
      overlayKey: overlay.overlay_id,
      schemaVersion: overlay.schema_version,
      version: overlay.overlay_version,
      overlaySha256: FIELD_MODULATION_OVERLAY_SHA256,
      origin: overlay.origin,
      provenanceNote: overlay.provenance_note,
      termCount: overlay.terms.length,
      enabledByDefault: overlay.default_enabled,
    })
    .onConflictDoNothing({
      target: [
        regexCalibrationOverlays.regexDatabaseVersionId,
        regexCalibrationOverlays.overlayKey,
        regexCalibrationOverlays.version,
      ],
    })
    .returning({
      id: regexCalibrationOverlays.id,
      schemaVersion: regexCalibrationOverlays.schemaVersion,
      overlaySha256: regexCalibrationOverlays.overlaySha256,
      origin: regexCalibrationOverlays.origin,
      provenanceNote: regexCalibrationOverlays.provenanceNote,
      termCount: regexCalibrationOverlays.termCount,
      enabledByDefault: regexCalibrationOverlays.enabledByDefault,
    });
  const persisted =
    created ??
    (
      await db
        .select({
          id: regexCalibrationOverlays.id,
          schemaVersion: regexCalibrationOverlays.schemaVersion,
          overlaySha256: regexCalibrationOverlays.overlaySha256,
          origin: regexCalibrationOverlays.origin,
          provenanceNote: regexCalibrationOverlays.provenanceNote,
          termCount: regexCalibrationOverlays.termCount,
          enabledByDefault: regexCalibrationOverlays.enabledByDefault,
        })
        .from(regexCalibrationOverlays)
        .where(
          and(
            eq(regexCalibrationOverlays.regexDatabaseVersionId, regexDatabaseVersionId),
            eq(regexCalibrationOverlays.overlayKey, overlay.overlay_id),
            eq(regexCalibrationOverlays.version, overlay.overlay_version),
          ),
        )
        .limit(1)
    )[0];
  if (!persisted) throw new Error("Calibration overlay metadata could not be initialized.");
  if (
    persisted.schemaVersion !== overlay.schema_version ||
    persisted.overlaySha256 !== FIELD_MODULATION_OVERLAY_SHA256 ||
    persisted.origin !== overlay.origin ||
    persisted.provenanceNote !== overlay.provenance_note ||
    persisted.termCount !== overlay.terms.length ||
    persisted.enabledByDefault !== overlay.default_enabled
  ) {
    throw new Error(
      "The persisted calibration overlay identity conflicts with the immutable repository artifact.",
    );
  }
  return persisted.id;
}

async function requireTerminologyComponentVersions(
  db: Database,
  ontology: RegexOntology,
  regexDatabaseVersionId: string,
): Promise<Map<string, string>> {
  const rows = await db
    .select({
      id: ontologyComponents.id,
      componentKey: ontologyComponents.componentKey,
      componentKind: ontologyComponents.componentKind,
      version: ontologyComponents.version,
      artifactSha256: ontologyComponents.artifactSha256,
      artifactBytes: ontologyComponents.artifactBytes,
      compositionOrder: ontologyComponents.compositionOrder,
      enabledByDefault: ontologyComponents.enabledByDefault,
    })
    .from(ontologyComponents)
    .where(eq(ontologyComponents.regexDatabaseVersionId, regexDatabaseVersionId));
  const byKey = new Map(rows.map((row) => [row.componentKey, row] as const));
  const ids = new Map<string, string>();
  for (const component of ontology.terminologyComponentIdentities) {
    const persisted = byKey.get(component.id);
    if (
      !persisted ||
      persisted.componentKind !== component.kind ||
      persisted.version !== component.version ||
      persisted.artifactSha256 !== component.checksum ||
      persisted.artifactBytes !== component.bytes ||
      persisted.compositionOrder !== component.compositionOrder ||
      !persisted.enabledByDefault
    ) {
      throw new Error(
        `Terminology component ${component.id}@${component.version} is not installed with its audited identity.`,
      );
    }
    ids.set(component.id, persisted.id);
  }
  return ids;
}

function terminologyRankingBoost(hit: OntologyMatch): number {
  if (!hit.overlayBoostEligible) return 0;
  switch (hit.matchRanking) {
    case "low":
    case "source_local":
      return 0.02;
    case "low_without_anchor":
      return hit.anchored ? 0.05 : 0;
    case "normal":
    default:
      return hit.ambiguous && !hit.anchored ? 0 : 0.14;
  }
}

function displayOntologyCategory(key: string): string {
  return key
    .split("_")
    .filter(Boolean)
    .map((part) => `${part[0]?.toLocaleUpperCase("en-US") ?? ""}${part.slice(1)}`)
    .join(" ");
}

export function renderSynthesisArtifact(input: {
  title: string;
  generatedAt: Date;
  sources: readonly FrozenSynthesisSource[];
  bodyMarkdown: string;
  limitations: readonly string[];
  citations: readonly Citation[];
}): string {
  const sourceIndex = input.sources
    .map((source) => `- ${source.displayPath} · Dropbox rev ${source.dropboxRevision}`)
    .join("\n");
  const limitations = input.limitations.map((limitation) => `- ${limitation}`).join("\n");
  return [
    `# ${input.title}`,
    `Generated: ${input.generatedAt.toISOString()}`,
    `Source scope: ${input.sources.length} frozen Dropbox revision${input.sources.length === 1 ? "" : "s"}.`,
    renderCitationMarkers(input.bodyMarkdown.trim(), input.citations),
    "## Limitations and unresolved material",
    limitations,
    "## Source index",
    sourceIndex,
    "",
  ].join("\n\n");
}

export function classifyWorkerError(error: unknown, signal?: AbortSignal): WorkerJobError {
  if (signal?.aborted || (error instanceof Error && error.name === "AbortError")) {
    return new WorkerJobError("cancelled", "The worker operation was cancelled.");
  }
  if (error instanceof WorkerJobError) return error;
  if (error instanceof DropboxAdapterError) {
    return new WorkerJobError(
      `dropbox_${error.code}`,
      safeDropboxMessage(error.code),
      error.retryAfterMs,
    );
  }
  if (error instanceof DocumentProcessingError) {
    return new WorkerJobError(error.code, safeIngestionMessage(error.code));
  }
  return new WorkerJobError(
    "worker_operation_failed",
    "The worker operation failed without exposing source or credential content.",
    retryAfterMsFromError(error),
  );
}

export class WorkerJobError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryAfterMs?: number,
  ) {
    super(message);
    this.name = "WorkerJobError";
  }
}

function safeDropboxMessage(code: string): string {
  switch (code) {
    case "authentication_required":
    case "revoked":
      return "The Dropbox connection must be authorized again.";
    case "rate_limited":
      return "Dropbox rate-limited the operation; the job can be retried.";
    case "cursor_invalid":
      return "The Dropbox cursor was invalidated and requires reconciliation.";
    case "payload_too_large":
      return "A Dropbox item exceeded the configured size policy.";
    case "stale_revision":
      return "The frozen Dropbox revision is no longer available.";
    default:
      return "The Dropbox operation failed.";
  }
}

function safeIngestionMessage(code: string): string {
  switch (code) {
    case "requires_ocr":
      return "The document has no extractable text and requires OCR.";
    case "encrypted_pdf":
      return "The encrypted PDF cannot be indexed.";
    case "unsupported_type":
      return "The document type is not supported for indexing.";
    case "empty_extraction":
      return "The document produced no indexable text.";
    case "file_too_large":
    case "limit_exceeded":
      return "The document exceeded the configured ingestion limits.";
    default:
      return "The document could not be indexed.";
  }
}

function countLines(value: string): number {
  return value.length === 0 ? 0 : value.split("\n").length;
}

export function chunksFromLocatorMap(
  markdown: string,
  locatorMap: Readonly<Record<string, NormalizedChunkLocator>>,
): DocumentChunk[] {
  const chunks = Object.entries(locatorMap)
    .map(([key, record]) => {
      const index = Number.parseInt(key, 10);
      if (
        !Number.isSafeInteger(index) ||
        index < 0 ||
        !Number.isSafeInteger(record.characterStart) ||
        !Number.isSafeInteger(record.characterEnd) ||
        record.characterStart < 0 ||
        record.characterEnd <= record.characterStart ||
        record.characterEnd > markdown.length
      ) {
        throw new Error("A normalized locator-map entry is outside its immutable document.");
      }
      const text = markdown.slice(record.characterStart, record.characterEnd);
      if (sha256(text) !== record.checksum) {
        throw new Error("A normalized chunk failed its checksum before overlay indexing.");
      }
      return {
        index,
        text,
        checksum: record.checksum,
        locator: record.locator,
        characterStart: record.characterStart,
        characterEnd: record.characterEnd,
      } satisfies DocumentChunk;
    })
    .sort((left, right) => left.index - right.index);
  if (chunks.length === 0) {
    throw new Error("A searchable normalized document has no chunks to index.");
  }
  return chunks;
}

function safeWorkerMessage(_error: unknown): string {
  return "Calibration overlay indexing failed without exposing corpus text.";
}

function isPendingRemoteId(value: string): boolean {
  return value.startsWith(PENDING_REMOTE_PREFIX);
}

function isRemoteNotFound(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "status" in error &&
    (error as { status?: unknown }).status === 404
  );
}

function cleanupMetrics(
  result: unknown,
  startedAt: Date,
  finishedAt: Date,
): {
  deletedFiles: number;
  durationMs: number;
  failures: number;
} & Record<string, number> {
  const record =
    typeof result === "object" && result !== null
      ? (result as Record<string, unknown>)
      : ({} as Record<string, unknown>);
  const metric = (key: string): number => {
    const value = record[key];
    return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : 0;
  };
  return {
    deletedFiles: metric("deletedFiles"),
    deletedVectorStores: metric("deletedVectorStores") + (record.deletedVectorStore ? 1 : 0),
    deletedNormalizedVersions: metric("deletedNormalizedVersions"),
    durationMs: Math.max(0, finishedAt.valueOf() - startedAt.valueOf()),
    failures: 0,
  };
}

function compactUsage(usage: {
  inputTokens?: number | undefined;
  outputTokens?: number | undefined;
  totalTokens?: number | undefined;
}): { inputTokens?: number; outputTokens?: number; totalTokens?: number } {
  return {
    ...(usage.inputTokens === undefined ? {} : { inputTokens: usage.inputTokens }),
    ...(usage.outputTokens === undefined ? {} : { outputTokens: usage.outputTokens }),
    ...(usage.totalTokens === undefined ? {} : { totalTokens: usage.totalTokens }),
  };
}

function toIngestionRecord<
  T extends Omit<IngestionRecord, "mimeType"> & { mimeType: string | null },
>(record: T): IngestionRecord {
  const { mimeType, ...base } = record;
  return mimeType === null ? base : { ...base, mimeType };
}
