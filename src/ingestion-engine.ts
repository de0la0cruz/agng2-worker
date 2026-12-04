import {
  chunkNormalizedDocument,
  normalizeDocument,
  parseDocument,
  type DocumentChunk,
  type NormalizedDocument,
  type SourceDocument,
} from "@agng/document-processing";
import type { OntologyMatch, RegexOntology } from "@agng/regex-ontology";
import { locatorSchema, type SourceLocator } from "@agng/shared";

const LOCATOR_MARKER_PATTERN = /^<!-- AGNG_LOCATOR (\{[^\r\n]*\}) -->\r?\n?/gmu;

interface LocatorMarker {
  start: number;
  end: number;
  locator: SourceLocator;
}

interface ProjectedMatch {
  characterStart: number;
  characterEnd: number;
  locator: SourceLocator;
}

/**
 * A marker-free view used only for ontology matching. Character coordinates can
 * be projected back to the immutable normalized Markdown, while source
 * coordinates come exclusively from the trusted normalizer markers.
 */
export interface MarkerAwareSearchView {
  text: string;
  projectMatch(start: number, end: number): ProjectedMatch;
}

/**
 * Indexes trusted application locator markers once per normalized document.
 * Document-authored lookalikes are neutralized by normalizer v2 and therefore
 * cannot match this exact line-oriented syntax.
 */
export function createMarkerAwareSearchProjector(
  normalizedMarkdown: string,
): (chunk: DocumentChunk) => MarkerAwareSearchView {
  const markers = collectLocatorMarkers(normalizedMarkdown);
  return (chunk) => buildMarkerAwareSearchView(normalizedMarkdown, chunk, markers);
}

export interface IngestionRevision {
  tenantId: string;
  corpusRootId: string;
  documentId: string;
  dropboxFileId: string;
  dropboxRevision: string;
  path: string;
  mimeType?: string;
}

export interface HostedMapping {
  vectorStoreId: string;
  hostedFileId: string;
  vectorStoreFileId: string;
  status: "completed";
}

export interface IngestionRepository {
  reserveRevision(
    revision: IngestionRevision,
  ): Promise<{ versionId: string; alreadyActive: boolean }>;
  saveNormalized(
    versionId: string,
    normalized: NormalizedDocument,
    chunks: ReturnType<typeof chunkNormalizedDocument>,
  ): Promise<void>;
  replaceRegexHits(versionId: string, hits: readonly OntologyMatch[]): Promise<void>;
  activateVersion(versionId: string, mapping: HostedMapping): Promise<{ retired?: HostedMapping }>;
  recordFailure(versionId: string, code: string, message: string): Promise<void>;
}

export interface IngestionDropboxPort {
  download(input: IngestionRevision, signal?: AbortSignal): Promise<Uint8Array>;
}

export interface IngestionVectorPort {
  uploadNormalized(
    input: {
      tenantId: string;
      corpusRootId: string;
      documentId: string;
      dropboxRevision: string;
      extension: string;
      ingestionVersion: string;
      markdown: string;
    },
    signal?: AbortSignal,
  ): Promise<HostedMapping>;
}

export interface IngestionProgress {
  stage: "reserved" | "downloaded" | "parsed" | "regex_indexed" | "uploaded" | "activated";
  percent: number;
  metrics?: Record<string, number>;
}

export class IngestionEngine {
  constructor(
    private readonly repository: IngestionRepository,
    private readonly dropbox: IngestionDropboxPort,
    private readonly vectors: IngestionVectorPort,
    private readonly ontology: RegexOntology,
  ) {}

  async ingest(
    revision: IngestionRevision,
    options: {
      signal?: AbortSignal;
      onProgress?: (progress: IngestionProgress) => Promise<void> | void;
    } = {},
  ): Promise<{ versionId: string; mapping?: HostedMapping; skipped: boolean }> {
    const reservation = await this.repository.reserveRevision(revision);
    await options.onProgress?.({ stage: "reserved", percent: 5 });
    if (reservation.alreadyActive) {
      return { versionId: reservation.versionId, skipped: true };
    }

    try {
      options.signal?.throwIfAborted();
      const bytes = await this.dropbox.download(revision, options.signal);
      await options.onProgress?.({
        stage: "downloaded",
        percent: 20,
        metrics: { downloadedBytes: bytes.byteLength },
      });
      const source: SourceDocument = {
        documentId: revision.documentId,
        dropboxFileId: revision.dropboxFileId,
        dropboxRevision: revision.dropboxRevision,
        path: revision.path,
        bytes,
        ...(revision.mimeType === undefined ? {} : { mimeType: revision.mimeType }),
      };
      const parsed = await parseDocument(source);
      const normalized = normalizeDocument(source, parsed);
      const chunks = chunkNormalizedDocument(normalized);
      await this.repository.saveNormalized(reservation.versionId, normalized, chunks);
      await options.onProgress?.({
        stage: "parsed",
        percent: 45,
        metrics: {
          parsedCharacters: parsed.extractedCharacters,
          chunks: chunks.length,
        },
      });
      options.signal?.throwIfAborted();
      const projectSearchView = createMarkerAwareSearchProjector(normalized.markdown);
      const hits = chunks.flatMap((chunk) => {
        const searchView = projectSearchView(chunk);
        const scopeHits = this.ontology.scopes.flatMap((scope) =>
          this.ontology.match(searchView.text, {
            documentId: revision.documentId,
            revisionId: revision.dropboxRevision,
            scope,
            contextCharacters: 1_000,
          }),
        );
        const categoryHits = this.ontology.categories.flatMap((category) =>
          this.ontology
            .match(searchView.text, {
              documentId: revision.documentId,
              revisionId: revision.dropboxRevision,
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
            normalizedContext: normalized.markdown.slice(rawContextStart, rawContextEnd),
            contextCharacterStart: rawContextStart,
            contextCharacterEnd: rawContextEnd,
          };
        });
      });
      await this.repository.replaceRegexHits(reservation.versionId, hits);
      await options.onProgress?.({
        stage: "regex_indexed",
        percent: 65,
        metrics: { regexHits: hits.length },
      });
      options.signal?.throwIfAborted();
      const extension = revision.path
        .slice(revision.path.lastIndexOf("."))
        .toLocaleLowerCase("en-US");
      const mapping = await this.vectors.uploadNormalized(
        {
          tenantId: revision.tenantId,
          corpusRootId: revision.corpusRootId,
          documentId: revision.documentId,
          dropboxRevision: revision.dropboxRevision,
          extension,
          ingestionVersion: normalized.ingestionVersion,
          markdown: normalized.markdown,
        },
        options.signal,
      );
      if (mapping.status !== "completed")
        throw new Error("Hosted file did not reach completed state.");
      await options.onProgress?.({ stage: "uploaded", percent: 90 });
      await this.repository.activateVersion(reservation.versionId, mapping);
      await options.onProgress?.({ stage: "activated", percent: 100 });
      return { versionId: reservation.versionId, mapping, skipped: false };
    } catch (error) {
      const code =
        error instanceof Error && "code" in error ? String(error.code) : "ingestion_failed";
      await this.repository.recordFailure(
        reservation.versionId,
        code,
        error instanceof Error ? error.message : "Ingestion failed.",
      );
      throw error;
    }
  }
}

function collectLocatorMarkers(markdown: string): LocatorMarker[] {
  const markers: LocatorMarker[] = [];
  const markerPattern = new RegExp(LOCATOR_MARKER_PATTERN.source, LOCATOR_MARKER_PATTERN.flags);
  let match: RegExpExecArray | null;
  while ((match = markerPattern.exec(markdown)) !== null) {
    const encodedLocator = match[1];
    if (!encodedLocator) throw new Error("Normalized locator marker omitted its payload.");
    let decoded: unknown;
    try {
      decoded = JSON.parse(encodedLocator);
    } catch {
      throw new Error("Normalized locator marker contained invalid JSON.");
    }
    const parsed = locatorSchema.safeParse(decoded);
    if (!parsed.success) {
      throw new Error("Normalized locator marker contained an invalid source locator.");
    }
    markers.push({
      start: match.index,
      end: match.index + match[0].length,
      locator: parsed.data,
    });
  }
  return markers;
}

function buildMarkerAwareSearchView(
  markdown: string,
  chunk: DocumentChunk,
  markers: readonly LocatorMarker[],
): MarkerAwareSearchView {
  if (
    chunk.characterStart < 0 ||
    chunk.characterEnd < chunk.characterStart ||
    chunk.characterEnd > markdown.length
  ) {
    throw new RangeError("Normalized chunk coordinates fall outside the Markdown body.");
  }

  const characters: string[] = [];
  const sourceOffsets: number[] = [];
  const sourceLocators: SourceLocator[] = [];
  let activeLocator = markerAtOrBefore(markers, chunk.characterStart)?.locator ?? chunk.locator;
  let cursor = chunk.characterStart;
  let markerIndex = firstMarkerEndingAfter(markers, chunk.characterStart);

  const appendRange = (start: number, end: number): void => {
    for (let offset = start; offset < end; offset += 1) {
      characters.push(markdown[offset] ?? "");
      sourceOffsets.push(offset);
      sourceLocators.push(activeLocator);
    }
  };

  while (markerIndex < markers.length) {
    const marker = markers[markerIndex];
    if (!marker || marker.start >= chunk.characterEnd) break;
    if (cursor < marker.start) appendRange(cursor, Math.min(marker.start, chunk.characterEnd));
    activeLocator = marker.locator;
    cursor = Math.max(cursor, Math.min(marker.end, chunk.characterEnd));
    markerIndex += 1;
  }
  if (cursor < chunk.characterEnd) appendRange(cursor, chunk.characterEnd);

  return {
    text: characters.join(""),
    projectMatch(start: number, end: number): ProjectedMatch {
      if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || end <= start) {
        throw new RangeError("Ontology match coordinates must describe a non-empty range.");
      }
      const firstOffset = sourceOffsets[start];
      const lastOffset = sourceOffsets[end - 1];
      const firstLocator = sourceLocators[start];
      const lastLocator = sourceLocators[end - 1];
      if (
        firstOffset === undefined ||
        lastOffset === undefined ||
        firstLocator === undefined ||
        lastLocator === undefined
      ) {
        throw new RangeError("Ontology match coordinates fall outside the searchable chunk.");
      }
      return {
        characterStart: firstOffset,
        characterEnd: lastOffset + 1,
        locator: mergeMatchLocators(firstLocator, lastLocator, chunk.locator),
      };
    },
  };
}

function markerAtOrBefore(
  markers: readonly LocatorMarker[],
  offset: number,
): LocatorMarker | undefined {
  let low = 0;
  let high = markers.length - 1;
  while (low <= high) {
    const middle = Math.floor((low + high) / 2);
    const markerOffset = markers[middle]?.start ?? Number.POSITIVE_INFINITY;
    if (markerOffset <= offset) low = middle + 1;
    else high = middle - 1;
  }
  return high < 0 ? undefined : markers[high];
}

function firstMarkerEndingAfter(markers: readonly LocatorMarker[], offset: number): number {
  let low = 0;
  let high = markers.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    const markerEnd = markers[middle]?.end ?? Number.POSITIVE_INFINITY;
    if (markerEnd <= offset) low = middle + 1;
    else high = middle;
  }
  return low;
}

function mergeMatchLocators(
  first: SourceLocator,
  last: SourceLocator,
  chunk: SourceLocator,
): SourceLocator {
  const samePage = first.page !== undefined && first.page === last.page;
  const sameHeading = first.heading !== undefined && first.heading === last.heading;
  const sameParagraph = first.paragraph !== undefined && first.paragraph === last.paragraph;
  return locatorSchema.parse({
    ...(samePage ? { page: first.page } : {}),
    ...(sameHeading ? { heading: first.heading } : {}),
    ...(sameParagraph ? { paragraph: first.paragraph } : {}),
    ...(first.lineStart === undefined ? {} : { lineStart: first.lineStart }),
    ...(last.lineEnd === undefined ? {} : { lineEnd: last.lineEnd }),
    ...(chunk.chunk === undefined ? {} : { chunk: chunk.chunk }),
  });
}
