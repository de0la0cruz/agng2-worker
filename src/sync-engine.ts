export type DropboxDelta =
  | {
      tag: "file";
      fileId: string;
      revision: string;
      path: string;
      contentHash: string;
      serverModified: string;
      bytes: number;
    }
  | { tag: "folder"; folderId: string; path: string }
  | { tag: "deleted"; path: string };

export interface SyncPage {
  entries: DropboxDelta[];
  cursor: string;
  hasMore: boolean;
}

export interface SyncDropboxPort {
  listInitial(path: string): Promise<SyncPage>;
  listContinue(cursor: string): Promise<SyncPage>;
}

export interface SyncRepository {
  getCursor(tenantId: string, corpusRootId: string): Promise<string | null>;
  applyPage(
    tenantId: string,
    corpusRootId: string,
    entries: readonly DropboxDelta[],
    cursor: string,
  ): Promise<{ ingestionRevisions: string[]; deletedDocuments: string[] }>;
  reconcileSnapshot(
    tenantId: string,
    corpusRootId: string,
    seenFileIds: readonly string[],
  ): Promise<{ deletedDocuments: string[] }>;
  invalidateCursor(tenantId: string, corpusRootId: string): Promise<void>;
}

export class CursorInvalidatedError extends Error {
  constructor() {
    super("Dropbox cursor was invalidated.");
    this.name = "CursorInvalidatedError";
  }
}

export class SyncEngine {
  constructor(
    private readonly repository: SyncRepository,
    private readonly dropbox: SyncDropboxPort,
  ) {}

  async synchronize(input: {
    tenantId: string;
    corpusRootId: string;
    sourcePath: string;
    forceFull?: boolean;
    onPage?: (metrics: { listed: number; pages: number }) => Promise<void> | void;
  }): Promise<{
    listed: number;
    pages: number;
    ingestionRevisions: string[];
    deletedDocuments: string[];
  }> {
    let cursor = input.forceFull
      ? null
      : await this.repository.getCursor(input.tenantId, input.corpusRootId);
    let listed = 0;
    let pages = 0;
    const ingestionRevisions: string[] = [];
    const deletedDocuments: string[] = [];
    const snapshotFileIds = input.forceFull ? new Set<string>() : undefined;

    try {
      let page = cursor
        ? await this.dropbox.listContinue(cursor)
        : await this.dropbox.listInitial(input.sourcePath);
      for (;;) {
        pages += 1;
        listed += page.entries.length;
        const applied = await this.repository.applyPage(
          input.tenantId,
          input.corpusRootId,
          page.entries,
          page.cursor,
        );
        ingestionRevisions.push(...applied.ingestionRevisions);
        deletedDocuments.push(...applied.deletedDocuments);
        if (snapshotFileIds) {
          for (const entry of page.entries) {
            if (entry.tag === "file") snapshotFileIds.add(entry.fileId);
          }
        }
        await input.onPage?.({ listed, pages });
        cursor = page.cursor;
        if (!page.hasMore) break;
        page = await this.dropbox.listContinue(cursor);
      }
      if (snapshotFileIds) {
        const reconciled = await this.repository.reconcileSnapshot(
          input.tenantId,
          input.corpusRootId,
          [...snapshotFileIds],
        );
        deletedDocuments.push(...reconciled.deletedDocuments);
      }
      return {
        listed,
        pages,
        ingestionRevisions: [...new Set(ingestionRevisions)],
        deletedDocuments: [...new Set(deletedDocuments)],
      };
    } catch (error) {
      if (error instanceof CursorInvalidatedError && !input.forceFull) {
        await this.repository.invalidateCursor(input.tenantId, input.corpusRootId);
        return this.synchronize({ ...input, forceFull: true });
      }
      throw error;
    }
  }
}
