import { mkdir, open, readFile, rename, rm } from "node:fs/promises";
import { dirname, relative, resolve, sep } from "node:path";
import { randomUUID } from "node:crypto";

import { sha256 } from "@agng/shared";

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu;
const SHA256 = /^[a-f0-9]{64}$/u;

export interface NormalizedStorageWrite {
  tenantId: string;
  documentVersionId: string;
  checksum: string;
  markdown: string;
}

export interface NormalizedStorageRead {
  tenantId: string;
  documentVersionId: string;
  checksum: string;
  storageLocator: string;
}

/**
 * A deliberately narrow, atomic normalized-body store. PostgreSQL retains this
 * opaque locator and all integrity metadata; corpus text never enters logs.
 */
export class LocalNormalizedStorage {
  readonly #root: string;

  constructor(root = process.env.NORMALIZED_STORAGE_DIR ?? resolve("data", "normalized")) {
    this.#root = resolve(root);
  }

  async write(input: NormalizedStorageWrite): Promise<string> {
    requireUuid(input.tenantId, "tenant ID");
    requireUuid(input.documentVersionId, "document version ID");
    if (!SHA256.test(input.checksum) || sha256(input.markdown) !== input.checksum) {
      throw new Error("Normalized content checksum validation failed.");
    }

    const relativePath = `${input.tenantId}/${input.documentVersionId}/${input.checksum}.md`;
    const target = this.#contained(relativePath);
    await mkdir(dirname(target), { recursive: true, mode: 0o700 });

    try {
      const existing = await readFile(target, "utf8");
      if (sha256(existing) !== input.checksum) {
        throw new Error("Existing normalized content failed its integrity check.");
      }
      return `local-normalized:v1/${relativePath}`;
    } catch (error) {
      if (!(error instanceof Error) || !("code" in error) || error.code !== "ENOENT") throw error;
    }

    const temporary = this.#contained(`${relativePath}.tmp-${randomUUID()}`);
    try {
      const handle = await open(temporary, "wx", 0o600);
      try {
        await handle.writeFile(input.markdown, "utf8");
        await handle.sync();
      } finally {
        await handle.close();
      }
      await rename(temporary, target);
    } finally {
      await rm(temporary, { force: true }).catch(() => undefined);
    }
    return `local-normalized:v1/${relativePath}`;
  }

  async read(input: NormalizedStorageRead): Promise<string> {
    requireUuid(input.tenantId, "tenant ID");
    requireUuid(input.documentVersionId, "document version ID");
    if (!SHA256.test(input.checksum)) throw new Error("Normalized checksum is invalid.");
    const relativePath =
      input.tenantId + "/" + input.documentVersionId + "/" + input.checksum + ".md";
    const expectedLocator = "local-normalized:v1/" + relativePath;
    if (input.storageLocator !== expectedLocator) {
      throw new Error("Normalized storage locator is outside the authorized revision boundary.");
    }
    const markdown = await readFile(this.#contained(relativePath), "utf8");
    if (sha256(markdown) !== input.checksum) {
      throw new Error("Normalized content failed its integrity check.");
    }
    return markdown;
  }

  async deleteDocumentVersions(
    tenantId: string,
    documentVersionIds: readonly string[],
  ): Promise<void> {
    requireUuid(tenantId, "tenant ID");
    for (const versionId of new Set(documentVersionIds)) {
      requireUuid(versionId, "document version ID");
      await rm(this.#contained(`${tenantId}/${versionId}`), { recursive: true, force: true });
    }
  }

  #contained(relativePath: string): string {
    const target = resolve(this.#root, relativePath);
    const traversal = relative(this.#root, target);
    if (traversal.startsWith(`..${sep}`) || traversal === ".." || traversal.startsWith(sep)) {
      throw new Error("Normalized storage locator escaped its configured root.");
    }
    return target;
  }
}

function requireUuid(value: string, label: string): void {
  if (!UUID.test(value)) throw new TypeError(`${label} must be a UUID.`);
}
