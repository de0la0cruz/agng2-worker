import { describe, expect, it } from "vitest";

import { identifyDisplacedDocumentIds } from "../src/production-runtime";

describe("production sync path identity replacement", () => {
  it("tombstones an active Dropbox identity when a different file reuses its path", () => {
    expect(
      identifyDisplacedDocumentIds(
        [
          {
            tag: "file",
            fileId: "id:new",
            revision: "rev-new",
            path: "/Corpus/Input/Canary.txt",
            contentHash: "a".repeat(64),
            serverModified: "2026-07-15T00:00:00.000Z",
            bytes: 12,
          },
        ],
        [
          { id: "doc-old", fileId: "id:old", path: "/corpus/input/canary.txt" },
          { id: "doc-new", fileId: "id:new", path: "/corpus/input/canary.txt" },
          { id: "doc-other", fileId: "id:other", path: "/corpus/input/other.txt" },
        ],
      ),
    ).toEqual(["doc-old"]);
  });
});
