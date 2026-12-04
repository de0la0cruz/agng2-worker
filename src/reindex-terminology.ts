import { createDatabase, databaseUrlFromEnvironment } from "@agng/db";
import { loadOntologyDatabase, RegexOntology } from "@agng/regex-ontology";

import { reindexActiveTerminology } from "./production-runtime.js";

const handle = createDatabase(databaseUrlFromEnvironment(), {
  applicationName: "agng-terminology-reindex",
  maxConnections: 1,
});
try {
  const ontology = new RegexOntology(loadOntologyDatabase());
  const result = await reindexActiveTerminology(handle.db, ontology);
  process.stdout.write(
    `Reindexed ${result.revisions} already-active local revisions with ${result.hits} lexical hits. No provider synchronization or upload was performed.\n`,
  );
} finally {
  await handle.close();
}
