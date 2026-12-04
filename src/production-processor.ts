import { createAiAdapter } from "@agng/ai";
import { createDatabase } from "@agng/db";
import { decodeTokenEncryptionKey } from "@agng/dropbox";
import { loadOntologyDatabase, RegexOntology } from "@agng/regex-ontology";
import {
  corpusJobSchema,
  parseServerEnv,
  type CleanupJob,
  type CloudMemberJob,
  type CorpusJob,
  type IngestJob,
  type SyncJob,
  type SynthesisJob,
} from "@agng/shared";

import { DatabaseProductionRuntime } from "./production-runtime.js";

export interface ProductionRuntime {
  synchronize(job: SyncJob, signal: AbortSignal): Promise<unknown>;
  ingest(job: IngestJob, signal: AbortSignal): Promise<unknown>;
  synthesize(job: SynthesisJob, signal: AbortSignal): Promise<unknown>;
  cleanup(job: CleanupJob, signal: AbortSignal): Promise<unknown>;
  processCloudMember(job: CloudMemberJob, signal: AbortSignal): Promise<unknown>;
  close(): Promise<void>;
}

export type ProductionRuntimeFactory = (
  job: CorpusJob,
  signal: AbortSignal,
) => Promise<ProductionRuntime>;

export function createProductionJobProcessor(factory: ProductionRuntimeFactory) {
  return async (input: CorpusJob, signal: AbortSignal): Promise<unknown> => {
    const job = corpusJobSchema.parse(input);
    signal.throwIfAborted();
    const runtime = await factory(job, signal);
    try {
      signal.throwIfAborted();
      switch (job.kind) {
        case "sync_corpus":
          return await runtime.synchronize(job, signal);
        case "ingest_revision":
          return await runtime.ingest(job, signal);
        case "synthesize":
          return await runtime.synthesize(job, signal);
        case "cleanup_hosted_data":
          return await runtime.cleanup(job, signal);
        case "process_cloud_member_job":
          return await runtime.processCloudMember(job, signal);
      }
    } finally {
      await runtime.close();
    }
  };
}

export const productionJobProcessor = createProductionJobProcessor(createProductionRuntime);

/**
 * The cloud-member authorization row becomes `started` before the provider boundary. Its retry
 * must therefore happen at the durable job lifecycle, never inside one OpenAI operation. Ordinary
 * owner jobs retain the adapter's existing bounded retry policy.
 */
export function providerRetryAttemptsForJob(job: CorpusJob): number | undefined {
  return job.kind === "process_cloud_member_job" ? 1 : undefined;
}

async function createProductionRuntime(
  job: CorpusJob,
  signal: AbortSignal,
): Promise<ProductionRuntime> {
  signal.throwIfAborted();
  const env = parseServerEnv(process.env);
  if (env.MOCK_EXTERNAL_SERVICES) {
    throw new Error("The production processor cannot run with mock external services enabled.");
  }

  const databaseUrl = required(env.DATABASE_URL, "DATABASE_URL");
  const handle = createDatabase(databaseUrl, {
    applicationName: "agng-production-worker",
    maxConnections: 2,
  });
  try {
    const ai = createAiAdapter({
      mockExternalServices: false,
      apiKey: required(env.OPENAI_API_KEY, "OPENAI_API_KEY"),
      model: env.OPENAI_MODEL,
      ...(providerRetryAttemptsForJob(job) === undefined
        ? {}
        : { retryAttempts: providerRetryAttemptsForJob(job) }),
    });
    const tokenKey = decodeTokenEncryptionKey(
      required(env.TOKEN_ENCRYPTION_KEY, "TOKEN_ENCRYPTION_KEY"),
    );
    const ontology = new RegexOntology(loadOntologyDatabase());
    return new DatabaseProductionRuntime({
      database: handle.db,
      closeDatabase: handle.close,
      ai,
      ontology,
      providerModel: env.OPENAI_MODEL,
      tokenKey,
      dropbox: {
        appKey: required(env.DROPBOX_APP_KEY, "DROPBOX_APP_KEY"),
        appSecret: required(env.DROPBOX_APP_SECRET, "DROPBOX_APP_SECRET"),
        redirectUri: required(env.DROPBOX_REDIRECT_URI, "DROPBOX_REDIRECT_URI"),
      },
    });
  } catch (error) {
    await handle.close();
    throw error;
  }
}

function required(value: string | undefined, name: string): string {
  if (!value) throw new Error(`${name} is required for the production worker.`);
  return value;
}
