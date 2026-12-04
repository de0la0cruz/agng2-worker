import { resolve } from "node:path";

import { loadCorpus17ReadingProtocol } from "@agng/ai";
import {
  AGNG_APPLICATION_BUILD_ID,
  CORPUS_WORKER_HEARTBEAT_KEY,
  CORPUS_WORKER_HEARTBEAT_TTL_MS,
  corpusWorkerIdentity,
  createLogger,
  parseServerEnv,
  sha256,
  type CorpusJob,
} from "@agng/shared";

import { createCorpusWorker } from "./queue.js";

const env = parseServerEnv(process.env);
const logger = createLogger(env.LOG_LEVEL).child({ service: "agng-worker" });

if (env.MOCK_EXTERNAL_SERVICES) {
  logger.info(
    { mode: "mock" },
    "Worker ready; mock web flows execute deterministic in-process jobs.",
  );
} else {
  if (!env.REDIS_URL) throw new Error("REDIS_URL is required for the production worker.");
  const readingProtocol = loadCorpus17ReadingProtocol();
  const normalizedStoragePathSha256 = sha256(
    resolve(env.NORMALIZED_STORAGE_DIR ?? resolve("data", "normalized")),
  );
  const workerName = corpusWorkerIdentity({
    readingProtocolSha256: readingProtocol.checksum,
    normalizedStoragePathSha256,
  });
  const worker = createCorpusWorker(env.REDIS_URL, processProductionJob, workerName);
  const writeHeartbeat = async (): Promise<void> => {
    const client = await worker.client;
    await client.set(
      CORPUS_WORKER_HEARTBEAT_KEY,
      JSON.stringify({
        applicationBuildId: AGNG_APPLICATION_BUILD_ID,
        readingProtocolSha256: readingProtocol.checksum,
        normalizedStoragePathSha256,
        workerIdentity: workerName,
        cloudMemberProcessingVersion: "agng-cloud-member-processing-v1",
        heartbeatAt: new Date().toISOString(),
      }),
      { PX: CORPUS_WORKER_HEARTBEAT_TTL_MS },
    );
  };
  const scheduleHeartbeat = (): void => {
    void writeHeartbeat().catch((error: unknown) =>
      logger.error(
        { errorName: error instanceof Error ? error.name : "UnknownError" },
        "Worker runtime heartbeat failed.",
      ),
    );
  };
  scheduleHeartbeat();
  const heartbeatInterval = setInterval(
    scheduleHeartbeat,
    Math.floor(CORPUS_WORKER_HEARTBEAT_TTL_MS / 3),
  );
  logger.info(
    {
      applicationBuildId: AGNG_APPLICATION_BUILD_ID,
      readingProtocolSha256: readingProtocol.checksum,
      normalizedStoragePathSha256,
      workerName,
    },
    "Worker runtime identity registered.",
  );
  worker.on("completed", (job) => logger.info({ jobId: job.id, kind: job.name }, "Job completed."));
  worker.on("failed", (job, error) =>
    logger.error({ jobId: job?.id, kind: job?.name, errorName: error.name }, "Job failed."),
  );
  const shutdown = async (): Promise<void> => {
    logger.info("Worker shutdown requested.");
    clearInterval(heartbeatInterval);
    const client = await worker.client;
    const currentHeartbeat = await client.get(CORPUS_WORKER_HEARTBEAT_KEY);
    if (currentHeartbeat) {
      try {
        const parsed = JSON.parse(currentHeartbeat) as Record<string, unknown>;
        if (parsed.workerIdentity === workerName) {
          await client.del(CORPUS_WORKER_HEARTBEAT_KEY);
        }
      } catch {
        // A malformed heartbeat is left to expire; never delete another worker's lease blindly.
      }
    }
    await worker.close();
    process.exitCode = 0;
  };
  process.once("SIGINT", () => void shutdown());
  process.once("SIGTERM", () => void shutdown());
}

async function processProductionJob(job: CorpusJob, signal: AbortSignal): Promise<unknown> {
  signal.throwIfAborted();
  // The concrete service factory is imported lazily so mock startup never initializes secrets or clients.
  const { productionJobProcessor } = await import("./production-processor.js");
  return productionJobProcessor(job, signal);
}
