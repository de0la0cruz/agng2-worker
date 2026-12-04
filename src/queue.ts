import { Queue, UnrecoverableError, Worker, type JobsOptions } from "bullmq";

import {
  calculateRetryDelayMs,
  CORPUS_JOB_BACKOFF,
  CORPUS_JOB_BACKOFF_TYPE,
  QUEUE_NAMES,
  corpusJobSchema,
  retryAfterMsFromError,
  type CorpusJob,
} from "@agng/shared";

export const DEFAULT_JOB_OPTIONS: JobsOptions = {
  attempts: 5,
  backoff: CORPUS_JOB_BACKOFF,
  removeOnComplete: { age: 7 * 24 * 60 * 60, count: 5_000 },
  removeOnFail: false,
};

type CorpusQueue = Queue<CorpusJob, unknown, CorpusJob["kind"]>;
type CorpusWorker = Worker<CorpusJob, unknown, CorpusJob["kind"]>;
const rootSerializationTails = new Map<string, Promise<void>>();
const RETRYABLE_ERROR_CODES = new Set([
  "worker_operation_failed",
  "ingestion_failed",
  "rate_limited",
  "transient",
  "network",
  "unknown",
  "cursor_invalid",
  "dropbox_rate_limited",
  "dropbox_transient",
  "dropbox_network",
  "dropbox_unknown",
  "dropbox_cursor_invalid",
  "cloud_provider_progress_pending",
  "cloud_provider_authorization_pending",
]);
const TERMINAL_ERROR_CODES = new Set([
  "cancelled",
  "sync_run_missing",
  "corpus_root_unavailable",
  "connection_mismatch",
  "dropbox_connection_unavailable",
  "frozen_revision_mismatch",
  "revision_unavailable",
  "retrieval_manifest_missing",
  "insufficient_evidence",
  "source_boundary_violation",
  "stale_source_set",
  "duplicate_source",
  "cleanup_target_missing",
  "cleanup_target_incomplete",
  "cleanup_target_unowned",
  "cleanup_connection_not_revoked",
  "tenant_mismatch",
  "requires_ocr",
  "encrypted_pdf",
  "unsupported_type",
  "empty_extraction",
  "file_too_large",
  "limit_exceeded",
  "payload_too_large",
  "authentication_required",
  "revoked",
  "invalid_path",
  "output_escape",
  "read_only",
  "not_found",
  "path_conflict",
  "stale_revision",
  "cloud_member_mapping_mismatch",
  "cloud_source_scope_not_activated",
  "cloud_member_evidence_unavailable",
  "cloud_provider_execution_uncertain",
  "cloud_canonical_result_missing",
  "cloud_provider_authorization_unavailable",
  "cloud_provider_authorization_incomplete",
  "cloud_provider_model_mismatch",
  "cloud_provider_operation_model_mismatch",
  "cloud_provider_operation_usage_invalid",
  "cloud_provider_response_invalid",
  "cloud_provider_token_ceiling_exceeded",
  "cloud_provider_cost_ceiling_exceeded",
  "cloud_provider_usage_missing",
  "cloud_provider_model_policy_incomplete",
  "cloud_ingress_identity_mismatch",
  "cloud_ingress_scope_mismatch",
  "cloud_regex_index_limit_exceeded",
  "cloud_member_quota_unavailable",
  "cloud_member_quota_integrity_failed",
  "cloud_provider_result_quota_exceeded",
  "cloud_provider_allowance_unavailable",
  "cloud_provider_authorization_stale",
  "cloud_provider_result_exists",
  "cloud_provider_sequence_violation",
  "cloud_result_commit_authorization_failed",
  "cloud_delivery_device_unavailable",
]);

export function createCorpusQueue(redisUrl: string): CorpusQueue {
  const connection = createRedisConnection(redisUrl, 1);
  return new Queue<CorpusJob, unknown, CorpusJob["kind"]>(QUEUE_NAMES.corpus, {
    connection,
    defaultJobOptions: DEFAULT_JOB_OPTIONS,
  });
}

export async function enqueueCorpusJob(queue: CorpusQueue, input: CorpusJob): Promise<string> {
  const job = corpusJobSchema.parse(input);
  const created = await queue.add(job.kind, job, { jobId: job.idempotencyKey });
  if (!created.id) throw new Error("Queue did not return a job identifier.");
  return created.id;
}

export function createCorpusWorker(
  redisUrl: string,
  process: (job: CorpusJob, signal: AbortSignal) => Promise<unknown>,
  workerName?: string,
): CorpusWorker {
  const connection = createRedisConnection(redisUrl, null);
  return new Worker<CorpusJob, unknown, CorpusJob["kind"]>(
    QUEUE_NAMES.corpus,
    async (job) => {
      const data = corpusJobSchema.parse(job.data);
      const controller = new AbortController();
      const cancellationPoll = setInterval(() => {
        void job
          .isActive()
          .then((active) => {
            if (!active && !controller.signal.aborted) {
              controller.abort(new Error("Job cancelled."));
            }
          })
          .catch(() => undefined);
      }, 1_000);
      try {
        return await runWithCorpusRootSerialization(data, async () => {
          try {
            return await process(data, controller.signal);
          } catch (error) {
            if (controller.signal.aborted || !isRetryableWorkerError(error)) {
              throw new UnrecoverableError(safeQueueErrorMessage(error));
            }
            throw error;
          }
        });
      } finally {
        clearInterval(cancellationPoll);
      }
    },
    {
      connection,
      ...(workerName ? { name: workerName } : {}),
      concurrency: 4,
      lockDuration: 120_000,
      settings: {
        backoffStrategy: (attemptsMade, type, error) => {
          if (type !== CORPUS_JOB_BACKOFF_TYPE) {
            throw new Error(`Unsupported corpus-job backoff strategy: ${type ?? "missing"}.`);
          }
          return corpusJobBackoffDelay(attemptsMade, error);
        },
      },
    },
  );
}

export function corpusJobBackoffDelay(
  attemptsMade: number,
  error: unknown,
  random: () => number = Math.random,
): number {
  const retryAfterMs = retryAfterMsFromError(error);
  return calculateRetryDelayMs({
    attempt: Math.max(1, attemptsMade),
    baseDelayMs: CORPUS_JOB_BACKOFF.delay,
    maxDelayMs: 300_000,
    random,
    ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
  });
}

export function isRetryableWorkerError(error: unknown): boolean {
  if (error instanceof UnrecoverableError) return false;
  if (error instanceof Error && (error.name === "AbortError" || error.name === "ZodError")) {
    return false;
  }
  if (typeof error === "object" && error !== null && "code" in error) {
    const code = String(error.code);
    if (RETRYABLE_ERROR_CODES.has(code)) return true;
    if (TERMINAL_ERROR_CODES.has(code)) return false;
    if (code.startsWith("dropbox_")) return false;
    return true;
  }
  return true;
}

export async function runWithCorpusRootSerialization<T>(
  job: CorpusJob,
  operation: () => Promise<T>,
): Promise<T> {
  const key = corpusRootSerializationKey(job);
  if (!key) return operation();
  const previous = rootSerializationTails.get(key) ?? Promise.resolve();
  let release = (): void => undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const tail = previous.catch(() => undefined).then(() => gate);
  rootSerializationTails.set(key, tail);
  await previous.catch(() => undefined);
  try {
    return await operation();
  } finally {
    release();
    if (rootSerializationTails.get(key) === tail) rootSerializationTails.delete(key);
  }
}

function corpusRootSerializationKey(job: CorpusJob): string | undefined {
  return "corpusRootId" in job ? `${job.tenantId}:${job.corpusRootId}` : undefined;
}

function safeQueueErrorMessage(error: unknown): string {
  if (typeof error === "object" && error !== null && "code" in error) {
    return `Corpus job failed with code ${String(error.code).slice(0, 100)}.`;
  }
  if (error instanceof Error && error.name === "AbortError") return "The corpus job was cancelled.";
  return "The corpus job cannot be retried safely.";
}

function createRedisConnection(redisUrl: string, maxRetriesPerRequest: number | null) {
  const parsed = new URL(redisUrl);
  if (parsed.protocol !== "redis:" && parsed.protocol !== "rediss:") {
    throw new Error("REDIS_URL must use the redis or rediss scheme.");
  }
  return {
    url: redisUrl,
    maxRetriesPerRequest,
    enableReadyCheck: true,
  };
}
