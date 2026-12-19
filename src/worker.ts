import { randomUUID } from "node:crypto";
import {
  decodeEnvelope,
  decodeReceipt,
  validateIntent,
  type DeploymentBundle,
  type Environment,
  type Observation,
} from "@mierkhat/sdk";
import type { Store } from "./store.js";
import type { Providers } from "./providers.js";
export async function reconcileOne(
  store: Store,
  providers: Providers,
  bundles: DeploymentBundle[],
  workerId = randomUUID(),
): Promise<boolean> {
  const row = await store.claim(workerId);
  if (!row) return false;
  let renewing = false;
  const heartbeat = setInterval(() => {
    if (renewing) return;
    renewing = true;
    void store
      .renewLease(row, workerId)
      .catch(() => false)
      .finally(() => {
        renewing = false;
      });
  }, 10000);
  const bundle = bundles.find(
    (b) => b.environment === row.environment && b.epoch === row.epoch,
  );
  let observation: Observation = {
    state: "unknown",
    hash: row.tx_hash,
    observedAt: new Date().toISOString(),
  };
  try {
    if (bundle)
      observation = await providers.run(row.environment, async (server) => {
        const found = await decodeReceipt(server, bundle, row.tx_hash);
        if (
          found.state === "succeeded" ||
          found.state === "failed" ||
          found.rawStatus === "SUCCESS_AWAITING_RECEIPT"
        )
          return found;
        if (row.encrypted && bundle.enabled && bundle.reviewed) {
          const bytes = store.unseal(
            row.encrypted,
            row.environment + ":" + row.tx_hash,
          );
          const tx = decodeEnvelope(bytes, bundle.networkPassphrase);
          const l = await server.getLatestLedger();
          // R07/R08: lookup precedes an exact resend, and expired attempts remain unknown.
          if (
            tx.timeBounds &&
            BigInt(tx.timeBounds.maxTime) >= BigInt(l.closeTime) &&
            tx.ledgerBounds &&
            tx.ledgerBounds.maxLedger > l.sequence
          ) {
            const sent = await server.sendTransaction(tx);
            return {
              ...found,
              state:
                sent.status === "PENDING" || sent.status === "DUPLICATE"
                  ? "pending"
                  : "unknown",
              rawStatus: sent.status,
            };
          }
        }
        return found;
      });
  } catch {
    /* Unavailability is an observation, never confirmed failure. */
  }
  clearInterval(heartbeat);
  await store.update(row, observation, workerId);
  return true;
}

/**
 * Looks a public hash up without claiming its row, writing to the database or
 * sending stored bytes.
 */
export async function observeOne(
  store: Pick<Store, "getAttempt">,
  providers: Providers,
  bundles: DeploymentBundle[],
  environment: Environment,
  hash: string,
) {
  const row = await store.getAttempt(environment, hash);
  const bundle = bundles.find(
    (b) => b.environment === environment && b.epoch === row?.epoch,
  );
  let observation: Observation = {
    state: "unknown",
    hash,
    observedAt: new Date().toISOString(),
  };
  if (row && bundle) {
    try {
      observation = await providers.run(environment, (server) =>
        decodeReceipt(server, bundle, hash),
      );
    } catch {
      /* Unavailability is an observation, never confirmed failure. */
    }
  }
  const now = Date.now();
  const lastAttemptAt = row?.observation?.observedAt ?? null;
  const lastAttemptTimestamp =
    lastAttemptAt === null ? null : Date.parse(lastAttemptAt);
  const admittedAt =
    row?.created_at instanceof Date
      ? row.created_at
      : row?.created_at
        ? new Date(row.created_at)
        : undefined;
  const createdAtMs = admittedAt?.getTime();
  const reconciliation =
    row && admittedAt && createdAtMs !== undefined && Number.isFinite(createdAtMs)
      ? {
          firstAdmittedAt: admittedAt.toISOString(),
          lastAttemptAt,
          ageSinceAdmissionMs: Math.max(0, now - createdAtMs),
          ageSinceLastAttemptMs:
            lastAttemptTimestamp !== null &&
            Number.isFinite(lastAttemptTimestamp)
              ? Math.max(0, now - lastAttemptTimestamp)
              : null,
        }
      : null;
  return {
    environment,
    hash,
    tracked: !!row,
    storedState: row?.state ?? null,
    reconciliation,
    observed: {
      state: observation.state,
      rawStatus: observation.rawStatus ?? null,
      ledger: observation.ledger ?? null,
      observedAt: observation.observedAt,
    },
  };
}
