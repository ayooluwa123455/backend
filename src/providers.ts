import { outcomeOf, type ProviderEvent } from "./provider-report.js";
import { latestLedger, rpc, MierkhatError } from "@mierkhat/sdk";
/** The message stays the same for callers; `family` says which side ran out. */
export class ProvidersExhausted extends Error {
  family: "rpc" | "horizon";
  constructor(family: "rpc" | "horizon") {
    super("ProvidersUnavailable");
    this.family = family;
  }
}
// Fixed configured providers only. A half-open probe prevents stampedes after cooldown.
export class Providers {
  /** Longest one call may spend walking the whole fallback chain. */
  static readonly budgetMs = 25_000;
  private failures = new Map<
    string,
    { count: number; until: number; probing: boolean; probe?: symbol }
  >();
  /** Cooldown clock, replaceable in tests. */
  now = (): number => Date.now();
  constructor(
    private endpoints: Record<string, string[]>,
    private networks: Record<string, string>,
    private report: (event: ProviderEvent) => void = () => {},
  ) {}
  private async observe<T>(
    url: string,
    environment: string,
    deadline: number,
    work: (server: rpc.Server) => Promise<T>,
  ): Promise<T> {
    const alias = `${environment}-${(this.endpoints[environment] ?? []).indexOf(url) + 1}`;
    const started = Date.now();
    try {
      const result = await this.attempt(url, environment, deadline, work);
      this.report({ alias, outcome: "ok", latencyMs: Date.now() - started });
      return result;
    } catch (error) {
      this.report({ alias, outcome: outcomeOf(error), latencyMs: Date.now() - started });
      throw error;
    }
  }
  private async attempt<T>(
    url: string,
    environment: string,
    deadline: number,
    work: (server: rpc.Server) => Promise<T>,
  ): Promise<T> {
    const server = new rpc.Server(url, {
      allowHttp:
        environment === "local" &&
        /^http:\/\/(localhost|127\.0\.0\.1)(:|\/)/.test(url),
      timeout: Math.min(10000, deadline - Date.now()),
    });
    // Only these read-only checks are abandoned at the deadline. Caller work
    // may send a transaction, so it is never left running unobserved.
    await within(deadline - Date.now(), async () => {
      const network = await server.getNetwork();
      if (network.passphrase !== this.networks[environment])
        throw Error("Provider network mismatch");
      const ledger = await latestLedger(server);
      if (BigInt(ledger.timestamp) < BigInt(Math.floor(Date.now() / 1000) - 60))
        throw Error("Provider ledger stale");
    });
    return work(server);
  }
  async run<T>(
    environment: string,
    work: (server: rpc.Server) => Promise<T>,
    // A caller with its own request deadline passes it in; fallbacks inherit
    // what is left of it rather than starting a fresh one.
    deadline = Date.now() + Providers.budgetMs,
  ): Promise<T> {
    for (const url of this.endpoints[environment] ?? []) {
      // Too little is left for another attempt to succeed.
      if (deadline - Date.now() < 1000) break;
      const state = this.failures.get(url) ?? {
        count: 0,
        until: 0,
        probing: false,
      };
      if (state.until > this.now() || state.probing) continue;
      const probing = state.count >= 5;
      const probeToken = probing ? Symbol() : undefined;
      if (probing) {
        state.probing = true;
        state.probe = probeToken;
      }
      this.failures.set(url, state);
      // An older request must not clear or replace a newer recovery probe.
      const probeActive = () =>
        this.failures.get(url) === state && state.probing && state.probe !== probeToken;
      try {
        const result = await this.observe(url, environment, deadline, work);
        if (!probeActive()) this.failures.delete(url);
        return result;
      } catch (error) {
        if (error instanceof MierkhatError && error.code === "HorizonUnavailable") {
          // The RPC endpoint answered, so it is not cooled down.
          if (!probeActive()) this.failures.delete(url);
          throw new ProvidersExhausted("horizon");
        }
        if (error instanceof MierkhatError && !error.retryable) {
          if (!probeActive()) this.failures.delete(url);
          throw error;
        }
        state.count++;
        if (state.probe === probeToken) {
          state.probing = false;
          state.probe = undefined;
        }
        if (state.count >= 5) state.until = this.now() + 30000;
      }
    }
    throw new ProvidersExhausted("rpc");
  }
}

async function within(ms: number, check: () => Promise<void>): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const expired = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("Provider budget timeout")), ms);
  });
  try {
    await Promise.race([check(), expired]);
  } finally {
    clearTimeout(timer);
  }
}
