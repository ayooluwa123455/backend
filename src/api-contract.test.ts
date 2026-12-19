import { readFileSync } from "node:fs";
import { bundleSchema } from "@mierkhat/sdk";
import { Keypair } from "@stellar/stellar-sdk";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createApp } from "./app.js";
import type { Providers } from "./providers.js";
import type { Store } from "./store.js";

const bundles = (
  JSON.parse(
    readFileSync(new URL("../sdk/deployments/index.json", import.meta.url), "utf8"),
  ) as unknown[]
).map((v) => bundleSchema.parse(v));

const owner = Keypair.random().publicKey();
const run = vi.fn();
const query = vi.fn();
let app: Awaited<ReturnType<typeof createApp>>;

beforeAll(async () => {
  app = await createApp({
    store: { pool: { query } } as unknown as Store,
    providers: { run } as unknown as Providers,
    bundles,
    origins: [],
  });
});
afterAll(async () => {
  await app.close();
});

const invalid = { code: "InvalidRequest", copyKey: "input.invalid", retryable: false };

describe("API error contract without provider or database calls", () => {
  it.each([
    ["an empty body", { method: "POST", url: "/v1/exit/quote", payload: {} }],
    [
      "malformed JSON",
      {
        method: "POST",
        url: "/v1/exit/quote",
        headers: { "content-type": "application/json" },
        payload: "{",
      },
    ],
    [
      "a numeric amount",
      { method: "POST", url: "/v1/exit/quote", payload: { owner, shares: 1 } },
    ],
    ["a bad account path", { method: "GET", url: "/v1/accounts/not-an-account" }],
    ["an unknown query key", { method: "GET", url: `/v1/accounts/${owner}?extra=1` }],
    ["a short hash", { method: "GET", url: "/v1/transactions/abc?environment=testnet" }],
    ["a missing environment", { method: "GET", url: `/v1/transactions/${"a".repeat(64)}` }],
    ["a bad review ID", { method: "GET", url: "/v1/reviews/nope?environment=testnet" }],
  ] as const)("rejects %s", async (_name, request) => {
    const response = await app.inject(request);
    expect(response.statusCode).toBe(400);
    expect(response.json()).toEqual({ ...invalid, requestId: expect.any(String) });
    expect(run).not.toHaveBeenCalled();
    expect(query).not.toHaveBeenCalled();
  });

  it("rejects an unknown epoch as an unsupported route", async () => {
    const response = await app.inject({
      method: "POST",
      url: "/v1/exit/quote",
      payload: { owner, shares: "1", epoch: "missing" },
    });
    expect(response.statusCode).toBe(422);
    expect(response.json()).toEqual({
      code: "UnsupportedDeployment",
      copyKey: "route.unsupported",
      retryable: false,
      requestId: expect.any(String),
    });
    expect(run).not.toHaveBeenCalled();
  });

  it("leaves an unaffected route's response as it was", async () => {
    const response = await app.inject({ method: "GET", url: "/v1/environments" });
    expect(response.statusCode).toBe(200);
    expect(response.headers["cache-control"]).toBe("public, max-age=60");
    expect(response.json()).toEqual(bundles.filter((b) => b.enabled));
  });
});
