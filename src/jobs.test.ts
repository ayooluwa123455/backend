import Fastify from "fastify";
import { afterEach, expect, it, vi } from "vitest";
import { createJobRunner, registerScheduledJobs } from "./jobs.js";
afterEach(() => vi.useRealTimers());

async function flushMicrotasks(): Promise<void> {
  await new Promise<void>((resolve) => setImmediate(resolve));
}

it("rejects unauthenticated scheduler invocations without running jobs", async () => {
  const app = Fastify(),
    run = vi.fn(async () => {});
  registerScheduledJobs(app, "dedicated-scheduler-capability", run);
  for (const method of ["GET", "POST"] as const) {
    for (const authorization of [
      undefined,
      "Bearer wrong",
      "Bearer dedicated-scheduler-capability-extra",
    ])
      expect(
        (
          await app.inject({
            method,
            url: "/v1/internal/run",
            headers: authorization ? { authorization } : {},
          })
        ).statusCode,
      ).toBe(401);
  }
  expect(run).not.toHaveBeenCalled();
  expect(
    (
      await app.inject({
        method: "POST",
        url: "/v1/internal/run",
        headers: { authorization: "Bearer dedicated-scheduler-capability" },
      })
    ).statusCode,
  ).toBe(200);
  expect(run).toHaveBeenCalledTimes(1);
  await app.close();
});

it("keeps an unconfigured scheduler closed", async () => {
  const app = Fastify(),
    run = vi.fn(async () => {});
  registerScheduledJobs(app, undefined, run);
  expect(
    (await app.inject({ method: "GET", url: "/v1/internal/run" })).statusCode,
  ).toBe(401);
  expect(run).not.toHaveBeenCalled();
  await app.close();
});

it("shares overlapping cycles, resumes after failures, and honors a worker pause", async () => {
  let release!: () => void;
  const task = vi.fn(
    () =>
      new Promise<void>((resolve) => {
        release = resolve;
      }),
  );
  let enabled = true;
  const runner = createJobRunner([task], () => enabled);
  const first = runner.runOnce(),
    second = runner.runOnce();
  expect(task).toHaveBeenCalledTimes(1);
  release();
  await Promise.all([first, second]);
  task.mockRejectedValueOnce(Error("Provider unavailable"));
  await expect(runner.runOnce()).rejects.toThrow("Provider unavailable");
  task.mockResolvedValueOnce(undefined);
  await runner.runOnce();
  enabled = false;
  await runner.runOnce();
  expect(task).toHaveBeenCalledTimes(3);
});

it("bounds background work and shares an active window across requests", async () => {
  vi.useFakeTimers();
  const task = vi.fn(async () => {}),
    runner = createJobRunner([task]);
  const first = runner.runWindow(),
    second = runner.runWindow();
  await vi.runAllTimersAsync();
  await Promise.all([first, second]);
  expect(task).toHaveBeenCalledTimes(4);
  await vi.advanceTimersByTimeAsync(60000);
  expect(task).toHaveBeenCalledTimes(4);
});

it("drains the started round after stop and starts no new round", async () => {
  vi.useFakeTimers();
  let release!: () => void;
  const task = vi
    .fn<() => Promise<void>>()
    .mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          release = resolve;
        }),
    )
    .mockResolvedValue(undefined);
  const runner = createJobRunner([task]);
  const first = runner.runWindow(),
    second = runner.runWindow();
  expect(second).toBe(first);
  expect(runner.runOnce()).not.toBe(first);
  expect(task).toHaveBeenCalledTimes(1);
  runner.stop();
  runner.stop();
  let settled = false;
  const settling = runner.settle().then(() => {
    settled = true;
  });
  await vi.advanceTimersByTimeAsync(0);
  expect(settled).toBe(false);
  release();
  await Promise.all([first, settling]);
  expect(settled).toBe(true);
  await vi.advanceTimersByTimeAsync(60000);
  await runner.runOnce();
  await runner.runWindow();
  expect(task).toHaveBeenCalledTimes(1);
});


it("uses an injected clock to prove four rounds and the exact spacing", async () => {
  const waits: number[] = [];
  const releases: (() => void)[] = [];
  const sleep = vi.fn((milliseconds: number) => {
    waits.push(milliseconds);
    return new Promise<void>((resolve) => releases.push(resolve));
  });
  const task = vi.fn(async () => {});
  const runner = createJobRunner([task], () => true, { sleep });
  const window = runner.runWindow();

  // Round one starts synchronously. Each controlled tick admits exactly one
  // subsequent round, without relying on wall-clock time.
  await flushMicrotasks();
  expect(task).toHaveBeenCalledTimes(1);
  expect(waits).toEqual([15000]);
  releases.shift()!();
  await flushMicrotasks();
  expect(task).toHaveBeenCalledTimes(2);
  expect(waits).toEqual([15000, 15000]);
  releases.shift()!();
  await flushMicrotasks();
  expect(task).toHaveBeenCalledTimes(3);
  releases.shift()!();
  await window;
  expect(task).toHaveBeenCalledTimes(4);
  expect(waits).toEqual([15000, 15000, 15000]);
});

it("shares one controlled window and lets stop interrupt an injected delay", async () => {
  let release!: () => void;
  const sleep = vi.fn(
    () => new Promise<void>((resolve) => { release = resolve; }),
  );
  const task = vi.fn(async () => {});
  const runner = createJobRunner([task], () => true, { sleep });
  const first = runner.runWindow();
  const second = runner.runWindow();
  expect(second).toBe(first);
  await flushMicrotasks();
  expect(task).toHaveBeenCalledTimes(1);
  expect(sleep).toHaveBeenCalledTimes(1);
  runner.stop();
  await first;
  expect(task).toHaveBeenCalledTimes(1);
  // The injected clock may still be pending; it cannot admit another round.
  release();
});
