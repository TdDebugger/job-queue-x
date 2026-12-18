import { describe, expect, it } from "vitest";
import { calculateBackoffMs } from "../src/backoff";
import { JobQueue } from "../src/queue";
import { JobWorker } from "../src/worker";

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

describe("JobQueue and JobWorker", () => {
    it("calculates exponential backoff delays and respects caps and jitter", () => {
        expect(calculateBackoffMs({ attempt: 1, baseDelayMs: 100, maxDelayMs: 500 })).toBe(100);
        expect(calculateBackoffMs({ attempt: 2, baseDelayMs: 100, maxDelayMs: 500 })).toBe(200);
        expect(calculateBackoffMs({ attempt: 3, baseDelayMs: 100, maxDelayMs: 500 })).toBe(400);
        expect(calculateBackoffMs({ attempt: 4, baseDelayMs: 100, maxDelayMs: 500 })).toBe(500);

        const withJitter = calculateBackoffMs({
            attempt: 2,
            baseDelayMs: 100,
            maxDelayMs: 500,
            jitterRatio: 0.5,
        });
        expect(withJitter).toBeGreaterThanOrEqual(200);
        expect(withJitter).toBeLessThanOrEqual(300);
    });

    it("dequeues jobs by descending priority, scheduled time, and FIFO order", () => {
        const queue = new JobQueue();
        expect(() => queue.enqueue("   ", {})).toThrow("Job name cannot be empty.");

        queue.enqueue("low", { id: 1 }, { priority: 1 });
        queue.enqueue("urgent-a", { id: 2 }, { priority: 5 });
        queue.enqueue("normal", { id: 3 }, { priority: 3 });
        queue.enqueue("urgent-b", { id: 4 }, { priority: 5 });
        queue.enqueue("future-urgent", { id: 5 }, { priority: 5, delayMs: 5_000 });

        const readyCheckTime = Date.now() + 500;
        const order = [
            queue.dequeueReady(readyCheckTime)?.name,
            queue.dequeueReady(readyCheckTime)?.name,
            queue.dequeueReady(readyCheckTime)?.name,
            queue.dequeueReady(readyCheckTime)?.name,
        ];

        expect(order).toEqual(["urgent-a", "urgent-b", "normal", "low"]);
        expect(queue.dequeueReady(readyCheckTime)).toBeNull();
        expect(queue.dequeueReady(readyCheckTime + 6_000)?.name).toBe("future-urgent");
    });

    it("retries failing jobs with backoff until success and emits lifecycle events", async () => {
        const queue = new JobQueue({ jitterRatio: 0 });
        const worker = new JobWorker(queue, { concurrency: 1, pollIntervalMs: 10 });

        const retryDelays: number[] = [];
        let attemptsSeen = 0;
        let drainedFired = false;

        worker.register("flaky-task", async () => {
            attemptsSeen += 1;
            if (attemptsSeen < 3) {
                throw new Error(`Transient failure #${attemptsSeen}`);
            }
        });

        worker.on("retry", ({ retryDelayMs }) => {
            retryDelays.push(retryDelayMs);
        });
        worker.on("drained", () => {
            drainedFired = true;
        });

        const job = queue.enqueue("flaky-task", { ok: true }, {
            maxAttempts: 3,
            baseDelayMs: 25,
            maxDelayMs: 200,
        });

        worker.start();
        try {
            await worker.waitUntilIdle(5_000);
        } finally {
            await worker.stop();
        }

        expect(retryDelays).toEqual([25, 50]);
        expect(drainedFired).toBe(true);
        expect(queue.getJob(job.id)?.status).toBe("completed");
        expect(queue.getJob(job.id)?.attempts).toBe(3);
        expect(queue.getStats()).toEqual({
            pending: 0,
            running: 0,
            completed: 1,
            dead: 0,
            totalProcessed: 1,
        });
    });

    it("moves exhausted jobs to the DLQ and completes them on replay", async () => {
        const queue = new JobQueue();
        const worker = new JobWorker(queue, { concurrency: 1, pollIntervalMs: 10 });

        let shouldFail = true;
        const deadJobIds: string[] = [];

        worker.register("webhook", async () => {
            if (shouldFail) {
                throw new Error("Remote endpoint returned HTTP 503");
            }
        });

        worker.on("dead", ({ job }) => {
            deadJobIds.push(job.id);
        });

        const job = queue.enqueue("webhook", { url: "https://example.com/hook" }, {
            maxAttempts: 2,
            baseDelayMs: 20,
        });

        worker.start();
        try {
            await worker.waitUntilIdle(5_000);

            expect(deadJobIds).toEqual([job.id]);
            expect(queue.getJob(job.id)?.status).toBe("dead");
            expect(queue.getDeadLetterQueue()).toHaveLength(1);
            expect(queue.getDeadLetterQueue()[0].lastError).toContain("HTTP 503");

            shouldFail = false;
            const requeued = queue.requeueDeadJob(job.id);
            expect(requeued?.status).toBe("pending");
            expect(requeued?.attempts).toBe(0);
            expect(requeued?.lastError).toBeUndefined();

            worker.wake();
            await worker.waitUntilIdle(5_000);
        } finally {
            await worker.stop();
        }

        expect(queue.getDeadLetterQueue()).toHaveLength(0);
        expect(queue.getJob(job.id)?.status).toBe("completed");
        expect(queue.getJob(job.id)?.attempts).toBe(1);
    });

    it("enforces the configured worker concurrency limit", async () => {
        const queue = new JobQueue();
        const worker = new JobWorker(queue, { concurrency: 2, pollIntervalMs: 10 });

        let activeNow = 0;
        let maxActiveObserved = 0;

        worker.register("slow-task", async () => {
            activeNow += 1;
            maxActiveObserved = Math.max(maxActiveObserved, activeNow);
            await sleep(50);
            activeNow -= 1;
        });

        for (let i = 0; i < 5; i++) {
            queue.enqueue("slow-task", { index: i });
        }

        worker.start();
        try {
            await worker.waitUntilIdle(5_000);
        } finally {
            await worker.stop();
        }

        expect(maxActiveObserved).toBe(2);
        expect(queue.getStats().completed).toBe(5);
    });

    it("moves jobs with unregistered handlers into the DLQ", async () => {
        const queue = new JobQueue();
        const worker = new JobWorker(queue, { concurrency: 1, pollIntervalMs: 10 });

        const job = queue.enqueue("unknown-job", {}, { maxAttempts: 1 });

        worker.start();
        try {
            await worker.waitUntilIdle(5_000);
        } finally {
            await worker.stop();
        }

        expect(queue.getJob(job.id)?.status).toBe("dead");
        expect(queue.getDeadLetterQueue()[0].lastError).toContain("No handler registered");
    });
});