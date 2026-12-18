import { EventEmitter } from "events";
import { JobQueue } from "./queue";
import { Job } from "./types";

export type JobHandler<T = any> = (job: Job<T>) => Promise<void> | void;

export interface JobWorkerOptions {
    concurrency?: number;
    pollIntervalMs?: number;
}

interface IdleWaiter {
    resolve: () => void;
    timer: NodeJS.Timeout;
}

export class JobWorker extends EventEmitter {
    private queue: JobQueue;
    private handlers = new Map<string, JobHandler>();
    private concurrency: number;
    private pollIntervalMs: number;

    private running = false;
    private activeCount = 0;
    private wasBusy = false;
    private timer: NodeJS.Timeout | null = null;
    private inFlight = new Set<Promise<void>>();
    private idleWaiters: IdleWaiter[] = [];

    constructor(queue: JobQueue, options: JobWorkerOptions = {}) {
        super();
        this.queue = queue;
        this.concurrency = Math.max(1, Math.floor(options.concurrency ?? 1));
        this.pollIntervalMs = Math.max(5, Math.floor(options.pollIntervalMs ?? 50));
    }

    register<T = any>(name: string, handler: JobHandler<T>): this {
        const trimmedName = name.trim();
        if (!trimmedName) {
            throw new Error("Handler job name cannot be empty.");
        }
        this.handlers.set(trimmedName, handler);
        return this;
    }

    start(): void {
        if (this.running) return;
        this.running = true;
        this.pump();
    }

    async stop(): Promise<void> {
        this.running = false;
        this.clearTimer();
        if (this.inFlight.size > 0) {
            await Promise.allSettled([...this.inFlight]);
        }
    }

    wake(): void {
        if (this.running) {
            this.pump();
        }
    }

    waitUntilIdle(timeoutMs = 10_000): Promise<void> {
        if (this.activeCount === 0 && this.queue.getPendingCount() === 0) {
            return Promise.resolve();
        }

        return new Promise<void>((resolve, reject) => {
            const timer = setTimeout(() => {
                this.idleWaiters = this.idleWaiters.filter((w) => w.timer !== timer);
                reject(new Error(`Timed out waiting for queue to drain after ${timeoutMs}ms.`));
            }, timeoutMs);

            this.idleWaiters.push({ resolve, timer });
        });
    }

    private clearTimer(): void {
        if (this.timer) {
            clearTimeout(this.timer);
            this.timer = null;
        }
    }

    private schedulePump(delayMs: number): void {
        this.clearTimer();
        if (!this.running) return;

        const safeDelay = Math.max(0, Math.floor(delayMs));
        this.timer = setTimeout(() => {
            this.timer = null;
            this.pump();
        }, safeDelay);
    }

    private resolveIdleWaiters(): void {
        if (this.idleWaiters.length === 0) return;
        const waiters = this.idleWaiters.splice(0, this.idleWaiters.length);
        for (const waiter of waiters) {
            clearTimeout(waiter.timer);
            waiter.resolve();
        }
    }

    private pump(): void {
        if (!this.running) return;

        while (this.running && this.activeCount < this.concurrency) {
            const job = this.queue.dequeueReady();
            if (!job) break;

            this.wasBusy = true;
            this.activeCount += 1;

            const task = this.executeJob(job);
            this.inFlight.add(task);
            task.finally(() => {
                this.inFlight.delete(task);
            });
        }

        if (!this.running) return;

        if (this.activeCount === 0 && this.queue.getPendingCount() === 0) {
            this.resolveIdleWaiters();
            if (this.wasBusy) {
                this.wasBusy = false;
                this.emit("drained", this.queue.getStats());
            }
            this.schedulePump(this.pollIntervalMs);
            return;
        }

        const nextReadyDelay = this.queue.getNextReadyDelayMs();
        const sleepMs =
            nextReadyDelay === null
                ? this.pollIntervalMs
                : Math.max(1, Math.min(nextReadyDelay, this.pollIntervalMs));

        this.schedulePump(sleepMs);
    }

    private async executeJob(job: Job): Promise<void> {
        this.emit("started", job);

        try {
            const handler = this.handlers.get(job.name);
            if (!handler) {
                throw new Error(`No handler registered for job "${job.name}"`);
            }

            await handler(job);
            const completed = this.queue.markCompleted(job.id);
            if (completed) {
                this.emit("completed", completed);
            }
        } catch (err) {
            const result = this.queue.failJob(job.id, err);
            if (result) {
                const errorMessage = result.job.lastError ?? "Unknown error";
                if (result.requeued) {
                    this.emit("retry", {
                        job: result.job,
                        retryDelayMs: result.retryDelayMs,
                        error: errorMessage,
                    });
                } else {
                    this.emit("dead", {
                        job: result.job,
                        error: errorMessage,
                    });
                }
            }
        } finally {
            this.activeCount -= 1;
            if (this.running) {
                this.schedulePump(0);
            } else if (this.activeCount === 0 && this.queue.getPendingCount() === 0) {
                this.resolveIdleWaiters();
            }
        }
    }
}