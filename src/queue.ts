import crypto from "crypto";
import { calculateBackoffMs } from "./backoff";
import { EnqueueOptions, Job, QueueStats } from "./types";

export interface JobQueueOptions {
    defaultMaxAttempts?: number;
    defaultBaseDelayMs?: number;
    defaultMaxDelayMs?: number;
    jitterRatio?: number;
}

export class JobQueue {
    private jobs = new Map<string, Job>();
    private pending: Job[] = [];
    private deadLetter: Job[] = [];
    private sequenceCounter = 0;

    private defaultMaxAttempts: number;
    private defaultBaseDelayMs: number;
    private defaultMaxDelayMs: number;
    private jitterRatio: number;

    constructor(options: JobQueueOptions = {}) {
        this.defaultMaxAttempts = options.defaultMaxAttempts ?? 3;
        this.defaultBaseDelayMs = options.defaultBaseDelayMs ?? 100;
        this.defaultMaxDelayMs = options.defaultMaxDelayMs ?? 5_000;
        this.jitterRatio = options.jitterRatio ?? 0;
    }

    enqueue<T = unknown>(
        name: string,
        payload: T,
        options: EnqueueOptions = {}
    ): Job<T> {
        const trimmedName = name.trim();
        if (!trimmedName) {
            throw new Error("Job name cannot be empty.");
        }

        const now = Date.now();
        const delayMs = Math.max(0, options.delayMs ?? 0);
        const maxAttempts = Math.max(1, options.maxAttempts ?? this.defaultMaxAttempts);

        const job: Job<T> = {
            id: crypto.randomUUID(),
            name: trimmedName,
            payload,
            priority: options.priority ?? 3,
            sequence: this.sequenceCounter++,
            status: "pending",
            attempts: 0,
            maxAttempts,
            baseDelayMs: options.baseDelayMs ?? this.defaultBaseDelayMs,
            maxDelayMs: options.maxDelayMs ?? this.defaultMaxDelayMs,
            runAt: now + delayMs,
            createdAt: now,
            updatedAt: now,
        };

        this.jobs.set(job.id, job);
        this.pending.push(job);
        this.sortPending();
        return job;
    }

    private sortPending(): void {
        // Higher priority runs first; ties break by scheduled time, then FIFO order.
        this.pending.sort((a, b) => {
            if (b.priority !== a.priority) return b.priority - a.priority;
            if (a.runAt !== b.runAt) return a.runAt - b.runAt;
            return a.sequence - b.sequence;
        });
    }

    dequeueReady(now = Date.now()): Job | null {
        const idx = this.pending.findIndex((job) => job.runAt <= now);
        if (idx === -1) return null;

        const [job] = this.pending.splice(idx, 1);
        job.status = "running";
        job.attempts += 1;
        job.updatedAt = now;
        return job;
    }

    markCompleted(jobId: string): Job | null {
        const job = this.jobs.get(jobId);
        if (!job) return null;

        job.status = "completed";
        job.updatedAt = Date.now();
        return job;
    }

    failJob(jobId: string, error: unknown): {
        job: Job;
        requeued: boolean;
        retryDelayMs: number;
    } | null {
        const job = this.jobs.get(jobId);
        if (!job) return null;

        const now = Date.now();
        job.lastError = error instanceof Error ? error.message : String(error);
        job.updatedAt = now;

        if (job.attempts < job.maxAttempts) {
            const retryDelayMs = calculateBackoffMs({
                attempt: job.attempts,
                baseDelayMs: job.baseDelayMs,
                maxDelayMs: job.maxDelayMs,
                jitterRatio: this.jitterRatio,
            });

            job.status = "pending";
            job.runAt = now + retryDelayMs;
            this.pending.push(job);
            this.sortPending();

            return { job, requeued: true, retryDelayMs };
        }

        job.status = "dead";
        this.deadLetter.push(job);
        return { job, requeued: false, retryDelayMs: 0 };
    }

    requeueDeadJob(jobId: string): Job | null {
        const idx = this.deadLetter.findIndex((job) => job.id === jobId);
        if (idx === -1) return null;

        const [job] = this.deadLetter.splice(idx, 1);
        const now = Date.now();
        job.status = "pending";
        job.attempts = 0;
        job.runAt = now;
        job.updatedAt = now;
        delete job.lastError;

        this.pending.push(job);
        this.sortPending();
        return job;
    }

    getNextReadyDelayMs(now = Date.now()): number | null {
        if (this.pending.length === 0) return null;
        let earliest = this.pending[0].runAt;
        for (let i = 1; i < this.pending.length; i++) {
            if (this.pending[i].runAt < earliest) {
                earliest = this.pending[i].runAt;
            }
        }
        return Math.max(0, earliest - now);
    }

    getJob(jobId: string): Job | null {
        return this.jobs.get(jobId) ?? null;
    }

    getPendingCount(): number {
        return this.pending.length;
    }

    getDeadLetterQueue(): Job[] {
        return [...this.deadLetter];
    }

    getStats(): QueueStats {
        let running = 0;
        let completed = 0;

        for (const job of this.jobs.values()) {
            if (job.status === "running") running += 1;
            else if (job.status === "completed") completed += 1;
        }

        return {
            pending: this.pending.length,
            running,
            completed,
            dead: this.deadLetter.length,
            totalProcessed: completed + this.deadLetter.length,
        };
    }
}