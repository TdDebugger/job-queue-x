export type JobStatus = "pending" | "running" | "completed" | "dead";

export type JobPriority = 1 | 2 | 3 | 4 | 5;

export interface Job<T = unknown> {
    id: string;
    name: string;
    payload: T;
    priority: JobPriority;
    sequence: number;
    status: JobStatus;
    attempts: number;
    maxAttempts: number;
    baseDelayMs: number;
    maxDelayMs: number;
    runAt: number;
    createdAt: number;
    updatedAt: number;
    lastError?: string;
}

export interface EnqueueOptions {
    priority?: JobPriority;
    maxAttempts?: number;
    baseDelayMs?: number;
    maxDelayMs?: number;
    delayMs?: number;
}

export interface QueueStats {
    pending: number;
    running: number;
    completed: number;
    dead: number;
    totalProcessed: number;
}