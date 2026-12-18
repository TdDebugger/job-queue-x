import { JobQueue } from "./queue";
import { JobWorker } from "./worker";

function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main(): Promise<void> {
    const queue = new JobQueue({
        defaultMaxAttempts: 3,
        defaultBaseDelayMs: 100,
        defaultMaxDelayMs: 1_000,
    });

    const worker = new JobWorker(queue, {
        concurrency: 2,
        pollIntervalMs: 25,
    });

    let reportAttempts = 0;
    let webhookFixed = false;

    worker.register<{ to: string }>("send-email", async (job) => {
        await sleep(60);
        console.log(`[send-email] Sent to ${job.payload.to} (priority ${job.priority})`);
    });

    worker.register<{ reportId: string }>("generate-report", async (job) => {
        reportAttempts += 1;
        if (reportAttempts === 1) {
            throw new Error("Temporary database timeout");
        }
        console.log(`[generate-report] Generated ${job.payload.reportId}`);
    });

    worker.register<{ url: string }>("broken-webhook", async (job) => {
        if (!webhookFixed) {
            throw new Error("Remote endpoint returned HTTP 503");
        }
        console.log(`[broken-webhook] Delivered to ${job.payload.url} after DLQ replay`);
    });

    worker.on("started", (job) => {
        console.log(`-> START ${job.name} (attempt ${job.attempts}/${job.maxAttempts})`);
    });

    worker.on("retry", ({ job, retryDelayMs, error }) => {
        console.log(`.. RETRY ${job.name} in ${retryDelayMs}ms (${error})`);
    });

    worker.on("dead", ({ job, error }) => {
        console.log(`!! DEAD  ${job.name} moved to DLQ (${error})`);
    });

    worker.on("completed", (job) => {
        console.log(`OK DONE  ${job.name}`);
    });

    queue.enqueue("send-email", { to: "low@example.com" }, { priority: 1 });
    queue.enqueue("broken-webhook", { url: "https://hooks.example.com" }, { priority: 3, maxAttempts: 2, baseDelayMs: 80 });
    queue.enqueue("generate-report", { reportId: "Q4-2026" }, { priority: 4, baseDelayMs: 120 });
    queue.enqueue("send-email", { to: "urgent@example.com" }, { priority: 5 });

    worker.start();
    await worker.waitUntilIdle();

    console.log("\nStats after initial batch:", queue.getStats());

    const deadJobs = queue.getDeadLetterQueue();
    if (deadJobs.length > 0) {
        console.log(`\nReplaying dead-letter job: ${deadJobs[0].name}`);
        webhookFixed = true;
        queue.requeueDeadJob(deadJobs[0].id);
        worker.wake();
        await worker.waitUntilIdle();
    }

    await worker.stop();
    console.log("\nFinal stats:", queue.getStats());
}

main().catch((err) => {
    console.error("Demo failed:", err);
    process.exitCode = 1;
});