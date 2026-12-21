⚙️ job-queue-x

A lightweight distributed background task engine featuring priority queuing, concurrent worker execution, exponential backoff retries, and a Dead-Letter Queue (DLQ) for fault-tolerant async processing.
I built job-queue-x to decouple time-consuming workloads from main application request paths without the operational complexity of heavy message brokers. It ensures critical tasks execute first, transient failures recover gracefully, and permanently failed jobs are safely isolated for inspection and replay.

✨ Key Features

• Priority Queuing: Processes high-urgency tasks ahead of low-priority background jobs using weighted or multi-tier priority lanes (high, default, low).
• Concurrent Worker Pool: Executes tasks asynchronously across configurable worker goroutines/threads/processes with graceful shutdown and in-flight job draining.
• Exponential Backoff Retries: Automatically reschedules failed jobs with configurable base delays, jitter, and maximum retry attempts to prevent thundering herds against downstream services.
• Dead-Letter Queue (DLQ): Captures jobs that exhaust all retry attempts along with error stack traces and metadata, allowing safe debugging and manual or automated replay.
• Delayed & Scheduled Jobs: Supports deferred execution timestamps (run_at) for scheduled workflows and retry cooldowns.
• At-Least-Once Delivery & Visibility Timeouts: Reclaims stalled tasks if a worker crashes mid-execution so no job is silently dropped.

🔄 Job Lifecycle & Architecture

Show Code
Download diagram SVG

🛠️ Tech Stack

(Update these to match your exact implementation)
• Language: Go / Python / Node.js / Rust
• Broker / Storage Backend: Redis / PostgreSQL / SQLite
• Serialization: JSON / MessagePack
• Containerization: Docker & Docker Compose

🚀 Getting Started


1. Clone the Repository

bash
git clone https://github.com/your-username/job-queue-x.git
cd job-queue-x
Use code with caution.

2. Start Backend & Install Dependencies

bash
# Example: Start Redis via Docker
docker run -d --name job-queue-redis -p 6379:6379 redis:7-alpine

# Install project dependencies
go mod tidy   # or: pip install -r requirements.txt / npm install
Use code with caution.

3. Configure Environment Variables

Create a .env file in the root directory:
env
REDIS_URL=redis://localhost:6379/0
WORKER_CONCURRENCY=10
MAX_RETRIES=5
BASE_BACKOFF_MS=1000
VISIBILITY_TIMEOUT_SEC=30
Use code with caution.

💻 Usage Example


Enqueueing a Task

python
# Example client usage (adapt to your language/SDK)
queue.enqueue(
    task="send_welcome_email",
    payload={"user_id": 42, "email": "dev@example.com"},
    priority="high",
    max_retries=4
)
Use code with caution.

Starting a Worker Node

bash
# Launch worker pool
./job-queue-x worker --concurrency 10 --queues high,default,low
Use code with caution.

🛠️ Dead-Letter Queue (DLQ) Operations

Inspect and manage jobs that exceeded maximum retry limits:

Command / Endpoint	Description
dlq list
	View failed jobs, failure reasons, and timestamps
dlq inspect <job_id>
	Inspect full payload and error trace for a specific job
dlq retry <job_id>
	Re-enqueue a DLQ job back into its original priority queue
dlq purge
	Clear resolved or obsolete dead-letter entries

🛠️ Dead-Letter Queue (DLQ) OperationsExport to Sheets

🧪 Running Tests

bash
# Run unit and integration tests (retries, priority ordering, DLQ routing)
go test ./...   # or: pytest / npm test
Use code with caution.

📄 License

Distributed under the MIT License. See LICENSE for more information.
