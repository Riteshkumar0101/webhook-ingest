\# Solution



\## What was broken



The webhook ingestion path had several reliability problems.



First, duplicate detection used a check-then-insert pattern:



EventExists -> InsertEvent



This was not safe under concurrent deliveries. Two requests could both see that

the event did not exist and then both insert it. This caused duplicate events and

could also cause account statistics to be incremented multiple times.



Second, asynchronous recording processing used the HTTP request context. When the

provider request was cancelled after the webhook had been accepted, the context

was cancelled and the recording-processing database operation could also be

cancelled.



Third, recording-processing errors were silently ignored, so failures were not

visible in the logs.



\## Idempotency strategy



I chose PostgreSQL as the source of truth for webhook deduplication.



A unique index is created on events.event\_id:



CREATE UNIQUE INDEX IF NOT EXISTS idx\_events\_event\_id\_unique

ON events (event\_id);



The event insert uses:



INSERT INTO events (...)

VALUES (...)

ON CONFLICT (event\_id) DO NOTHING



InsertEvent returns whether a row was actually inserted. Only the request that

successfully inserts the event continues to update the call and account

statistics.



This is safer than an application-level EventExists check because PostgreSQL

enforces uniqueness atomically even when multiple requests process the same event

concurrently.



Redis could also be used for deduplication, but PostgreSQL already owns the

durable event data. Using PostgreSQL avoids introducing a second source of truth

and avoids problems caused by Redis key expiry or restart.



Tests were added for both sequential duplicate delivery and concurrent duplicate

delivery.



\## Request cancellation



Recording processing runs asynchronously. Once a webhook has been accepted,

background recording work must not depend on the lifetime of the HTTP request.



Therefore the recording-processing goroutine uses a background context instead

of the request context.



Recording-processing errors are also logged with the call ID and error details.



\## What I would change at 10,000 webhooks/sec



At 10,000 webhooks/sec, I would avoid doing all downstream processing directly

inside the HTTP request path.



The ingestion service would:



1\. Validate the webhook.

2\. Atomically persist the event and deduplication record.

3\. Publish accepted events to a durable queue or streaming system.

4\. Return the HTTP response quickly.

5\. Process calls, statistics, and recordings asynchronously using scalable workers.



I would also consider database connection-pool sizing, indexing and partitioning,

queue backpressure, batching where safe, retries, dead-letter handling, metrics,

and distributed tracing.



PostgreSQL would remain the durable idempotency boundary, while downstream

consumers would also be designed to be idempotent.

