# TaskForge interview practice

Practice tracing a request or failure in the repository before summarizing the design. Use the integration tests and a real Compose run to check your answers.

## Questions and answers

**Why keep both PostgreSQL and Redis?**

PostgreSQL persists job state, idempotency, events, and leases. Redis streams distribute delivery notifications across concurrent slots. A due queued row carries enough information to rebuild a lost stream entry.

**Where is the race if two workers see the same job?**

Both can read the queued row. Each update includes the same old version. One update changes the version and the other's save affects zero rows. The losing transaction rolls back its running event too.

**How would exactly-once execution fail in this system?**

A worker can execute the handler and die before saving its result. Recovery starts another attempt without knowing how far the first one got. TaskForge fences durable results and keeps the supplied handlers free of external side effects.

**What happens if a cancellation races with completion?**

The first committed transition or flag wins. The worker checks the flag while renewing and again when saving. If it commits completion first, the cancellation route reloads and rejects the terminal action.

**What do the heartbeat, lease, and Redis idle time each measure?**

The heartbeat reports recent process activity. The lease authorizes an attempt to commit a particular job's outcome. Redis idle time measures how long a delivery has been pending since a read or claim.

**Why does the API create only one job when twelve requests share the same key?**

The requests can race past the preliminary query, but PostgreSQL's unique index rejects competing inserts. The losers read the durable winner and compare fingerprints to decide between 200 and 409.

**When can a queued job be delivered out of priority order?**

A slot may already be busy, or may read a normal-priority job just before a high-priority entry arrives. The dispatcher and workers prefer high priority at their next selection. They have no global preemption.

**Is a timeout equivalent to a thread kill?**

The timeout requests cooperative cancellation. The CPU handler periodically checks the token. Native image operations can only check around decode and resize calls, which is why their input and output sizes are bounded.

**Why does a four-worker throughput figure tell you little about production capacity by itself?**

It measures one CPU-heavy workload on one host with two slots per worker. I/O handlers, more clients, a larger database, or stricter CPU quotas can introduce different bottlenecks. Show execution time and queue wait together to see what changed.

**How do you safely add a database column?**

Add the model property, generate the EF migration, and review its SQL against existing rows. For a required field, decide how to populate old rows before enforcing the constraint. Keep the migration compatible with API and worker versions that can overlap during deployment.

## Implementation exercises

1. **Add an idempotent text job.** Register `word-count` with a bounded text parameter, then return token counts without reading server files. Add success and input-validation tests. Demonstrate that two requests with the same key still yield one job.
2. **Measure and improve fairness.** Add a workload with a continuous high-priority submitter and a small low-priority batch. Change the worker selection policy so low-priority jobs eventually run. Compare the two classes' queue-wait metrics before and after.
3. **Rebuild delivery after Redis state loss.** Pause workers on a disposable Compose project. Queue jobs, restart Redis with empty stream state, resume the workers, and observe the outbox republish interval. Add an integration test that verifies the database outcomes and logs.
4. **Add a cancellation boundary test.** Coordinate a running handler and a cancellation request so the request commits before the handler returns. Verify one terminal state and the absence of a result. Repeat with the opposite order and check the HTTP 409.
5. **Implement seek pagination.** Replace offset-based job listing with a cursor based on `CreatedAt` and `Id`. Verify stable pages when other clients submit jobs between requests and update the dashboard filters.
6. **Measure a contrasting workload.** Add a benchmark mode for small checksum jobs. Run the same replica counts and compare CPU execution, scheduling, and database costs with the synthetic CPU job.
7. **Design and implement event retention.** Add a migration and a bounded cleanup process for old event rows. Preserve idempotency and audit requirements. Explain how cleanup affects the dashboard's rolling metrics and an operator reading older job logs.
