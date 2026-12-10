# Distributed Task Queue

A Java background-job system backed by PostgreSQL. Tasks are submitted through an HTTP API, persisted in PostgreSQL, queued in memory by priority, executed by a pool of workers, retried with exponential backoff, and moved to a Dead Letter Queue (DLQ) when retries are exhausted.

PostgreSQL is the source of truth. The in-memory queue is rebuilt from the database on startup, and stuck tasks are recovered automatically, so tasks are not lost if a worker or the whole process dies.

## Features

- HTTP API to create, list, fetch and cancel tasks
- Idempotent task creation via a unique idempotency key
- Priority queue (HIGH / MEDIUM / LOW) with aging
- Three worker threads with atomic task claiming in PostgreSQL
- Pluggable task handlers, registered by task name
- Per-attempt execution records to prevent duplicate runs
- Heartbeat-based task locks (renewed every 10 seconds)
- Exponential-backoff retries scheduled in the database (survive restarts)
- Dead Letter Queue with manual retry and delete
- Stuck-task recovery at runtime and on startup
- Pooled database connections (HikariCP)
- Health check endpoint
- Graceful shutdown

## Tech Stack

- Java 25
- Maven
- PostgreSQL (JDBC driver 42.7.8)
- HikariCP (connection pool)
- Java built-in `com.sun.net.httpserver.HttpServer`

## Architecture

```text
                    Client
                      |
                      v
              TaskHttpServer (:8080)
                      |
          +-----------+-----------+
          |                       |
          v                       v
     PostgreSQL            In-memory TaskQueue
  (source of truth)        (PriorityBlockingQueue)
          ^                       |
          |                       v
          |               Worker x3 (thread pool)
          |                       |
          |                       v
          |              TaskHandlerRegistry
          |            (runs the code for each task name)
          |                       |
          +---- claim / heartbeat / status updates

RetryPoller (every 1s)
    moves RETRYING tasks whose next_run_at has passed -> QUEUED -> queue

TaskRecoveryService (every 10s)
    finds RUNNING tasks with a stale heartbeat (> 30s)
    -> marks their execution FAILED, resets task to QUEUED -> queue

Handler failure -> RETRYING (next_run_at = now + backoff)
Retries exhausted -> FAILED + DLQ row (one transaction)
```

## Project Structure

```text
sql/schema.sql
src/main/java/com/sanjay/taskqueue
├── Main.java                      # Startup, recovery, workers, shutdown hook
├── db
│   └── Database.java              # HikariCP pool (DB_URL / DB_USER / DB_PASSWORD)
├── model
│   ├── Task.java
│   ├── TaskPriority.java
│   └── TaskStatus.java
├── queue
│   └── TaskQueue.java             # In-memory priority queue with aging
├── repository
│   ├── DlqTask.java
│   └── TaskRepository.java        # All SQL access
├── scheduler
│   └── RetryPoller.java           # Re-queues retries when their delay has passed
├── server
│   └── TaskHttpServer.java
├── service
│   └── TaskRecoveryService.java
└── worker
    ├── TaskHandler.java           # Interface: what a task does
    ├── TaskHandlerRegistry.java   # Maps task name -> handler
    └── Worker.java
```

## Task Lifecycle

```text
QUEUED ──> RUNNING ──> COMPLETED
              |
              v (handler threw)
          RETRYING ──(next_run_at reached)──> QUEUED ──> RUNNING ...
              |
              v (retries exhausted)
           FAILED ──> Dead Letter Queue

QUEUED / RETRYING ──> CANCELLED   (DELETE /tasks/{id})
FAILED ──> CANCELLED              (DELETE /dlq/{id}, operator discards it)
FAILED ──> QUEUED                 (POST /dlq/{id}/retry)
```

### Statuses

`QUEUED`, `RUNNING`, `RETRYING`, `COMPLETED`, `FAILED`, `CANCELLED`

### Priorities

| Priority | Value |
|----------|-------|
| HIGH     | 1     |
| MEDIUM   | 2     |
| LOW      | 3     |

A lower value is processed first. Within the same effective priority, older tasks go first. A task waiting in the queue is promoted by one level for every 20 seconds it waits, so LOW tasks are not starved.

## Task Handlers

A handler is the code that actually runs a task. Handlers are registered by task name (case-insensitive) in `TaskHandlerRegistry`:

```java
registry.register("ResizeImage", task -> {
    // do the work; throw any exception to signal failure
});
```

Built-in demo handlers (`TaskHandlerRegistry.withDefaults()`):

| Task name   | Behaviour |
|-------------|-----------|
| `SendEmail` | Sleeps 3 seconds, then succeeds |
| `FailTask`  | Always throws (use it to test retries and the DLQ) |

A task with a name that has no registered handler fails, is retried, and ends up in the DLQ.

Handlers may run more than once for the same task (for example, after a crash and recovery), so they should be idempotent.

## How It Works

**Submitting.** `POST /tasks` validates `name`, `idempotencyKey` and the optional `priority` (default `MEDIUM`). If the idempotency key already exists, the existing task is returned with `200`. Otherwise the task is saved and queued, and `201` is returned. A unique constraint on `idempotency_key` also covers race conditions.

**Executing.** Each worker takes a task from the queue, then:

1. Claims the task with an atomic `UPDATE ... WHERE status IN ('QUEUED','RETRYING')`, so only one worker wins.
2. Claims the attempt by inserting `(task_id, attempt_number)` into `task_executions` with `ON CONFLICT DO NOTHING`.
3. Starts a heartbeat that refreshes `locked_at` every 10 seconds.
4. Runs the registered handler.
5. Marks the execution and task `COMPLETED`, or handles the failure.

**Retries.** On failure the retry count is incremented. While `retryCount <= maxRetries` (default 3), the task is set to `RETRYING` with `next_run_at = now + 2^(retryCount-1) * 2` seconds (2s, 4s, 8s) and the worker immediately moves on. `RetryPoller` re-queues the task once `next_run_at` has passed. That is 1 initial attempt plus 3 retries, so 4 attempts in total. After that the task becomes `FAILED` and a DLQ row is inserted, both in one transaction.

**Dead Letter Queue.**
- *Retry* resets the task to `QUEUED` with `retry_count = 0`, deletes its execution history and its DLQ entry (one transaction), and re-queues it.
- *Delete* removes the DLQ entry and marks the task `CANCELLED` (one transaction).

**Recovery.**
- *On startup*, `QUEUED` tasks are reloaded into the queue. Leftover `RUNNING` executions are marked `FAILED`, and `RUNNING` tasks are reset to `QUEUED`. `RETRYING` tasks are picked up by `RetryPoller`.
- *At runtime*, `TaskRecoveryService` runs every 10 seconds. Any `RUNNING` task whose heartbeat is older than 30 seconds is reset to `QUEUED` and its `RUNNING` execution is marked `FAILED`, in one statement. The crashed attempt therefore counts as a failed attempt and follows the normal retry and DLQ path. Only the recovered tasks are re-queued.

**Graceful shutdown.** A shutdown hook stops the HTTP server, signals the workers and waits up to 30 seconds for them, stops the recovery service and retry poller, and finally closes the connection pool.

## Prerequisites

- Java 25
- Maven
- PostgreSQL

## Database Setup

```bash
createdb -U postgres taskqueue
psql -U postgres -d taskqueue -f sql/schema.sql
```

| Table               | Purpose |
|---------------------|---------|
| `tasks`             | Task state: status, priority, retry counts, `locked_at`, `next_run_at`, idempotency key |
| `task_executions`   | One row per `(task_id, attempt_number)`, unique to prevent duplicate attempts |
| `dead_letter_tasks` | Tasks that exhausted retries, with a failure reason |

If you have a database from an earlier version, add the retry column and index:

```sql
ALTER TABLE public.tasks
    ADD COLUMN IF NOT EXISTS next_run_at timestamp without time zone;

CREATE INDEX IF NOT EXISTS idx_tasks_retrying_next_run
    ON public.tasks (next_run_at)
    WHERE status = 'RETRYING';
```

### Configuration

| Variable      | Default                                      | Notes |
|---------------|----------------------------------------------|-------|
| `DB_PASSWORD` | none (required)                              | PostgreSQL password |
| `DB_URL`      | `jdbc:postgresql://localhost:5432/taskqueue` | JDBC URL |
| `DB_USER`     | `postgres`                                   | PostgreSQL user |

The connection pool has a maximum of 10 connections.

```bash
export DB_PASSWORD="your_password"
```

## Build and Run

```bash
mvn clean package     # build
```

Run `com.sanjay.taskqueue.Main` from your IDE or with `java`. The server listens on `http://localhost:8080`.

## API Reference

All responses are JSON.

### Tasks

| Method | Path | Description |
|--------|------|-------------|
| POST   | `/tasks?name=&idempotencyKey=&priority=` | Create a task (`name` and `idempotencyKey` required) |
| GET    | `/tasks` | List all tasks |
| GET    | `/tasks?status=QUEUED` | Filter by status |
| GET    | `/tasks/{id}` | Get one task |
| DELETE | `/tasks/{id}` | Cancel a task (only if `QUEUED` or `RETRYING`; otherwise `409`) |

```bash
curl -X POST "http://localhost:8080/tasks?name=SendEmail&idempotencyKey=email-001&priority=HIGH"
curl "http://localhost:8080/tasks"
curl "http://localhost:8080/tasks?status=COMPLETED"
curl "http://localhost:8080/tasks/<task-id>"
curl -X DELETE "http://localhost:8080/tasks/<task-id>"
```

### Dead Letter Queue

| Method | Path | Description |
|--------|------|-------------|
| GET    | `/dlq` | List DLQ entries |
| POST   | `/dlq/{id}/retry` | Requeue a failed task (`{id}` is the DLQ entry id) |
| DELETE | `/dlq/{id}` | Discard a DLQ entry (task becomes `CANCELLED`) |

### Health

| Method | Path | Description |
|--------|------|-------------|
| GET    | `/health` | Checks the database; returns `{"status":"UP","queueSize":N}` or `503` |

Response codes: `201` created, `200` OK/existing, `400` invalid input, `404` not found, `409` invalid state, `503` unhealthy, `500` internal error.

## Manual Verification

Automated tests have not been added yet. To check that the system works end to end, start the application and run:

```bash
curl http://localhost:8080/health
curl -X POST "http://localhost:8080/tasks?name=SendEmail&idempotencyKey=t1"
curl -X POST "http://localhost:8080/tasks?name=FailTask&idempotencyKey=t2"
curl http://localhost:8080/tasks
curl http://localhost:8080/dlq
```

Expected behaviour:

- `/health` returns `{"status":"UP", ...}`.
- The `SendEmail` task reaches `COMPLETED` after about 3 seconds.
- The `FailTask` task goes `RETRYING` with a growing `retryCount` (delays of 2s, 4s and 8s) and, after 4 failed attempts, appears in `GET /dlq`.
- `POST /dlq/{id}/retry` puts it back in the queue, and `DELETE /dlq/{id}` discards it (task becomes `CANCELLED`).
- Submitting the same `idempotencyKey` twice returns the existing task instead of creating a new one.

## Limitations and Future Work

- **The queue is in memory.** Multiple application instances would each have their own queue (database claiming still prevents double execution). Moving the queue to Redis would make the system truly distributed.
- **Priority aging is approximate.** `PriorityBlockingQueue` only compares entries on insert and removal, so a time-based comparator can leave the heap order stale.
- **The DLQ failure reason is generic.** It does not yet record the handler's actual exception message.
- **JSON is built by hand.** A JSON library (such as Jackson) would be more robust.
- **No automated tests yet.**
- **No authentication.**
- **Task input is only the name.** Tasks do not carry a payload yet.

Planned improvements:

- Automated unit and integration tests (JUnit, Testcontainers)
- Redis-backed queue (sorted set or Redis Streams)
- Task payloads and recorded failure reasons
- Jackson for JSON, and JSON request bodies
- Authentication and authorization
- Docker and Docker Compose
- Metrics and structured logging
- Database migration tooling
