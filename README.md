# SIS - Order Processor (Checkpoint 3)

An order-processing service in Go. Orders are submitted over HTTP, queued in a bounded queue, and processed asynchronously by a worker pool. Each order gets a subtotal, a 10% discount when the subtotal is at least 100.00, 12% tax, and a total. All money is in integer cents.

## Build and run

```bash
go build -o bin/sis ./cmd/sis
./bin/sis
```

Flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-addr` | `:8080` | listen address |
| `-workers` | `4` | number of workers |
| `-queue` | `16` | queue capacity |
| `-task-timeout` | `5s` | processing timeout per task |
| `-delay` | `500ms` | simulated processing time per order |
| `-shutdown-timeout` | `10s` | maximum time to wait during shutdown |

Stop the server with Ctrl+C or SIGTERM to trigger graceful shutdown.

## Endpoints

### POST /tasks

```bash
curl -i -X POST localhost:8080/tasks \
  -d '{"customer_id":"c1","items":[{"sku":"A","quantity":2,"price_cents":500}]}'
```

```http
HTTP/1.1 202 Accepted
Location: /tasks/task-4F3K2...
Content-Type: application/json

{"id":"task-4F3K2...","status":"queued"}
```

| Status | When |
| --- | --- |
| 202 | task accepted and queued |
| 400 | malformed JSON, unknown fields, trailing data |
| 413 | body larger than 1 MiB |
| 422 | valid JSON, invalid order (empty items, quantity < 1, ...) |
| 503 | queue full (with `Retry-After: 1`) or server shutting down |

Errors look like `{"error":"..."}`.

### GET /tasks/{id}

```bash
curl localhost:8080/tasks/task-4F3K2...
```

```json
{
  "id": "task-4F3K2...",
  "status": "completed",
  "result": {
    "item_count": 2,
    "subtotal_cents": 1000,
    "discount_cents": 0,
    "tax_cents": 120,
    "total_cents": 1120
  }
}
```

Statuses: `queued`, `processing`, `completed`, `failed`, `canceled`, `timed_out`. Failed, canceled and timed-out tasks have an `error` field and no `result`. An unknown id returns 404.

## How the API uses the worker pool

`POST /tasks` decodes and validates the order, stores a task with status `queued`, and calls `Pool.Submit`, which does a non-blocking send of the task id into the bounded channel. The handler then returns 202 immediately. If the channel is full, Submit returns `ErrQueueFull`, the task is removed from the store, and the client gets 503. Worker goroutines read ids from the channel, mark the task `processing`, run the processor, and store the outcome. Handlers never process orders themselves. The store is guarded by a `sync.RWMutex`, and `GET` returns a copy of the task.

## Cancellation and timeouts

- Every task runs with `context.WithTimeout(poolContext, task-timeout)`. If the deadline passes, the processor returns `context.DeadlineExceeded` and the task becomes `timed_out`.
- The pool owns a base context that is separate from any HTTP request. The request context is used only in `Submit`, to skip submission if the client is already gone, so a client disconnect never cancels an accepted task.
- If the shutdown deadline expires, the pool cancels the base context. In-flight tasks end as `canceled`, and queued tasks are marked `canceled` as soon as a worker picks them up. A canceled or timed-out task is never marked `completed`.

## Graceful shutdown

On SIGINT or SIGTERM, `Run` does the following with one shared `-shutdown-timeout` deadline:

1. `pool.Close()` stops new submissions (they get `ErrClosed` and a 503) and closes the queue under a lock, so a concurrent `Submit` cannot panic.
2. `http.Server.Shutdown` stops the listener and waits for in-flight requests.
3. `pool.Wait` lets workers finish every accepted task and exit.
4. If the deadline expires first, remaining tasks are canceled, workers are still waited for, and `Run` returns an error wrapping `context.DeadlineExceeded`. The process exits with status 1.

## Tests

```bash
gofmt -l .
go vet ./...
go test ./...
go test -race ./...
```
