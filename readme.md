# DAG Scheduler

A lightweight Go-based DAG execution engine with:
- dependency-aware task scheduling (cycle detection, cascading failure skips),
- Critical-Path / SJF priorities with priority aging,
- one worker pool shared by all DAGs, with lock-free per-worker queues and work stealing,
- resource-aware dispatch (CPU + memory) with backfilling,
- WAL-based crash recovery (resubmit the same DAG id to resume),
- graceful shutdown,
- basic runtime metrics.

Run the tests with `go test -race ./...`.

## Run

```bash
go run ./cmd/engine
```

Server starts on `:6969`.

## API

### `POST /submit`
Submit a DAG as JSON: `{"id": "<dag id>", "tasks": [...]}` (see `tests/test1.json`).

Task format:

```json
{
  "id": "Task_A",
  "command": "echo 'Running A'",
  "dependencies": [],
  "cpu_cost": 20,
  "mem_cost": 512
}
```

Quick test:

```bash
curl -X POST http://localhost:6969/submit \
  -H "Content-Type: application/json" \
  --data-binary @tests/test1.json
```

### `GET /metrics`
Returns current aggregate metrics:
- `total_dags_completed`
- `total_tasks_processed`
- `average_queue_wait_ms`
- `average_makespan_ms`
- `cpu_utilization_pct`
- `mem_utilization_pct`

```bash
curl http://localhost:6969/metrics
```

## Notes

- Scheduler currently uses `CRITICAL_PATH` policy in the API server.
- Worker behavior is simulated:
  - `command: "fail"` -> task fails
  - `command: "panic"` -> worker panic is captured as failure
  - `command: "sleep 2s"` -> simulated success after that duration
  - any other command -> simulated success after 500ms
- Tasks whose cost exceeds the engine capacity (100 CPU, 1024 MEM) are rejected with 400.
- Example DAGs are in `examples/` and `tests/test1.json`.
