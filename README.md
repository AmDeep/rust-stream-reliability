# Rust Stream Reliability

A small non-agent data service: it reads JSON Lines events in one pass,
validates each record, and emits deterministic per-minute rollups. The reader
does not retain raw events, and a configurable series cap bounds aggregation
state.

## Use cases

- Telemetry and application event rollups.
- Validating an ingest boundary before forwarding data.
- A compact reference for streaming, bounded-memory processing.

## Input

Each nonblank line must be a JSON object:

```json
{"occurred_at_ms":61000,"tenant":"payments","metric":"latency_ms","value":82.4}
```

`occurred_at_ms` is a nonnegative Unix timestamp in milliseconds. Tenant and
metric names must be nonblank. Values must be finite numbers.

## Run

```sh
cargo run --locked -- examples/events.jsonl
cat examples/events.jsonl | cargo run --locked -- -
cargo test --locked
```

The output is JSON Lines with one row per `(minute, tenant, metric)` series.
The CLI exits nonzero on malformed or invalid input rather than silently
dropping records.

## Guarantees and limits

- Input is consumed line-by-line; raw input is not retained.
- A series limit prevents unbounded growth from high-cardinality labels.
- Counts use checked increments; non-finite totals are rejected.
- Output ordering is stable to make tests and downstream diffs reproducible.
- This is a local reference program, not a durable queue or a distributed
  exactly-once system.

## Validation

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --locked
```

## Portfolio companions

- [Rust Agent Control Plane](https://github.com/AmDeep/rust-agent-control-plane)
- [Rattle Agent Policy Lab](https://github.com/AmDeep/rattle-agent-policy-lab)
- [Rattle Windowed Stream](https://github.com/AmDeep/rattle-windowed-stream)

