# Metrics

A simple metrics system is available to export/retrieve metrics to/from Prometheus.

The metrics system must be enabled via `metrics.enabled`.
If enabled, metrics can be scraped by any Prometheus server through the `/metrics` 
API of every Serverledge node.

If you have a local Serverledge node, you can check that the metrics system is
working without starting a Prometheus server:

	$ curl 127.0.0.1:1323/metrics 

If you start a local Prometheus server, you can browse `http://127.0.0.1:9090`.

## Available metrics

A few metrics are currently updated (see `internal/metrics/metrics.go`).

## Configuration

Relevant configuration options:

- `metrics.prometheus.host`: Prometheus server IP/hostname (for queries)
- `metrics.prometheus.port`: Prometheus server port (for queries)
- `metrics.retriever.interval`: Interval (in seconds) for metrics retrieval from Prometheus

## Live zone dashboard

The monitoring server publishes one snapshot per completed collection round.
Compare revisions only within the same monitoring server `instance_id`.
The `collection` object records duration (including staggered polling), attempted
and failed targets, and whether the round exceeded the configured interval.

- `quality.window_seconds` is the 60-second horizon. `quality.seconds` sums
  elapsed publication intervals with valid worker deltas, clipped to that
  horizon. The initial baseline contributes no time. A partial interval can
  include fewer workers than the inventory. Deltas count in full at publication.
- Scheduling drop ratio divides drops by local decisions, offloads and drops
  combined. Forwarded requests may lead to decisions on multiple workers.
- LB `rejections` combines local rejections and upstream HTTP 429 responses.
  The latter can overlap with worker drops. `lb_errors` uses proxy errors
  including connection failures and upstream timeouts exactly once.
- Host CPU and memory are available only from reporting workers. The dashboard
  hides a host series if the selected range contains no measurements for it.
