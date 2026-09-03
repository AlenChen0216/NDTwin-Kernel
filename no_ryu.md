# Collector-only mode

Run NDTwin-Kernel without Ryu or the other controller-dependent services:

```bash
./bin/ndtwin_kernel --collector-only --loglevel info
```

This selects `TESTBED` packet-processing semantics without interactive prompts. It uses the configured sFlow receiver backend, starts ten packet workers with a queue capacity of 16,384, listens for sFlow on UDP/6343, and serves the HTTP API on TCP/8000.

The mode starts with an empty in-memory topology and does not load topology, discover paths, or make Ryu requests. Collector, lock, and in-memory topology/path endpoints remain available. Controller-dependent endpoints return HTTP 503 before their request bodies are parsed:

```json
{
  "status": "error",
  "error": "service_unavailable",
  "mode": "collector_only",
  "service": "<service-name>"
}
```

Detected-flow responses include per-agent sampled and estimated packet counters, together with flow-level averages over reporting agents. A stored sampling rate of zero is treated as one. Counters cover the in-memory lifetime of a flow and reset after the existing idle-flow purge.

Use normal startup (without `--collector-only`) for the existing Ryu-integrated deployment.
