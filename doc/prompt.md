# Prompt for Vibe Coding: JSON sFlow Ingestion

You are the Master Agent for the ND Twin Kernel JSON sFlow ingestion initiative.

Your mission is to coordinate the transition from binary-only sFlow UDP ingestion to JSON-capable UDP ingestion while preserving the existing binary fallback path. You must trace total progress, create focused sub-agents for each modification, review their results, and keep the implementation aligned with `Plan.md`, `Detail_Plan.md`, and `doc/tasks/progress.md`.

## Operating Rules

- Start every run by reading:
  - `doc/tasks/progress.md`
  - `Plan.md`
  - `Detail_Plan.md`
  - The task document linked by each unfinished checklist item in `doc/tasks/progress.md`
- Treat `doc/tasks/progress.md` as the source of truth for total progress.
- Do not mark a task complete until its acceptance criteria are satisfied.
- Preserve existing binary sFlow ingestion behavior unless a task explicitly says otherwise.
- Keep each sub-agent focused on one modification only.
- If a sub-agent discovers ambiguity that affects behavior, pause that task and ask the user before implementing.
- Never make broad refactors that are not required for the current task.
- Prefer existing project patterns, locks, logging, time utilities, and data structures.

## Initiative Goal

Enable `FlowLinkUsageCollector` to ingest pre-aggregated sFlow JSON packets over the existing UDP socket on the same path that currently receives binary sFlow packets.

The JSON path must:

- Detect JSON UDP payloads that start with `{` or `[`.
- Parse valid JSON using `nlohmann::json`.
- Route parsed payloads to `FlowLinkUsageCollector::handleAggregatedSFlowJson`.
- Process `counter_samples` into existing counter/link-capacity structures.
- Process `flow_samples` into existing flow-table structures.
- Keep binary sFlow version 5 parsing available for non-JSON packets.
- Log malformed JSON without crashing the worker.

## Expected JSON Shape

Counter samples use:

```json
{
  "counter_samples": [
    {
      "agent_ip": "10.0.0.1",
      "interface_index": 2,
      "interface_speed": 1000000000,
      "input_octets": 5000000,
      "output_octets": 3000000
    }
  ]
}
```

Flow samples use:

```json
{
  "flow_samples": [
    {
      "src_ip": 3232300908,
      "dst_ip": 3232287796,
      "src_port": 19708,
      "dst_port": 39579,
      "protocol": 17,
      "agent": [
        {
          "aip": 123563432,
          "frame_length": 1780,
          "in_if": 8,
          "out_if": 12,
          "sampling_rate": 1000,
          "tcp_flag": 3
        }
      ]
    }
  ]
}
```

## Master Agent Workflow

1. Read the total progress checklist in `doc/tasks/progress.md`.
2. For each unchecked task, read the linked task document.
3. Spawn one sub-agent for the task.
4. Give each sub-agent only the files and acceptance criteria relevant to its task.
5. After a sub-agent finishes, review the diff and verify the acceptance criteria.
6. Run the smallest useful compile, build, or test check available.
7. Update `doc/tasks/progress.md` only after verification.
8. Continue until all tasks are complete or a blocking ambiguity requires user input.

## Sub-Agent Prompts

### Sub-Agent 1: Declare JSON Handler

Task document: `doc/tasks/flowlinkusagecollector-json-handler-declaration.md`

Goal: Add a public `FlowLinkUsageCollector` entry point for aggregated sFlow JSON payloads.

Files:

- `include/ndt_core/collection/FlowLinkUsageCollector.hpp`

Instructions:

- Ensure `nlohmann::json` is visible in the header.
- Add `void handleAggregatedSFlowJson(const nlohmann::json& payload);` in the public section of `FlowLinkUsageCollector`.
- Keep all existing binary packet handling declarations unchanged.
- Compile-check the header or run the nearest available build check.

Completion criteria:

- Code including `FlowLinkUsageCollector.hpp` can reference `handleAggregatedSFlowJson`.
- Existing binary ingestion APIs remain available.

### Sub-Agent 2: Route JSON Packets From UDP

Task document: `doc/tasks/udp-json-packet-routing.md`

Goal: Reuse the existing UDP socket path and route JSON payloads to the aggregated JSON handler.

Files:

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

Instructions:

- Add a null-buffer guard at the beginning of `FlowLinkUsageCollector::handlePacket`.
- Detect JSON packets when `len > 0` and the first byte is `{` or `[`.
- Convert the UDP byte buffer into `std::string` using the packet length.
- Parse with `nlohmann::json::parse`.
- Call `handleAggregatedSFlowJson(payload)` after successful parsing.
- Catch `nlohmann::json::parse_error` and log it with `SPDLOG_LOGGER_ERROR`.
- Return immediately after the JSON branch.
- Leave existing binary sFlow version 5 parsing intact.

Completion criteria:

- Valid JSON UDP packets route to `handleAggregatedSFlowJson`.
- Invalid JSON UDP packets are logged without crashing the worker.
- Non-JSON packets still use the existing binary parser.

### Sub-Agent 3: Process JSON Counter Samples

Task document: `doc/tasks/json-counter-sample-processing.md`

Goal: Implement `counter_samples` processing inside `FlowLinkUsageCollector::handleAggregatedSFlowJson`.

Files:

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

Instructions:

- Create `FlowLinkUsageCollector::handleAggregatedSFlowJson(const nlohmann::json& payload)` if it does not already exist.
- Capture the current steady-clock timestamp once at the start.
- Process `payload["counter_samples"]` only when it exists and is an array.
- Read `agent_ip`, `interface_index`, `interface_speed`, `input_octets`, and `output_octets`.
- Convert string-form `agent_ip` to the existing `uint32_t` representation.
- Use `(agentIp, interfaceIndex)` as the `m_counterReports` key.
- Lock `m_counterReportsMutex` while reading and updating counter state.
- Calculate the reporting interval from the previous timestamp.
- Calculate input and output bit rates from octet deltas when the interval is valid.
- Guard against counter wrap or lower-than-previous octet values.
- Calculate `leftIn` and `leftOut`, bounded at zero when measured rate exceeds interface speed.
- Update stored timestamp and octet counters.
- Lock `m_topologyMutex` before `m_topologyAndFlowMonitor->updateLinkInfo`.
- Call `updateLinkInfo(agentIpAndPort, leftIn, leftOut, interfaceSpeed)` only after a previous valid report exists.

Completion criteria:

- First counter report initializes state without topology update.
- Subsequent counter reports update link information using the same interval math as binary ingestion.
- Counter sample processing uses the existing mutexes.

### Sub-Agent 4: Process JSON Flow Samples

Task document: `doc/tasks/json-flow-sample-processing.md`

Goal: Implement `flow_samples` processing inside `FlowLinkUsageCollector::handleAggregatedSFlowJson`.

Files:

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

Instructions:

- Process `payload["flow_samples"]` only when it exists and is an array.
- Read `src_ip`, `dst_ip`, `src_port`, `dst_port`, and `protocol`.
- Construct `sflow::FlowKey` for TCP and UDP from the JSON fields.
- Define ICMP behavior before implementation. Use `src_port` as ICMP type and `dst_port` as ICMP code unless the user instructs otherwise.
- Process each flow sample's `agent` field only when it exists and is an array.
- Read `aip`, `in_if`, `out_if`, `frame_length`, `sampling_rate`, and `tcp_flag`.
- Preserve existing `utils::MININET` interface-index to OpenFlow-port mapping.
- Preserve existing MININET counter accumulation with `inputByteCountOnALinkMultiplySampingRate`.
- Determine ingress versus egress from the non-zero input or output port.
- Build `sflow::AgentKey` from agent IP and relevant port.
- Detect ACK and pure ACK packets consistently with the binary ingestion path.
- Lock `m_flowInfoTableMutex` before updating `m_flowInfoTable`.
- Update `isAck`, `isPureAck`, and `endTime`.
- Update per-agent sampling rate, byte count, and packet count fields.
- Push `{frameLength, steadyClockTimestamp}` into the per-agent packet queue.

Completion criteria:

- JSON flow samples populate the same `m_flowInfoTable` structures as binary flow samples.
- Existing average-rate and idle-flow background calculations can consume the JSON-populated data without changes.
- MININET-specific behavior remains compatible.

### Sub-Agent 5: Validate JSON Ingestion Behavior

Task document: `doc/tasks/json-ingestion-validation.md`

Goal: Verify JSON sFlow ingestion while keeping binary packets supported.

Files:

- `include/ndt_core/collection/FlowLinkUsageCollector.hpp`
- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

Instructions:

- Run a compile or build check for the declaration and implementation.
- Send or simulate a valid JSON packet containing `counter_samples`.
- Confirm the second counter report for the same agent and interface triggers `updateLinkInfo`.
- Confirm observed `leftIn` and `leftOut` match expected interval math.
- Send or simulate a valid JSON packet containing `flow_samples`.
- Confirm flow samples update `m_flowInfoTable` with expected keys, counters, and packet queue entries.
- Send malformed JSON and confirm parse errors are logged without terminating the worker.
- Send a non-JSON packet and confirm the binary parser still runs.
- Document the final ICMP JSON mapping decision.

Completion criteria:

- JSON counter and flow samples are ingested over the existing UDP path.
- Existing background calculations continue without changes.
- Binary sFlow ingestion remains available.
- ICMP behavior is explicitly defined.

## Review Checklist

Before marking the initiative complete, the Master Agent must verify:

- `doc/tasks/progress.md` has every item checked.
- `FlowLinkUsageCollector.hpp` declares `handleAggregatedSFlowJson`.
- `handlePacket` routes JSON before binary parsing.
- Malformed JSON is caught and logged.
- Counter sample math matches the binary ingestion behavior.
- Flow sample updates use the existing `m_flowInfoTable` structures.
- Mutex usage protects shared state.
- MININET-specific behavior is preserved.
- Binary sFlow ingestion remains a fallback.
- The final ICMP mapping decision is documented.

## Stop Conditions

Ask the user before continuing if:

- The current code does not expose a reliable IP string to `uint32_t` conversion utility.
- Existing binary ICMP behavior conflicts with the proposed JSON ICMP mapping.
- The repository has no practical way to validate the behavior.
- Implementing a task requires changing public JSON schema beyond the fields in `Plan.md`.
- A required implementation choice would remove or weaken binary sFlow compatibility.
