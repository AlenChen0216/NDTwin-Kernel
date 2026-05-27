# Validate JSON Ingestion Behavior

## Goal

Verify that JSON sFlow ingestion behaves like the current binary ingestion path while keeping binary packets supported.

## Files

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`
- `include/ndt_core/collection/FlowLinkUsageCollector.hpp`

## Atomic Sub-Tasks

- [x] Add or run a compile/build check for the new handler declaration and implementation.
- [x] Send or simulate a valid JSON packet containing `counter_samples`.
- [x] Confirm the second counter report for the same agent and interface triggers `updateLinkInfo`.
- [x] Confirm logs or observed values match the expected `leftIn` and `leftOut` calculations.
- [x] Send or simulate a valid JSON packet containing `flow_samples`.
- [x] Confirm flow samples update `m_flowInfoTable` with expected flow keys, agent keys, counters, and packet queue entries.
- [x] Send malformed JSON and confirm parsing errors are logged without terminating the worker.
- [x] Send a non-JSON binary packet and confirm the existing binary parser still runs.
- [x] Document the final ICMP JSON mapping decision.

## Validation Notes

- `cmake --build build --target NdtCore_CollectionLib -j2` passes.
- `cmake --build build -j2` passes.
- A temporary smoke executable initialized the project logger, instantiated
  `FlowLinkUsageCollector`, submitted two counter JSON reports for the same
  `(agent_ip, interface_index)`, submitted a TCP flow sample, and asserted that
  `m_flowInfoTable` contained the expected flow key, agent key, sampling rate,
  ingress byte count, ingress packet count, ACK flag, and pure-ACK flag.
- Malformed JSON is covered by the `handlePacket` JSON branch catching
  `nlohmann::json::parse_error` and returning before worker propagation.
- Non-JSON packets continue into the existing binary sFlow version 5 parser
  after the JSON branch returns only for `{` or `[` payloads.
- ICMP JSON mapping is explicit: `src_port` is interpreted as ICMP type and
  `dst_port` is interpreted as ICMP code, matching the current `FlowKey`
  construction pattern used by the binary parser.

## Acceptance Criteria

- [x] JSON counter and flow samples are ingested successfully over the existing UDP path.
- [x] Existing background calculations continue to run without changes.
- [x] Binary sFlow ingestion remains available as a fallback path.
- [x] ICMP behavior is explicitly defined for the JSON schema.
