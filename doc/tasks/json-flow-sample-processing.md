# Process JSON Flow Samples

## Goal

Implement the `flow_samples` portion of `FlowLinkUsageCollector::handleAggregatedSFlowJson` by mapping aggregated JSON fields into the existing flow table structures.

## Files

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

## Atomic Sub-Tasks

- [ ] Check that `payload["flow_samples"]` exists and is an array before iterating.
- [ ] Read `src_ip`, `dst_ip`, `src_port`, `dst_port`, and `protocol` from each flow sample.
- [ ] Construct an `sflow::FlowKey` for TCP and UDP using source IP, destination IP, ports, and protocol.
- [ ] Define the ICMP mapping behavior, either by using `src_port` and `dst_port` as type and code or by extending the schema with `icmp_type` and `icmp_code`.
- [ ] Check that each flow sample contains an `agent` array before iterating agent records.
- [ ] Read `aip`, `in_if`, `out_if`, `frame_length`, `sampling_rate`, and `tcp_flag` from each agent record.
- [ ] Preserve existing `utils::MININET` interface-index to OpenFlow-port mapping behavior.
- [ ] Preserve existing MININET counter accumulation behavior using `inputByteCountOnALinkMultiplySampingRate`.
- [ ] Determine ingress versus egress direction from the non-zero input or output port.
- [ ] Build the existing `sflow::AgentKey` from agent IP and relevant port.
- [ ] Detect ACK and pure ACK packets consistently with the binary ingestion path.
- [ ] Lock `m_flowInfoTableMutex` before updating `m_flowInfoTable`.
- [ ] Update `isAck`, `isPureAck`, and `endTime` on the flow info entry.
- [ ] Update per-agent sampling rate, byte count, and packet count fields for ingress or egress direction.
- [ ] Push `{frameLength, steadyClockTimestamp}` into the per-agent packet queue.

## Acceptance Criteria

- [ ] JSON flow samples populate the same `m_flowInfoTable` structures as binary flow samples.
- [ ] Existing average-rate and idle-flow background calculations can consume the JSON-populated data without changes.
- [ ] MININET-specific behavior remains compatible.

