# Process JSON Counter Samples

## Goal

Implement the `counter_samples` portion of `FlowLinkUsageCollector::handleAggregatedSFlowJson` using the same link-capacity calculation behavior as binary sFlow ingestion.

## Files

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

## Atomic Sub-Tasks

- [ ] Add `FlowLinkUsageCollector::handleAggregatedSFlowJson(const nlohmann::json& payload)` if it does not already exist.
- [ ] Capture the current steady-clock timestamp once at the start of the handler.
- [ ] Check that `payload["counter_samples"]` exists and is an array before iterating.
- [ ] Read `agent_ip`, `interface_index`, `interface_speed`, `input_octets`, and `output_octets` from each counter sample.
- [ ] Convert string-form `agent_ip` to the existing `uint32_t` agent IP representation.
- [ ] Build the existing `(agentIp, interfaceIndex)` key used by `m_counterReports`.
- [ ] Lock `m_counterReportsMutex` before reading or updating counter state.
- [ ] Calculate the reporting interval from the previous timestamp.
- [ ] Calculate average input and output bit rates from octet deltas when the interval is valid.
- [ ] Guard against counter wrap or lower-than-previous octet values.
- [ ] Calculate `leftIn` and `leftOut` as remaining capacity bounded at zero when measured rate exceeds interface speed.
- [ ] Update the stored timestamp and octet counters for the sample.
- [ ] Lock `m_topologyMutex` before calling `m_topologyAndFlowMonitor->updateLinkInfo`.
- [ ] Call `updateLinkInfo(agentIpAndPort, leftIn, leftOut, interfaceSpeed)` only when a previous valid report exists.

## Acceptance Criteria

- [ ] First counter report initializes state without producing a topology update.
- [ ] Subsequent counter reports update link information using the same interval math as binary ingestion.
- [ ] Counter sample processing is protected by the existing mutexes.

