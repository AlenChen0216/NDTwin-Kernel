# Declare JSON Handler in FlowLinkUsageCollector

## Goal

Add a public `FlowLinkUsageCollector` entry point for aggregated sFlow JSON payloads.

## Files

- `include/ndt_core/collection/FlowLinkUsageCollector.hpp`

## Atomic Sub-Tasks

- [ ] Ensure `nlohmann::json` is visible to the header through the existing include path or a new required include.
- [ ] Add `void handleAggregatedSFlowJson(const nlohmann::json& payload);` to the public section of `FlowLinkUsageCollector`.
- [ ] Keep the existing binary packet handling declarations unchanged.
- [ ] Build or compile-check the header after adding the declaration.

## Acceptance Criteria

- [ ] Code that includes `FlowLinkUsageCollector.hpp` can reference `handleAggregatedSFlowJson`.
- [ ] Existing binary ingestion APIs remain available.

