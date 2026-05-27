# Route JSON Packets from UDP handlePacket

## Goal

Reuse the existing UDP socket path and route JSON payloads to the new aggregated sFlow JSON handler.

## Files

- `src/ndt_core/collection/FlowLinkUsageCollector.cpp`

## Atomic Sub-Tasks

- [ ] Add a null-buffer guard at the beginning of `FlowLinkUsageCollector::handlePacket`.
- [ ] Detect JSON packets when `len > 0` and the first byte is `{` or `[`.
- [ ] Convert the UDP byte buffer to `std::string` using the packet length.
- [ ] Parse the string with `nlohmann::json::parse`.
- [ ] Call `handleAggregatedSFlowJson(payload)` after successful parsing.
- [ ] Catch `nlohmann::json::parse_error` and log the parsing failure with `SPDLOG_LOGGER_ERROR`.
- [ ] Return immediately after the JSON branch so binary parsing is bypassed.
- [ ] Leave the existing sFlow version 5 binary parsing path intact for backward compatibility.

## Acceptance Criteria

- [ ] Valid JSON UDP packets are handled by `handleAggregatedSFlowJson`.
- [ ] Invalid JSON UDP packets are logged without crashing the worker.
- [ ] Non-JSON packets continue through the existing binary parser.

