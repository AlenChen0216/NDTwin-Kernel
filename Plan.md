# Plan: Transitioning sFlow Ingestion from Binary to JSON

## 1. Overview
Currently, the ND Twin Kernel receives sFlow packets in raw binary format over a UDP socket (`SFLOW_PORT = 6343`). The binary payload is polled, added to concurrency queues, and processed by worker threads (`FlowLinkUsageCollector::workerLoop` -> `handlePacket`).
The existing method unpacks the datagrams at standard binary offsets depending on the vendor (HPE / Brocade) into two major buckets:
*   **Counter Samples:** Uses interface octets to calculate `leftIn` / `leftOut` and updates `TopologyAndFlowMonitor`.
*   **Flow Samples:** Extracts `IP`/`TCP`/`UDP` headers, computes `ExtractedSFlowData`, and populates `m_flowInfoTable`.

**Goal:** Modify the system to receive pre-aggregated sFlow packets as `JSON` structures without rewriting the underlying calculations and link updating logic.

---

## 2. Phase 1: Define the Expected JSON Schema
You'll need the external publisher to send an aggregated format matching the native sFlow offsets the system relies on. A simple representation:

```json
{
  "counter_samples": [
    {
      "agent_ip": "10.0.0.1",
      "interface_index": 2,
      "interface_speed": 1000000000,
      "input_octets": 5000000,
      "output_octets": 3000000
    },
    {
      "agent_ip": "10.0.0.1",
      "interface_index": 3,
      "interface_speed": 1000000000,
      "input_octets": 5000000,
      "output_octets": 3000000
    }
  ],
  "flow_samples": [
       {
            "agent": [
                {
                    "aip": 123563432,
                    "frame_length": 1780,
                    "in_if": 8,
                    "index": 3958,
                    "out_if": 12,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                },
                {
                    "aip": 90009000,
                    "frame_length": 692,
                    "in_if": 3,
                    "index": 19040,
                    "out_if": 6,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                },
                {
                    "aip": 106786216,
                    "frame_length": 859,
                    "in_if": 9,
                    "index": 19900,
                    "out_if": 12,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                }
            ],
            "dst_ip": 3232287796,
            "dst_port": 39579,
            "protocol": 17,
            "src_ip": 3232300908,
            "src_port": 19708
        },
        {
            "agent": [
                {
                    "aip": 90009000,
                    "frame_length": 1083,
                    "in_if": 1,
                    "index": 3984,
                    "out_if": 2,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                },
                {
                    "aip": 157117864,
                    "frame_length": 616,
                    "in_if": 5,
                    "index": 12068,
                    "out_if": 10,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                },
                {
                    "aip": 173895080,
                    "frame_length": 1318,
                    "in_if": 9,
                    "index": 17428,
                    "out_if": 7,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                },
                {
                    "aip": 190672296,
                    "frame_length": 1507,
                    "in_if": 2,
                    "index": 18127,
                    "out_if": 6,
                    "sampling_rate": 1000,
                    "tcp_flag": 3
                }
            ],
            "dst_ip": 3232296294,
            "dst_port": 20447,
            "protocol": 17,
            "src_ip": 3232235524,
            "src_port": 52015
        }
  ]
}
```

---

## 3. Phase 2: Add JSON Ingestion Logic

### A. Implement a new decoding method inside `FlowLinkUsageCollector`

**File to modify:** `include/ndt_core/collection/FlowLinkUsageCollector.hpp`
Add a new method signature:
```cpp
public:
    void handleAggregatedSFlowJson(const nlohmann::json& payload);
```

**File to modify:** `src/ndt_core/collection/FlowLinkUsageCollector.cpp`
Implement the logic by moving the core maths out of the binary unpacker.
1.  **Iterate `counter_samples`:** 
    Lookup `agentIp` and `interfaceIndex` as `agentIpAndPort` inside `m_counterReports`. 
    Run the same interval difference math to get `leftIn` and `leftOut` bandwidth differences. Finally, call `m_topologyAndFlowMonitor->updateLinkInfo(...)`.
2.  **Iterate `flow_samples`:** 
    Extract IP/Ports/Protocol (`src_ip`, `dst_ip`, `src_port`, `dst_port`, `protocol`) directly from the JSON to populate a `sflow::FlowKey`. 
    Then, iterate over the `agent` array inside the flow sample. For each agent entry, map the JSON fields (`aip` to `agentIp`, `in_if` to `inputPort`, `out_if` to `outputPort`, `frame_length`, `tcp_flag`, etc.) into an `sflow::ExtractedSFlowData` object, and call `.push()` on `m_flowInfoTable[...]`.

---

## 4. Phase 3: Setup the Transport mechanism (over UDP)

We will reuse the current UDP socket to ingest the JSON string.
Adapt `handlePacket` to check if the packet is JSON formatted (starts with `{` or `[`).

**File:** `src/ndt_core/collection/FlowLinkUsageCollector.cpp`
```cpp
void FlowLinkUsageCollector::handlePacket(char* buffer, size_t len) {
    if (len > 0 && (buffer[0] == '{' || buffer[0] == '[')) {
        std::string jsonStr(buffer, len);
        nlohmann::json payload = nlohmann::json::parse(jsonStr);
        handleAggregatedSFlowJson(payload);
        return; // Bypass original binary parser
    }
    // ... existing binary parsing (version == 5)
}
```

---

## 5. Phase 4: Validating Calculations

Because the new `handleAggregatedSFlowJson` function reuses identically the calculation structures (`m_counterReports` intervals and `ExtractedSFlowData`), you can rely on the existing background calculation threads:
*   `calAvgFlowSendingRatesPeriodically()`
*   `purgeIdleFlows()`

The only change is extraction efficiency. Once you send Mock JSON streams matching the schema to your ingestion point, you should expect logs printing identical `left_in in SFlow Collector:` traces exactly as they did via binary payload processing. 
After guaranteeing identical behavior, you can safely strip out the raw octet offset extraction arrays into a legacy fallback path if desired.