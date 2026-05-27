# Detail Plan: Changing from Binary sFlow to JSON Ingestion

## 1. Modify Header (`include/ndt_core/collection/FlowLinkUsageCollector.hpp`)

We need to add a new declaration for the JSON handler inside the `FlowLinkUsageCollector` class.

```cpp
public:
    // ... existing headers
    void handleAggregatedSFlowJson(const nlohmann::json& payload);
```

---

## 2. Update UDP Receiver (`src/ndt_core/collection/FlowLinkUsageCollector.cpp`)

To ingest over the existing UDP socket natively, we intercept the byte buffer in `handlePacket`. If the packet starts with `{` or `[`, we treat it as JSON and bypass the binary un-offset logic.

### 2.1 Update `handlePacket`

```cpp
void FlowLinkUsageCollector::handlePacket(char* buffer, size_t len)
{
    if (buffer == nullptr) return;
    
    // Incept JSON requests over UDP by checking for JSON brackets
    if (len > 0 && (buffer[0] == '{' || buffer[0] == '['))
    {
        try {
            std::string jsonStr(buffer, len);
            nlohmann::json payload = nlohmann::json::parse(jsonStr);
            handleAggregatedSFlowJson(payload);
        } catch (const nlohmann::json::parse_error& e) {
            SPDLOG_LOGGER_ERROR(Logger::instance(), "JSON parsing error: {}", e.what());
        }
        return;
    }

    // ... (Keep existing Version 5 binary extraction below for backwards compatibility)
```

---

## 3. Implement the JSON Handler Native Logic

Create `FlowLinkUsageCollector::handleAggregatedSFlowJson(const nlohmann::json& payload)` in `FlowLinkUsageCollector.cpp` to port over the exact calculations.

### 3.1 FlowLinkUsageCollector::handleAggregatedSFlowJson Loop Structure

```cpp
void FlowLinkUsageCollector::handleAggregatedSFlowJson(const nlohmann::json& payload)
{
    int64_t now = utils::getCurrentTimeMillisSteadyClock();

    // 1. Handle Counter Samples
    if (payload.contains("counter_samples") && payload["counter_samples"].is_array())
    {
        for (const auto& sample : payload["counter_samples"])
        {
            // The JSON agent_ip might be a string (e.g. "10.0.0.1"), so we convert it
            uint32_t agentIp = utils::ipStringToUint32(sample.value("agent_ip", ""));
            uint32_t interfaceIndex = sample.value("interface_index", 0);
            uint64_t interfaceSpeed = sample.value("interface_speed", 0ULL);
            uint64_t inputOctets = sample.value("input_octets", 0ULL);
            uint64_t outputOctets = sample.value("output_octets", 0ULL);

            std::pair<uint32_t, uint32_t> agentIpAndPort(agentIp, interfaceIndex);
            
            uint64_t leftIn = 0, leftOut = 0;
            bool shouldUpdateTopo = false;

            {
                std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
                auto& st = m_counterReports[agentIpAndPort];
                int64_t interval = (now - st.lastReportTimestampInMilliseconds) / 1000;

                if (interval > 0 && st.lastReportTimestampInMilliseconds != 0)
                {
                    uint64_t avgIn = 0, avgOut = 0;
                    if (inputOctets >= st.lastReceivedInputOctets) {
                        avgIn = (inputOctets - st.lastReceivedInputOctets) * 8 / interval;
                    }
                    if (outputOctets >= st.lastReceivedOutputOctets) {
                        avgOut = (outputOctets - st.lastReceivedOutputOctets) * 8 / interval;
                    }

                    leftIn = (avgIn > interfaceSpeed) ? 0 : (interfaceSpeed - avgIn);
                    leftOut = (avgOut > interfaceSpeed) ? 0 : (interfaceSpeed - avgOut);
                    shouldUpdateTopo = true;
                }

                st.lastReportTimestampInMilliseconds = now;
                st.lastReceivedInputOctets = inputOctets;
                st.lastReceivedOutputOctets = outputOctets;
            }

            if (shouldUpdateTopo)
            {
                std::unique_lock<std::shared_mutex> lk(m_topologyMutex);
                m_topologyAndFlowMonitor->updateLinkInfo(agentIpAndPort, leftIn, leftOut, interfaceSpeed);
            }
        }
    }

    // 2. Handle Flow Samples
    if (payload.contains("flow_samples") && payload["flow_samples"].is_array())
    {
        for (const auto& flowMap : payload["flow_samples"])
        {
            uint32_t srcIp = flowMap.value("src_ip", 0);
            uint32_t dstIp = flowMap.value("dst_ip", 0);
            uint16_t srcPort = flowMap.value("src_port", 0);
            uint16_t dstPort = flowMap.value("dst_port", 0);
            uint8_t protocol = flowMap.value("protocol", 0);

            // Construct Key
            sflow::FlowKey key = {};
            if (protocol != 1) { // TCP / UDP
                key = {srcIp, dstIp, srcPort, dstPort, protocol, 0, 0};
            } else { // ICMP (use dstPort as placeholder for icmp if not fully aggregated)
                // Note: The structure in the Plan.md JSON doesn't expose icmpTypes explicitly
                // The implementation can map src_port/dst_port or fallback dynamically.
                key = {srcIp, dstIp, 0, 0, protocol, static_cast<uint16_t>(srcPort), static_cast<uint16_t>(dstPort)}; 
            }

            if (flowMap.contains("agent") && flowMap["agent"].is_array())
            {
                for (const auto& agentData : flowMap["agent"])
                {
                    uint32_t agentIp = agentData.value("aip", 0);
                    uint16_t inputPort = agentData.value("in_if", 0);
                    uint16_t outputPort = agentData.value("out_if", 0);
                    uint32_t frameLength = agentData.value("frame_length", 0);
                    uint32_t samplingRate = agentData.value("sampling_rate", 1000);
                    uint8_t tcpFlag = agentData.value("tcp_flag", 0);

                    if (m_mode == utils::MININET) {
                        inputPort = m_ifIndexToOfportMap[inputPort];
                        outputPort = m_ifIndexToOfportMap[outputPort];
                        
                        std::unique_lock<std::shared_mutex> lk(m_counterReportsMutex);
                        m_counterReports[std::make_pair(agentIp, static_cast<uint32_t>(inputPort > 0 ? inputPort : outputPort))]
                            .inputByteCountOnALinkMultiplySampingRate += uint64_t(frameLength) * samplingRate;
                    }

                    bool isIngress = (inputPort != 0);
                    uint32_t relevantPort = isIngress ? inputPort : outputPort;
                    sflow::AgentKey agentKey = {agentIp, relevantPort};

                    bool isAckPacket = (tcpFlag & 0x10) != 0; // Check ACK Bit if mapped
                    bool isPureAck = false;
                    if (protocol == 6 && isAckPacket && frameLength < 80) { // PURE_ACK_SIZE_THRESHOLD
                        isPureAck = true;
                    }

                    // Protect global flow table interactions
                    std::unique_lock<std::shared_mutex> lk(m_flowInfoTableMutex);
                    auto& info = m_flowInfoTable[key];

                    info.isAck = isAckPacket;
                    info.isPureAck = isPureAck;
                    info.endTime = utils::getCurrentTimeMillisSystemClock();

                    auto& stats = info.agentFlowStats[agentKey];
                    stats.samplingRate = samplingRate;

                    if (isIngress) {
                        stats.ingressByteCountCurrent += uint64_t(frameLength);
                        stats.ingresspacketCountCurrent += 1;
                    } else {
                        stats.egressByteCountCurrent += uint64_t(frameLength);
                        stats.egresspacketCountCurrent += 1;
                    }

                    // Push the sliding window ExtractedSFlowData
                    stats.packetQueue.push({frameLength, utils::getCurrentTimeMillisSteadyClock()});
                }
            }
        }
    }
}
```

---

## 4. Considerations During Refactoring

1.  **ICMP Mapping:** The original binary unpacked ICMP Type / Code into the `data` chunk differently from UDP/TCP ports. In the JSON structure provided in the Plan, it assumes `src_port` and `dst_port` are used strictly. If ICMP applies, ensure the packet aggregation tool sends the `ICMP Type` under `src_port` and `ICMP Code` under `dst_port` or modify JSON schema adding `"icmp_type"` and `"icmp_code"`.
2.  **`ExtractedSFlowData` Type Match:** `packetQueue.push()` explicitly takes a struct of `{frameLength, timestamp}` matching `struct ExtractedSFlowData`.
3.  **Thread Safety:** Keep using your scoped locking mechanisms (`m_counterReportsMutex` and `m_flowInfoTableMutex`) across iterating JSON arrays, to not race background calculation threads (`calAvgFlowSendingRatesPeriodically`).