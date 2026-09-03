# Minimal-change DPDK sFlow receive plan

## 1. Goal and decision

Add an optional DPDK receive backend for sFlow while keeping every parser, worker, calculation, topology update, API, and the current Linux UDP backend intact.

The recommended boundary is the UDP payload queue:

```text
Default backend
Linux UDP socket -> poll/recvmmsg -------------------------+
                                                          |
DPDK backend                                              v
RX burst -> Ethernet/VLAN/IPv4/UDP -> IPv4 reassembly -> Packet queue
                                                               |
                                                               v
                    workerLoop() -> handlePacket() -> binary sFlow or JSON
                                                               |
                                                               v
                    all existing flow/link/topology/API behavior
```

Do not replace `handlePacket()`, `handleAggregatedSFlowJson()`, `workerLoop()`, the per-worker queues, or any downstream state. DPDK must only produce the same byte sequence and length that `recvmmsg()` currently returns: one complete UDP payload.

This is deliberately not a zero-copy redesign. The existing `Packet` copy and worker queues remain the compatibility boundary. Removing that copy would spread `rte_mbuf` ownership into the parsers and workers and would be a much larger, riskier change.

## 2. Current code findings

The receive implementation is localized in the following places:

| Location | Current responsibility | DPDK impact |
| --- | --- | --- |
| `src/ndt_core/collection/FlowLinkUsageCollector.cpp` `run()` | Creates an IPv4 UDP socket, binds port 6343, calls `poll()`/`recvmmsg()`, copies payloads, and round-robins them to worker queues | Add a backend branch and DPDK-only helpers here |
| `FlowLinkUsageCollector.cpp` `workerLoop()` | Removes `Packet` values from a queue and invokes `handlePacket()` | No behavioral change |
| `FlowLinkUsageCollector.cpp` `handlePacket()` | Selects aggregated JSON or binary sFlow v5 parsing | No change |
| `include/ndt_core/collection/FlowLinkUsageCollector.hpp` | Owns receive thread, socket, queues, and counters | Add only opaque DPDK state/helper declarations or a private implementation pointer |
| `src/ndt_core/collection/CMakeLists.txt` and root `CMakeLists.txt` | Builds the collection library | Add an optional `libdpdk` dependency |
| `setting/AppConfig.hpp.example` | Supplies the local build/runtime settings | Add receiver selection and DPDK settings; socket remains the default |
| `src/main.cpp` | Calls `collector->start(20, 4096)` | No change is required if the collector reads `AppConfig`; avoid routing EAL arguments through the existing logger CLI |

Important current semantics to preserve:

- `receivedPacketNumFromSocket` is incremented once for each non-empty sFlow UDP datagram accepted by the receiver, before application-queue admission.
- `droppedPackets` counts failure to enqueue into a full worker queue.
- Queue selection remains the existing atomic round-robin.
- `Packet::data` contains only the UDP payload. It does not contain Ethernet, IP, or UDP headers.
- Both raw binary sFlow and aggregated JSON must reach the unchanged `handlePacket()`.
- `stop()` must still make the RX loop and all workers exit promptly.
- The current socket is `AF_INET`, so first-phase parity is IPv4, not IPv6.

The repository's `in.json` is 6,907 bytes. It fits in UDP but exceeds a normal Ethernet MTU, so it may arrive as IPv4 fragments. The Linux UDP stack currently reassembles those fragments before `recvmmsg()`. A DPDK backend must do the same if it is to preserve JSON ingestion.

## 3. Selected design

### 3.1 Two independent enablement gates

Use both a build-time availability gate and a runtime selection gate:

1. CMake option `NDTWIN_ENABLE_DPDK`, default `OFF`.
2. `AppConfig::USE_DPDK`, default `false`.

Expected behavior:

| CMake DPDK option | `USE_DPDK` | Result |
| --- | --- | --- |
| `OFF` | `false` | Existing socket build and behavior; no DPDK installation is required |
| `ON` | `false` | DPDK-capable binary using the existing socket backend; EAL is not initialized |
| `ON` | `true` | DPDK receiver is used; no UDP socket is opened for port 6343 |
| `OFF` | `true` | Fail at startup with a clear configuration error; never silently fall back |

Silent fallback is unsafe because a NIC bound to `vfio-pci` is no longer available to the Linux socket path.

### 3.2 Keep DPDK types out of the public header

Prefer a private implementation object:

```cpp
struct DpdkState;
std::unique_ptr<DpdkState> m_dpdk;
```

Define `DpdkState` only in `FlowLinkUsageCollector.cpp` inside `#if NDTWIN_HAS_DPDK`. It should own the EAL/device lifecycle data: port ID, mempool, fragment table, death row, configuration, and DPDK-specific counters.

This prevents DPDK headers from leaking into all users of `FlowLinkUsageCollector.hpp` and confines conditional compilation to the receive implementation.

### 3.3 Reuse one enqueue helper

Extract the current copy/count/round-robin block into one small private method, conceptually:

```cpp
bool enqueuePayload(const void* payload, size_t length, size_t numWorkers);
```

It must:

1. Reject zero length and lengths greater than `BUFFER_SIZE`.
2. Increment `receivedPacketNumFromSocket` for a valid target UDP payload.
3. Copy the payload into the existing `Packet` type.
4. Select the existing queue with `m_rr`.
5. Increment `droppedPackets` when `tryPush()` fails while still running.

The socket loop should call this helper instead of carrying its current inline copy. The DPDK loop calls the same helper after it has reconstructed and validated a UDP datagram. This is the only existing logic that should be factored out.

### 3.4 Keep the existing `run()` lifecycle

`run()` should continue to:

1. Normalize worker count and queue capacity.
2. Create the existing queues and worker threads.
3. Invoke exactly one receive loop:
   - the current socket loop when DPDK is disabled;
   - `runDpdkReceiver()` when DPDK is enabled.
4. Set `m_running` false, notify queues, join workers, and clean up the selected backend.

To minimize thread-affinity changes, initialize EAL in the DPDK RX thread after the existing worker threads have been created. That RX thread becomes DPDK's main lcore and is pinned by the configured EAL `-l` argument; the already-created parser workers retain their normal scheduler affinity. All DPDK initialization, RX calls, statistics calls, port shutdown, and EAL cleanup then stay in that one thread.

DPDK EAL may be initialized only once in the process. The supported lifecycle remains the project's existing one-shot `start()` -> `stop()` sequence; hot switching or restarting the DPDK backend in the same process is out of scope.

Add a small startup-result handshake (`std::promise`/`std::future` or a condition variable) so `start()` does not report success until the socket bind or the DPDK EAL/port initialization succeeds. This also prevents an exception escaping the RX `std::thread`, which would terminate the process without a useful startup error.

## 4. DPDK receive path

### 4.1 EAL and device initialization

Use a copied, mutable argument vector built from `AppConfig::DPDK_EAL_ARGS`; prepend a synthetic program name before calling `rte_eal_init()`.

Keep EAL arguments separate from `main()`'s current command-line parser. The project already uses `-l` for logger level, while DPDK uses `-l` for lcores. Passing the same `argc`/`argv` to both would be ambiguous and would let EAL modify arguments the logger later reads.

The example local configuration should look conceptually like this:

```cpp
static constexpr bool USE_DPDK = false;
static constexpr std::string_view DPDK_DEVICE = "0000:02:00.0";
static constexpr std::string_view DPDK_COLLECTOR_IPV4 = "10.10.10.248";
static inline const std::vector<std::string> DPDK_EAL_ARGS = {
    "-l", "2",
    "-n", "4",
    "-a", "0000:02:00.0",
    "--in-memory",
    "--file-prefix=ndtwin"
};
static constexpr uint16_t DPDK_RX_DESCRIPTORS = 1024;
static constexpr uint32_t DPDK_MBUF_COUNT = 16384;
static constexpr uint32_t DPDK_MAX_FRAGMENTED_FLOWS = 1024;
static constexpr uint32_t DPDK_FRAGMENT_TTL_MS = 1000;
static constexpr uint32_t DPDK_MAX_UDP_PAYLOAD = 8192;
```

These are examples, not portable defaults for every host. `AppConfig.hpp.example` must retain `USE_DPDK = false`. Because the real `setting/AppConfig.hpp` is ignored and may already exist, the implementation change must also document that existing local files need the new keys added manually.

Resolve the device by its stable PCI name with `rte_eth_dev_get_port_by_name()` instead of relying on numeric port 0. Reject a missing or duplicated/unexpected device configuration.

Initialization order:

1. `rte_eal_init()`.
2. Confirm the configured Ethernet device is present.
3. Read capabilities with `rte_eth_dev_info_get()`.
4. Create an mbuf pool on the device's NUMA socket with `rte_pktmbuf_pool_create()`.
5. Configure one RX queue and zero TX queues with `rte_eth_dev_configure()`.
6. Adjust/setup RX descriptors with `rte_eth_dev_adjust_nb_rx_tx_desc()` and `rte_eth_rx_queue_setup()`.
7. Enable only supported RX checksum/scatter offloads; never assume a capability. Keep VLAN stripping disabled so the software parser sees the complete L2 layout.
8. Set the desired MTU if it differs from the device default.
9. Start the port with `rte_eth_dev_start()`.
10. Leave promiscuous mode off by default. The configured NIC MAC plus IP/UDP checks are sufficient for a dedicated collector port.
11. Create one IPv4 fragment table and death row owned only by the RX thread.

No TX queue is needed for the selected minimal deployment because address resolution is handled outside this process as described in section 7. Adding an ARP responder would require a TX queue and is intentionally deferred.

### 4.2 Burst loop

Use a small fixed burst, initially 32 to match the current `recvmmsg()` batch size:

```text
while running:
    nb_rx = rte_eth_rx_burst(port, 0, mbufs, 32)
    if nb_rx == 0:
        rte_pause()
        continue

    for each mbuf:
        parse L2/L3 safely
        if fragmented, submit to the fragment table
        when a complete IPv4 packet is available:
            validate IPv4/UDP and destination
            copy only UDP payload through enqueuePayload()
        free the completed/non-fragment mbuf exactly once

    free the fragment death row
    periodically refresh ethdev drop statistics
```

Do not retain an `rte_mbuf` after its UDP payload has been copied to `Packet`.

### 4.3 Safe raw-frame parsing

DPDK returns Ethernet frames, not UDP payloads. The extractor must use bounded reads and network byte order; it must not cast arbitrary, possibly non-contiguous mbuf data and then read past a segment.

Use `rte_pktmbuf_read()` for headers and for the final payload copy. It returns a direct pointer for contiguous bytes and uses the supplied scratch buffer when an mbuf chain is non-contiguous.

The supported first-phase input is:

- Ethernet II;
- zero, one, or two VLAN tags (`802.1Q`/QinQ);
- IPv4, including variable IHL/options;
- UDP destination port 6343;
- the explicitly configured collector destination IPv4 address;
- UDP payload lengths from 1 through the smaller of `BUFFER_SIZE` and the configured/tested DPDK maximum;
- both zero and non-zero IPv4 UDP checksums;
- fragmented IPv4 datagrams after successful reassembly.

Validation order for a complete packet:

1. Ensure each header fits inside `mbuf->pkt_len` before reading it.
2. Walk supported VLAN tags and find the true EtherType/L3 offset.
3. Require IPv4 version 4, IHL >= 20, and total length >= IHL.
4. Require the configured destination IPv4 address and protocol UDP.
5. Before reassembly, validate every received IPv4 header checksum. Honor a definite hardware result and validate in software when status is unknown.
6. If it is a fragment, reassemble it before attempting to read the UDP header. If reassembly completes, restart the structural length/address/protocol checks against the returned mbuf without submitting it to the fragment table again. Mark it as reassembled so the synthetic IPv4 header is not passed through the original-header checksum check a second time.
7. Require UDP destination 6343, UDP length >= 8, and UDP length within the IPv4 total length and mbuf data.
8. For an unfragmented UDP datagram, honor a definite hardware L4 checksum result. For a reassembled datagram or an unknown hardware result, validate a non-zero UDP checksum in software over the complete mbuf chain. IPv4 permits a zero UDP checksum, so accept zero without computing a UDP checksum.
9. Compute `payload_offset = l2_len + ihl + sizeof(rte_udp_hdr)` and `payload_len = udp_length - sizeof(rte_udp_hdr)`.
10. Copy exactly `payload_len` bytes, never Ethernet padding or bytes beyond the UDP length.

The current host uses an Intel 82599. Its DPDK ixgbe documentation notes that IPv4 UDP packets with a zero checksum may be reported as checksum-unknown, so the code must not treat `UNKNOWN` as `BAD`.

Packets for other protocols, addresses, or ports are ordinary filtered traffic. They must be freed but must not increment the sFlow received/drop counters.

### 4.4 IPv4 fragment reassembly

Use the DPDK `rte_ip_frag` library on the single RX thread:

1. Set `mbuf->l2_len` and `mbuf->l3_len` correctly.
2. Detect fragments with `rte_ipv4_frag_pkt_is_fragmented()`.
3. Ensure the L2 and IPv4 headers are contiguous before passing the required pointer into the fragment API. If a scattered fragment does not have contiguous headers, linearize it or reject it cleanly.
4. Pass fragments to `rte_ipv4_frag_reassemble_packet()` with `rte_get_tsc_cycles()`.
5. If it returns null, ownership is with the fragment logic or the fragment was rejected; do not also free that mbuf.
6. If it returns a complete mbuf, restart bounded IPv4/UDP parsing on that returned mbuf.
7. Call `rte_ip_frag_free_death_row()` regularly and expire old entries.
8. Destroy the table only after all retained/death-row mbufs are released.

DPDK sets the reassembled IPv4 header checksum field to zero after changing the total length and fragment flags. This is expected: the original fragment headers were already checked, and this receive-only path must validate the complete UDP checksum in software when it is non-zero.

The table is not thread-safe, which is acceptable because exactly one RX thread/queue owns it. Set a finite flow count and short TTL so incomplete fragment attacks cannot consume the whole mbuf pool.

Size the mbuf pool for the RX descriptors, mempool caches, current burst, and worst permitted fragment occupancy; the example values are a starting point, not a proof of capacity. Reject a configuration whose theoretical fragment retention can consume the entire pool.

DPDK's fragment library has a build-time maximum number of fragments per datagram (`RTE_LIBRTE_IP_FRAG_MAX`, commonly 8). At startup, verify that the configured `DPDK_MAX_UDP_PAYLOAD` can fit within that limit at the configured MTU. With MTU 1500 and IPv4 IHL 20, an 8,192-byte UDP payload needs six fragments and covers the current 6,907-byte fixture. Do not claim 65,535-byte fragmented-datagram parity unless the installed DPDK fragment limit and tests actually provide it.

If production guarantees that every sFlow datagram is below the path MTU, reassembly could be compiled out later, but it must be present for parity with the current 6,907-byte JSON fixture.

### 4.5 Statistics

Preserve the existing public JSON returned by `getReceivedPacket()`:

```json
{"recv_pkts": 0, "drop_pkts": 0}
```

Counter meanings under DPDK:

- `recv_pkts`: complete, non-empty UDP/6343 payloads accepted by the receiver, before worker-queue admission;
- `drop_pkts`: complete payloads that could not enter the selected worker queue.

Periodically call `rte_eth_stats_get()` in the RX thread and log at least:

- `ipackets`;
- `imissed` (hardware drop because RX queues have no room);
- `ierrors`;
- `rx_nombuf` (mbuf allocation failure);
- filtered/malformed/checksum/fragment-timeout counters maintained by the extractor.

For minimal downstream change, `m_sockOvflDrops` may hold `imissed + rx_nombuf` when the DPDK backend is active, but the log label should become backend-neutral (for example `ingress_drop_total`). Do not add filtered non-sFlow frames to `drop_pkts`; the kernel socket never delivered them either.

## 5. Build changes

In the root `CMakeLists.txt`:

```cmake
option(NDTWIN_ENABLE_DPDK "Build the optional DPDK sFlow receiver" OFF)

if(NDTWIN_ENABLE_DPDK)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(DPDK REQUIRED IMPORTED_TARGET libdpdk>=24.11)
endif()
```

In `src/ndt_core/collection/CMakeLists.txt`, after the library exists:

```cmake
if(NDTWIN_ENABLE_DPDK)
    target_compile_definitions(NdtCore_CollectionLib PRIVATE NDTWIN_HAS_DPDK=1)
    target_link_libraries(NdtCore_CollectionLib PRIVATE PkgConfig::DPDK)
endif()
```

Use DPDK's installed `libdpdk.pc` through pkg-config. Do not hard-code individual `rte_*` libraries or PMD libraries.

Build expectations:

```bash
# Existing/default build; must work on a host without DPDK.
cmake -S . -B build -DNDTWIN_ENABLE_DPDK=OFF
cmake --build build -j

# DPDK-capable build.
cmake -S . -B build-dpdk -DNDTWIN_ENABLE_DPDK=ON
cmake --build build-dpdk -j
```

Use DPDK 24.11 LTS as the initial supported/tested baseline. The implementation uses stable ethdev/mbuf APIs, but the exact installed minor release and ixgbe PMD must be recorded in deployment notes.

## 6. Exact code-change map

Keep the patch limited to these tracked files:

1. `CMakeLists.txt`
   - Add the default-off option and conditional pkg-config lookup.
2. `src/ndt_core/collection/CMakeLists.txt`
   - Add the private compile definition and conditional link.
3. `setting/AppConfig.hpp.example`
   - Add the runtime backend flag, PCI name, collector IPv4, EAL args, and bounded DPDK sizing settings.
4. `include/ndt_core/collection/FlowLinkUsageCollector.hpp`
   - Forward-declare private DPDK state and declare the backend/enqueue helpers.
   - Update stale socket-only comments on `start()`/`stop()`.
5. `src/ndt_core/collection/FlowLinkUsageCollector.cpp`
   - Keep current socket code as one branch.
   - Factor the existing enqueue block into `enqueuePayload()`.
   - Add DPDK init, burst receive, frame extraction/reassembly, stats, and cleanup under `#if NDTWIN_HAS_DPDK`.
   - Add startup readiness/error propagation.
6. `README.md` or a new deployment document during implementation
   - Add build, NIC bind, address-resolution, launch, and rollback commands.

Do not create new parser classes, change `Packet`, replace the worker queues, alter `handlePacket()`, or touch topology/routing/HTTP modules for this feature.

If the DPDK block makes `FlowLinkUsageCollector.cpp` materially harder to review, one optional new private source file (`DpdkSFlowReceiver.cpp`) is acceptable, but it must communicate only complete UDP payloads back to the collector. This is an organizational choice, not an architectural change.

## 7. Host and network deployment

### 7.1 Current machine observations

Read-only inspection on 2026-08-23 found:

| Purpose | Interface | Address/device | Current driver |
| --- | --- | --- | --- |
| Likely sFlow ingress candidate | `enp2s0` | `10.10.10.248/32`, PCI `0000:02:00.0`, Intel 82599, MAC `00:0a:cd:3b:18:42` | `ixgbe` |
| Management/default route | `enp7s0` | `10.10.10.250/25`, default via `10.10.10.249`, PCI `0000:07:00.0` | `igc` |

The Intel 82599 is supported by DPDK's ixgbe PMD. `libdpdk.pc` was not installed in the current environment at inspection time.

Recheck all values before deployment. Never bind `enp7s0`/`0000:07:00.0` to DPDK: doing so would remove the management/default-route interface and could break the kernel's HTTP, SSH, simulation-server, and controller traffic.

### 7.2 Direct-PMD deployment requirement

For a direct hardware PMD, bind only the dedicated sFlow PCI function to `vfio-pci`:

```bash
sudo modprobe vfio-pci
sudo dpdk-devbind.py --status
sudo dpdk-devbind.py --bind=vfio-pci 0000:02:00.0
```

Use IOMMU-backed VFIO. Do not select unsafe no-IOMMU or UIO mode as the normal deployment.

Binding removes `enp2s0` from the Linux network stack, including its IP configuration and ARP handling. A receive-only DPDK application will not answer ARP. The smallest-change deployment therefore requires a static neighbor/ARP entry on the directly connected exporter or last-hop router mapping the collector IPv4 address to the DPDK NIC's hardware MAC. Confirm this before redirecting sFlow.

If static neighbor configuration is not operationally acceptable, choose one of these explicitly instead of quietly adding scope:

1. Use a dedicated SR-IOV VF for DPDK while retaining the management PF, if the network and 82599 setup support the desired traffic steering.
2. Add a small ARP responder and one DPDK TX queue as a separately reviewed feature.
3. Use the DPDK AF_PACKET PMD for functional development while leaving the NIC kernel-bound. This proves ethdev integration but does not provide full kernel-bypass performance.
4. Use AF_XDP plus a reviewed custom XDP program that redirects only UDP/6343 and passes ARP/other traffic to the kernel. This is a different deployment and test scope.

The direct ixgbe/vfio path with a dedicated ingress function and static neighbor entry is the selected production path because it changes the application least.

### 7.3 Hugepages and permissions

Reserve hugepages before launching the DPDK backend and give the process access to the VFIO group and hugepage resources. Exact allocation depends on the mbuf count and NUMA placement; validate with `dpdk-hugepages.py --show` rather than copying a large arbitrary reservation.

Example setup:

```bash
sudo dpdk-hugepages.py --reserve 1G
sudo dpdk-devbind.py --status
```

The selected EAL example uses `--in-memory` because NDTwin does not use DPDK multi-process sharing. Permissions for VFIO and locked memory still need to be configured correctly.

### 7.4 Rollback

Stop NDTwin before rebinding the device. Restore the kernel driver and then reapply the host's normal network configuration:

```bash
sudo dpdk-devbind.py --bind=ixgbe 0000:02:00.0
sudo dpdk-devbind.py --status
```

Restore the interface address through the host's actual network manager/configuration source, not an undocumented one-off `ip addr` command. Remove the static neighbor entry only after the kernel interface can answer ARP again.

## 8. Shutdown and failure handling

DPDK shutdown order in the RX thread:

1. Observe `m_running == false` and leave the burst loop.
2. Free any locally held burst mbufs.
3. Expire/free the fragment table and death row.
4. Read/log final ethdev statistics.
5. Call `rte_eth_dev_stop()` and `rte_eth_dev_close()`.
6. Free the mbuf pool only after the port and fragment state no longer own mbufs.
7. Complete the existing queue notification and worker join path.
8. Call `rte_eal_cleanup()` only after the last DPDK API use.

Every partially completed initialization step needs matching conditional cleanup. Error messages must include the failed API, DPDK error text, PCI device, and requested queue/descriptor value.

On startup failure, propagate the error to `start()` and leave no maintenance threads running. On an unrecoverable runtime RX/device failure, set `m_running` false, wake workers, log the final device stats, and clean up. Do not switch to the socket backend in the same process.

## 9. Validation plan

### 9.1 Build/fallback tests

- Configure and build with `NDTWIN_ENABLE_DPDK=OFF` on a machine without DPDK.
- Run with `USE_DPDK=false`; confirm UDP/6343 binding, binary sFlow, JSON sFlow, and clean SIGINT shutdown remain unchanged.
- Configure/build with DPDK on and run the same binary with `USE_DPDK=false`; verify EAL is not initialized and no hugepages or VFIO device are required.
- Set `USE_DPDK=true` in a non-DPDK build and verify a clear startup failure.

### 9.2 Extractor unit tests

Construct mbufs or captured frames for:

- untagged IPv4/UDP/6343;
- one VLAN tag and QinQ;
- IPv4 options (IHL > 5);
- binary sFlow payload;
- aggregated JSON payload;
- zero UDP checksum;
- valid and invalid non-zero checksums;
- wrong collector IP, wrong UDP port, TCP, IPv6, ARP, and truncated headers;
- UDP length smaller than 8, larger than IP length, and Ethernet padding after UDP;
- a multi-segment mbuf where the UDP payload crosses segment boundaries.

Assert that successful cases enqueue byte-for-byte identical UDP payloads and that all mbufs are freed exactly once.

### 9.3 Fragment tests

- Send the repository's 6,907-byte `in.json` as IPv4 fragments at MTU 1500 and confirm it reaches `handleAggregatedSFlowJson()` once.
- Test out-of-order fragments, duplicate fragments, a missing final fragment, timeout, and table-capacity pressure.
- Confirm incomplete fragments never increment `recv_pkts` and their mbufs are eventually released.
- Confirm a normal unfragmented binary sFlow datagram takes the fast path.

### 9.4 Hardware integration

Before starting NDTwin:

1. Run DPDK `testpmd` RX-only on the chosen PCI function to prove VFIO, hugepages, link, and the ixgbe PMD independently.
2. Verify the static neighbor entry and send UDP/6343 from another host. A localhost `send.py` test does not exercise a NIC bound to DPDK.
3. Stop `testpmd`, start NDTwin, and verify the configured MAC/link and startup log.

Then verify:

- binary switch-exported sFlow updates the same flow/link data and API responses as the socket backend;
- aggregated JSON produces the same flow keys, counters, sampling rates, and topology updates;
- `/ndt/get_received_pkts` preserves its response schema and counts;
- HTTP, SSH, Ryu/controller, simulation server, and shutdown traffic continue on the management NIC;
- `imissed`, `rx_nombuf`, application queue drops, malformed drops, and fragment timeouts are visible under load;
- repeated SIGINT shutdowns do not hang, double-free, or leave the port busy.

### 9.5 Performance comparison

Measure socket and DPDK backends with the same sFlow datagram mix and worker count:

- accepted datagrams/second;
- NIC `ipackets` versus complete `recv_pkts`;
- hardware/mempool/application drops;
- RX-core utilization;
- queue occupancy/drop rate;
- end-to-end time until flow/link state becomes visible.

DPDK may move the bottleneck to the existing 64 KiB `Packet` initialization/copy, mutex-backed queues, or JSON parsing. Record that result; do not optimize those components in the initial DPDK patch.

## 10. Acceptance criteria

Implementation is complete only when all of the following are true:

- Default configuration builds and runs without DPDK and uses the unchanged Linux UDP backend.
- A DPDK-capable build can select either backend.
- DPDK mode receives UDP/6343 on the configured PCI device and passes only complete UDP payloads to the existing workers.
- Binary sFlow and aggregated JSON require no parser changes and produce equivalent downstream state.
- The 6,907-byte JSON fixture works through IPv4 reassembly at a normal Ethernet MTU.
- Non-sFlow raw traffic is freed and ignored without changing public receive/drop counts.
- The management NIC and all non-sFlow NDTwin functions remain available.
- Startup errors are explicit; there is no silent backend fallback.
- Device, fragment, mbuf, worker, and EAL resources are released cleanly on SIGINT.
- The code change remains confined to the receive/build/configuration boundary listed in section 6.

## 11. Explicit non-goals for the initial patch

- Replacing the worker queues with `rte_ring`.
- Passing `rte_mbuf` objects into existing parsers or implementing end-to-end zero copy.
- Changing binary sFlow parsing or aggregated JSON schema/logic.
- IPv6 sFlow reception (the current socket is IPv4-only).
- Multiple DPDK ports or multiple RX queues.
- RSS, hardware `rte_flow` steering, or flow-aware worker dispatch.
- ARP, ICMP, DHCP, routing, or a general userspace network stack.
- Hot switching/restarting DPDK in a running process.
- Binding the management/default-route NIC to DPDK.

These can be evaluated only after the single-port parity implementation is measured.

## 12. Official references

- [DPDK 24.11 Basic Forwarding sample](https://doc.dpdk.org/guides-24.11/sample_app_ug/skeleton.html): EAL, mbuf pool, ethdev queue setup, device start, burst RX, and mbuf release.
- [DPDK ethdev API](https://doc.dpdk.org/api-24.11/rte__ethdev_8h.html): required device configuration order, `rte_eth_rx_burst()`, device statistics, stop, and close.
- [DPDK mbuf API](https://doc.dpdk.org/api-24.11/rte__mbuf_8h.html): `rte_pktmbuf_read()` and multi-segment packet handling.
- [DPDK IPv4 fragment API](https://doc.dpdk.org/api-24.11/rte__ip__frag_8h.html), [fragment/reassembly guide](https://doc.dpdk.org/guides-24.11/prog_guide/ip_fragment_reassembly_lib.html), and [official IPv4 reassembly source](https://github.com/DPDK/dpdk/blob/main/lib/ip_frag/rte_ipv4_reassembly.c): fragment-table ownership, reassembly, and the zeroed synthetic IPv4 checksum.
- [DPDK EAL guide](https://doc.dpdk.org/guides-24.11/prog_guide/env_abstraction_layer.html) and [EAL API](https://doc.dpdk.org/api-24.11/rte__eal_8h.html): initialization/thread context and final cleanup.
- [Building applications with installed DPDK](https://doc.dpdk.org/guides-24.11/linux_gsg/build_dpdk.html): use of the `libdpdk.pc` pkg-config file.
- [Linux drivers and VFIO](https://doc.dpdk.org/guides-24.11/linux_gsg/linux_drivers.html) and [Linux system requirements](https://doc.dpdk.org/guides-24.11/linux_gsg/sys_reqs.html): NIC binding, IOMMU/VFIO, and hugepages.
- [DPDK ixgbe driver](https://doc.dpdk.org/guides-24.11/nics/ixgbe.html): Intel 82599 support and the zero-UDP-checksum RX caveat.
- [DPDK ethdev statistics](https://doc.dpdk.org/api-24.11/structrte__eth__stats.html): meanings of `imissed`, `ierrors`, and `rx_nombuf`.
- [DPDK AF_PACKET PMD](https://doc.dpdk.org/guides-24.11/nics/af_packet.html) and [AF_XDP PMD](https://doc.dpdk.org/guides-24.11/nics/af_xdp.html): kernel-bound development/coexistence alternatives.
