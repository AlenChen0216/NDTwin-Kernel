# Normal socket sFlow receive path and resource analysis

This document describes how NDTwin handles sFlow datagrams through its default Linux UDP
socket backend. It concentrates on CPU use, memory traffic, I/O pressure, synchronization,
buffering, and packet-loss boundaries. It intentionally does not inventory every parsed sFlow
field.

The analysis is based on the current implementation in
[`FlowLinkUsageCollector.cpp`](../src/ndt_core/collection/FlowLinkUsageCollector.cpp),
[`FlowLinkUsageCollector.hpp`](../include/ndt_core/collection/FlowLinkUsageCollector.hpp), and
[`main.cpp`](../src/main.cpp). It is static code analysis, not a performance benchmark. Claims
marked as likely bottlenecks must be verified under a representative workload.

## End-to-end path

```text
NIC receive ring / DMA
        |
        v
Linux driver, interrupt/NAPI/softirq processing
        |
        v
IPv4 validation and optional fragment reassembly -> UDP demultiplexing
        |
        v
UDP/6343 socket receive queue
        |
        v
RX thread: poll(timeout=0) -> recvmmsg(batch <= 32)
        |
        v
Kernel-to-user copy into reusable receive buffer
        |
        v
Per-datagram allocation and user-to-user copy into Packet::data
        |
        v
Round-robin bounded worker queue (mutex + condition variable)
        |
        v
Worker: handlePacket() -> binary sFlow or JSON processing
        |
        v
Sharded flow state, counter state, and topology updates
        |
        v
Once-per-second rate calculation and idle-flow maintenance
```

The Linux kernel performs the NIC-to-UDP portion. Depending on the NIC and host settings,
hardware receive queues, RSS, RPS, interrupts, NAPI polling, checksums, and IP reassembly can
spread work differently across CPUs. The application begins handling the datagram when
`recvmmsg()` copies the complete UDP payload into a user-space buffer. In particular, an IPv4
datagram fragmented on the network is reassembled by Linux before the application receives its
UDP payload.

The socket and DPDK backends share the application queue, workers, packet handlers, and
downstream state. DPDK operation is outside the scope of this document.

## Concrete runtime model

### Socket and receive thread

`initializeSocketReceiver()` creates one IPv4 datagram socket and binds it to every local
address on UDP port 6343. It requests the following options:

| Setting | Current value | Effect and caveat |
| --- | ---: | --- |
| Socket mode | `O_NONBLOCK` | Neither `poll()` nor `recvmmsg()` waits for a datagram in the current loop. |
| `SO_RCVBUF` request | 4 MiB | This is a request, not a guaranteed effective capacity. Linux applies `net.core.rmem_max`, accounts for kernel overhead, and reports a doubled value through `getsockopt()`. Startup logs both the requested and effective values and warns if the option cannot be set. |
| `SO_REUSEADDR` | enabled | Allows the usual address-reuse behavior; it does not create multiple receive queues or distribute packets among application threads. |
| `SO_RXQ_OVFL` | enabled | Requests an ancillary cumulative count of packets dropped after reaching this socket because its receive queue was full. |
| `recvmmsg()` batch limit | 32 datagrams | Amortizes syscall overhead when several datagrams are already queued. |
| Payload slot size | 65,535 bytes | Each of the 32 reusable receive slots can hold up to `BUFFER_SIZE`. |

The 32 reusable payload slots occupy 2,097,120 bytes, approximately 2 MiB, before metadata.
This memory is allocated once when `runSocketReceiver()` starts and reused for every batch.

The call `poll(&pfd, 1, 0)` has a timeout of zero. Linux therefore returns immediately when the
socket is not ready. The surrounding loop immediately calls `poll()` again. This is a busy loop
and is a deterministic source of CPU consumption even when no sFlow traffic arrives. The RX
thread is not I/O-bound while waiting because it never sleeps waiting for I/O; it repeatedly
executes system calls and consumes scheduler time.

When the socket is readable, one nonblocking `recvmmsg()` call retrieves up to 32 datagrams.
This batching reduces syscalls per packet under load, although a partially filled socket queue
can still produce short batches.

### Application copy and queues

For every non-empty datagram, `enqueuePayload()` performs these operations:

1. Increment `receivedPacketNumFromSocket` before attempting application-queue admission.
2. Allocate a `std::vector<char>` sized to the payload and copy the payload from the reusable
   receive slot into it with `assign()`.
3. Select one worker queue using an atomic round-robin counter.
4. Lock that queue and append the packet if its count-based capacity is not exhausted.
5. Notify the corresponding worker, or increment `droppedPackets` if the selected queue is full.

Consequently, the normal path has at least two full payload copies after kernel protocol
processing: the kernel-to-user copy performed by `recvmmsg()`, followed by the receive-buffer to
`Packet::data` copy. The second copy also causes a heap allocation for each datagram. These are
CPU, allocator, cache, and memory-bandwidth costs rather than storage I/O.

The type is named `SPSCQueue`, but its implementation is a `std::deque` protected by a mutex and
a condition variable. There is one producer and one consumer per queue, yet every push and pop
still takes that mutex. At low traffic rates, waking sleeping workers can add scheduler and
context-switch overhead. At high rates, allocation, lock ownership, cache-line movement, and
worker scheduling are likely costs that require profiling to rank.

`main.cpp` currently starts 20 workers with 4,096 entries in each queue. Therefore:

- Application queues can hold at most 81,920 datagrams in total.
- Capacity is measured in datagrams, not bytes.
- At the maximum valid IPv4 UDP payload size of 65,507 bytes, filling every slot would make
  payload storage alone approach 5 GiB, excluding vector, deque, allocator, and other process
  overhead. The application's 65,535-byte buffer bound is slightly larger than that wire limit.
- Actual memory use depends on payload sizes and queue occupancy; the worst case is not an
  assertion about normal memory consumption.
- Round-robin admission checks only the selected queue. A packet is dropped if that queue is
  full even when another worker queue has free capacity.

### Workers and downstream state

Each worker blocks on its own condition variable until a packet is available and then calls
`handlePacket()`. Processing is primarily CPU-bound:

- Binary payload processing walks samples, performs bounds/format decisions and byte-order
  conversions, and updates in-memory state.
- JSON payload processing first creates another full-payload `std::string`, builds a
  `nlohmann::json` DOM, and then traverses it. The extra copy, parsing, temporary objects, string
  handling, and DOM allocations make JSON substantially more CPU- and allocation-intensive than
  the binary path for comparable content.
- Flow updates hash the flow key and acquire an exclusive lock on one of 1,024 flow-table shards.
  Sharding reduces global contention, but workers updating flows in the same shard still
  serialize.
- Per-flow agent statistics use ordered maps and sliding-window deques. New flows, new agents,
  and queued samples can allocate additional memory.
- Counter and path maps have their own shared or exclusive locks. Some samples also call topology
  lookup/update functions, moving work and lock contention into `TopologyAndFlowMonitor`.

Adding workers only helps while independent parsing work exceeds the additional scheduling,
allocation, cache, and shared-state contention. Twenty workers should not be assumed optimal for
every CPU or traffic distribution.

### Periodic work and logging

Two additional collector threads run independently of the receive workers:

- `calAvgFlowSendingRatesPeriodically()` wakes every second, locks each shard exclusively, and
  scans every flow and its per-agent statistics. Its work grows approximately with the number of
  flows and observed agent/hop entries. In Mininet mode it also scans the counter map and performs
  topology updates. This is a likely source of periodic CPU bursts and worker lock latency when
  the tables are large.
- `purgeIdleFlows()` wakes every second and scans every shard for flows idle for at least 15
  seconds. It first gathers keys under a shared lock and then reacquires an exclusive lock to
  erase them. This is another flow-count-dependent CPU and allocation cost.

Logging is synchronous and thread-safe. The default runtime level is `info`, while CMake's
default `SPDLOG_ACTIVE_LEVEL` compiles trace/debug calls into the binary. At runtime, spdlog skips
formatting and sink writes for filtered calls, but C++ evaluates call arguments first; hot-path
expressions such as IP-to-string conversions can therefore still consume CPU at `info`. Raising
the runtime level to `trace` additionally enables numerous packet-loop formats, logger locking,
terminal output, and possibly file writes. With `--logfile`, messages are also written to
`netdt.log`. The logger is configured with `flush_on(info)`, so every emitted info-or-higher
message requests a flush. The once-per-second statistics line and per-idle-flow info logs can
therefore create storage or terminal I/O pressure. Whether logging becomes I/O-bound depends on
the selected level, sink, flow churn, terminal, filesystem, and device latency.

## Resource and bottleneck classification

| Stage or behavior | Primary resource | What is established by the code | Saturation symptom |
| --- | --- | --- | --- |
| `poll(timeout=0)` with no traffic | CPU and syscall overhead | The RX thread never blocks and continuously polls. | One RX thread remains busy even while `rx` is unchanged. |
| NIC driver, NAPI, IP/UDP, checksums, reassembly | Kernel CPU, memory bandwidth, NIC queues | Linux handles these stages before `recvmmsg()`. Exact cost depends on traffic and host configuration. | High `NET_RX` softirq use, NIC/backlog drops, or reassembly failures. |
| `recvmmsg()` batch receive | Kernel/user copy and syscall CPU | Up to 32 payloads are copied per call. Batching amortizes syscall cost. | RX thread/system CPU rises with packet rate; socket backlog grows if it cannot drain fast enough. |
| `Packet::data.assign()` | CPU, allocator, cache, memory bandwidth | One payload allocation and second full payload copy occur before queue admission. | Allocation/copy functions dominate profiles or RSS grows with queue depth. |
| Queue push/pop and wakeup | CPU, locks, scheduler | Each packet crosses a mutex-protected deque and may wake a worker. | Context switches, mutex contention, or uneven worker utilization. |
| Binary parsing | Worker CPU | Work scales with datagrams and contained samples. | Workers are busy and `app_drop` increases while kernel drops remain stable. |
| JSON copy and DOM parsing | Worker CPU and allocations | JSON takes an extra string copy and creates a temporary DOM. | Parser/allocator functions dominate profiles; JSON traffic reaches lower sustainable rates. |
| Flow/counter/topology updates | CPU and lock contention | Workers mutate sharded and shared in-memory structures. | Workers block on locks; adding workers no longer increases throughput. |
| Per-second flow and purge scans | CPU, cache, locks | Both maintenance threads scan flow state once per second. | Periodic CPU/latency spikes that grow with active-flow count. |
| Console and file logging | Terminal/storage I/O plus CPU | Logging is synchronous; info messages flush configured sinks. | High write throughput, blocked logger calls, or disk latency correlates with processing delays. |

The phrase “network I/O-bound” needs care here. The RX thread itself busy-spins instead of
waiting for network I/O. When incoming packet rate exceeds the combined kernel, receive, queue,
and worker capacity, the visible result is queue growth and packet loss. The limiting resource
may still be NIC capacity, kernel packet-processing CPU, memory bandwidth, application CPU, or
logging I/O; counters and profiling are needed to identify it.

## Backpressure, counters, and packet loss

UDP provides no retransmission to this collector. A packet lost at any stage does not reappear
unless the exporter independently sends another sample.

| Boundary | Behavior | Relevant observation |
| --- | --- | --- |
| NIC/ring or kernel backlog | Packets may be dropped before entering the UDP socket queue. | NIC statistics, kernel network statistics, and softirq activity; not fully represented by collector counters. |
| UDP socket receive queue | Packets are dropped if queued socket memory is exhausted. | `SO_RXQ_OVFL` ancillary data is stored as `m_sockOvflDrops` and logged once per second as `ingress_drop_total`. The value is cumulative since socket creation and is learned only from a subsequently received datagram carrying the control message. |
| Application worker queue | `tryPush()` does not wait. A full selected queue drops the datagram so the RX thread can continue draining the socket. | `app_drop` in the periodic log and `drop_pkts` from the received-packet API. |
| Parser/validation | Unsupported, malformed, or irrelevant payloads may return without updating flow state. | `rx` still includes them because it increments before parsing; parser warnings/errors depend on log level. |

Counter meanings in the normal socket backend are:

- `rx`: non-empty UDP payloads accepted from `recvmmsg()` and passed to `enqueuePayload()`,
  including packets later rejected by an application queue or parser.
- `app_drop`: packets rejected because the selected worker queue was full while the collector was
  running.
- `addressed`: binary samples counted by the existing binary handler; it is not a complete
  received-datagram count and does not represent JSON processing.
- `ingress_drop_total`: latest cumulative `SO_RXQ_OVFL` value observed from the socket.
- `ingress_drop_delta`: change in that observed socket-overflow value since the previous
  once-per-second statistics log.

The received-packet HTTP response currently exposes only `recv_pkts` (`rx`) and `drop_pkts`
(`app_drop`). Kernel/socket overflow must be read from the periodic log or operating-system
statistics.

## Diagnosing the limiting resource

| Observation | Most likely area | Interpretation and next check |
| --- | --- | --- |
| One thread consumes a core while `rx` is unchanged | RX busy loop | Confirm its stack/profile is dominated by `poll()` and the receive loop. This behavior follows directly from the zero timeout. |
| `ingress_drop_total` increases but `app_drop` does not | Kernel/socket ingress | The application is not draining the socket quickly enough, or earlier NIC/kernel queues are also under pressure. Inspect socket memory, softirqs, and NIC counters. |
| `app_drop` increases while `ingress_drop_total` is stable | Worker/queue capacity | Reception is draining the socket, but the chosen workers cannot consume queues at the arrival rate. Profile parsing, allocation, locks, and logging. |
| Both drop counters increase | End-to-end overload | Receiver and workers are both behind; identify CPU distribution and the earliest increasing OS-level drop counter. |
| Worker CPU is high mainly for JSON traffic | JSON processing | Verify JSON parser and allocator frames with `perf`; payload size and object count are important. |
| CPU or latency spikes approximately once per second | Maintenance scans | Compare spikes with flow-table size and the periodic rate/purge threads. Look for shard-lock waiting in workers. |
| Process RSS grows with traffic bursts | Application queues/state | Inspect queue pressure and active-flow count. Queue capacity is count-based and can retain large payloads. |
| High `NET_RX` softirq CPU or `ksoftirqd` use | Linux receive stack | Inspect RSS/RPS, interrupt placement, NIC queues, checksum/reassembly counters, and packet rate. |
| Log device or terminal is busy and workers block in logger/write calls | Logging I/O | Reduce log level or disable the file sink for comparison; inspect storage latency and log volume. |

Use a representative production-like packet-size, packet-rate, exporter-count, and JSON/binary
mix. Small datagrams stress per-packet work and syscalls; large datagrams stress copying, memory
bandwidth, JSON parsing, socket memory, and potentially IP fragment reassembly.

## Metrics to use

Use outer and inner metrics together. Outer metrics locate the bottleneck boundary (NIC, kernel,
socket, process CPU, memory, or log device). Inner metrics then show which application stage is
falling behind. A throughput counter by itself is not enough: a flat receive rate can mean either
stable traffic or packet loss before that counter.

### Outer metrics (outside the code)

| Metric | Why it matters | Bottleneck indication |
| --- | --- | --- |
| Per-thread CPU percentage | Separates the RX loop, workers, and maintenance threads. Thread IDs are printed at startup. | RX thread near 100% with no traffic identifies the zero-timeout `poll()` loop. Busy workers with rising queues identify downstream processing. |
| Process CPU, RSS, and context-switch rates | Shows total compute demand, retained queue/state memory, and scheduling/wakeup pressure. | CPU saturation, RSS following queue bursts, or high context-switch rates. |
| UDP socket receive-queue bytes and socket drops | Observes the boundary immediately before `recvmmsg()`. | A growing receive queue or increasing drops means the socket is not being drained fast enough. |
| `Udp:InErrors` and `Udp:RcvbufErrors` | Kernel-wide UDP error/drop counters. | An increasing `RcvbufErrors` rate corroborates socket receive-buffer loss. These counters include other UDP sockets on the host. |
| `softnet_stat` drops/time-squeeze and `NET_RX` softirqs | Measures pressure before UDP socket delivery. | Drops or time-squeeze growth, or concentrated/high softirq work, points to driver/NAPI/kernel receive processing. |
| Interface RX packets, bytes, drops, and errors | Establishes offered traffic and NIC-visible loss. | NIC/interface drops increase before application counters, or wire rate reaches interface capacity. |
| Process `wchar`/`write_bytes` rates and storage latency | Measures log output and filesystem write traffic. | High write rate or device latency correlated with queue growth suggests synchronous logging pressure. |

The earliest counter that starts increasing is normally the most useful boundary. For example,
interface/softnet/UDP errors with no `app_drop` point outside the workers; stable outer drop
counters with rising `app_drop` and queue depth point inside the application.

### Inner metrics (info log in the code)

The collector now emits one aggregated `sflow_metrics` line per interval at info level. Handler
time is sampled once per 1,024 packets per worker to limit measurement overhead. No per-packet
info log is added.

| Log field | Meaning | How to use it |
| --- | --- | --- |
| `rx_total`, `rx_pps`, `rx_mbps` | Payloads/bytes accepted by the receiver and offered to application queueing. | Compare with interface and UDP rates to identify loss before the code. |
| `enqueued_pps`, `worker_pps` | Successful queue admissions and completed handler calls per second. | `rx_pps > enqueued_pps` means application drops; `enqueued_pps > worker_pps` with growing depth means workers are falling behind. |
| `app_drop_total`, `app_drop_delta` | Cumulative and interval queue-admission drops. | Increasing values locate loss at the bounded worker queues. |
| `ingress_drop_total`, `ingress_drop_delta` | Latest `SO_RXQ_OVFL` value and its interval change. | Increasing values locate loss at the UDP socket receive queue. |
| `queue_depth_total`, `queue_depth_max` | Current sum across worker queues and the largest individual queue. | Persistent growth means a processing deficit; a high maximum with a modest total shows uneven per-worker pressure. |
| `socket_calls_delta`, `batch_avg`, `full_batch_pct` | `recvmmsg()` calls and batch utilization in the interval. | Low batch average indicates syscall-heavy small batches; a high full-batch percentage means the receiver may benefit from batch/receive-path profiling. |
| `handler_samples`, `handler_avg_us`, `handler_max_us` | Sampled wall time spent in `handlePacket()`. | Rising handler time with stable outer metrics points to parsing, allocation, locks, or topology/state updates; use `perf` to distinguish them. |
| `active_flows`, `agent_entries`, `maintenance_us` | State scanned and time spent in the once-per-second rate-maintenance pass. | Increasing maintenance time or one-second CPU spikes indicate flow-table scan/lock cost. |
| `purge_passes`, `purge_scanned`, `purge_removed`, `purge_avg_us`, `purge_max_us` | Completed idle-flow purge passes, their scan/removal counts, and pass duration during the interval. | High purge time identifies the separate idle-flow scan; high removals can also amplify synchronous per-flow info logging. |
| `addressed_total` | Existing binary-sample counter. | Useful for binary semantic work only; it is not a complete packet or JSON counter. |

Startup also logs backend, worker count, per-worker/total queue capacity, and the requested and
effective socket receive-buffer sizes. These values should be captured with every benchmark.

### Outer-metrics logging script

Run the supplied read-only
[`log_sflow_outer_metrics.sh`](../scripts/log_sflow_outer_metrics.sh) script as the same user as
NDTwin. Specify the actual ingress interface so NIC counters are included:

```bash
cd NDTwin-Kernel
./scripts/log_sflow_outer_metrics.sh \
    -I eth0 \
    -i 1 \
    -o sflow-outer.csv
```

It finds the newest `ndtwin_kernel` process automatically. Use `-p PID` to select one explicitly,
`-c 60` to stop after 60 samples, and `-h` for all options. It writes:

- `sflow-outer.csv`: process CPU/RSS/context switches and I/O, port-6343 socket queue/drop state,
  host UDP/softnet/softirq rates, and optional interface rates.
- `sflow-outer.threads.csv`: one row per thread per interval with thread ID, name, and CPU
  percentage. Match the thread IDs with the collector's startup info logs.

The script appends when an output file already exists and writes the CSV header only for a new or
empty file. Use a distinct output name for each benchmark run if each run must remain separate.

Host UDP, softnet, and softirq counters include unrelated host traffic, and interface counters
include all traffic on that interface. The UDP socket query is port-scoped, so avoid sharing port
6343 with another process during a benchmark. Record a quiet baseline, the full load interval,
and a cooldown interval so rate changes can be correlated with `sflow_metrics` timestamps.

## Read-only observation commands

The script above covers repeatable time-series collection. The following commands add interactive
inspection and profiling without changing NDTwin or kernel configuration. `pidstat`, `perf`,
`nstat`, `ethtool`, `iostat`, and `rg` may need to be installed. Some `perf` and NIC operations
may need elevated privileges.

Identify the process and inspect per-thread CPU:

```bash
NDTWIN_PID=$(pgrep -n -x ndtwin_kernel)
top -H -p "$NDTWIN_PID"
pidstat -t -p "$NDTWIN_PID" 1
```

Attribute CPU time and capture call stacks:

```bash
sudo perf top -p "$NDTWIN_PID"
sudo perf record -F 99 -g -p "$NDTWIN_PID" -- sleep 30
sudo perf report
```

Inspect UDP/6343 socket memory and queue state:

```bash
ss -u -a -n -m | rg ':6343\b'
watch -n 1 "ss -u -a -n -m | rg ':6343\\b'"
```

Inspect kernel UDP, reassembly, and softirq activity:

```bash
nstat -az | rg 'Udp(InErrors|RcvbufErrors)|IpReasm'
rg 'NET_RX|NET_TX' /proc/softirqs
watch -n 1 "rg 'NET_RX|NET_TX' /proc/softirqs"
```

Inspect the actual ingress interface and logging device, substituting the correct names:

```bash
SFLOW_INTERFACE=replace_with_interface_name
ethtool -S "$SFLOW_INTERFACE"
iostat -xz 1
du -h netdt.log
```

For comparisons, record at least incoming packets per second, payload-size distribution, active
flows, `rx`, `app_drop`, `ingress_drop_total`, per-thread CPU, softirq CPU, resident memory, and
log write rate. A single total-CPU number cannot distinguish the busy RX loop from parser,
maintenance, kernel-networking, or logging costs.

## Tuning directions and tradeoffs

These are design and operating considerations, not changes made by this document.

| Direction | Expected benefit | Tradeoff or validation requirement |
| --- | --- | --- |
| Make receive waiting block or use a positive timeout | Removes most idle RX CPU consumption. | Shutdown must reliably wake the receiver; a timeout adds bounded shutdown/wakeup latency, while an event descriptor or socket close requires careful lifecycle handling. |
| Increase effective `SO_RCVBUF` | Absorbs longer bursts before socket overflow. | Uses more kernel memory and only postpones loss if steady-state processing is slower than ingress. Check `net.core.rmem_max` and the actual value returned by the kernel. |
| Adjust the `recvmmsg()` batch size | Larger batches can reduce syscalls per datagram. | Larger fixed receive arrays consume more memory and may affect latency/cache behavior; measure batch occupancy first. |
| Increase application queue capacity | Absorbs temporary worker stalls. | Increases peak process memory and queueing latency and cannot fix a sustained worker deficit. |
| Change worker count | Can add parser parallelism. | Too many workers increase scheduling, memory, and contention. Tune against CPU topology, payload mix, shard contention, and topology updates. |
| Build with `CMAKE_BUILD_TYPE=Release` | Uses the repository's `-O3` release flags instead of debug `-O0`. | Validate correctness and profile the exact production binary; build type should be recorded with results. |
| Keep normal operation at `info` or lower verbosity | Avoids trace/debug formatting and hot-path output. | Runtime filtering does not prevent evaluation of log-call arguments. A higher build-time `SPDLOG_ACTIVE_LEVEL` can compile lower-level calls out, but requires a rebuild and validation. File and console sinks should be evaluated separately, especially because info messages are flushed. |
| Reduce payload copies or allocator churn in a future code change | May lower CPU, cache misses, and memory bandwidth. | Buffer ownership and lifetime must remain safe across asynchronous workers; bounded memory and shutdown behavior need tests. |

Tune only after identifying the active bottleneck. For example, enlarging queues or socket
buffers can hide a burst but increase memory and latency, while adding workers cannot remove the
RX thread's idle busy loop or a logging-device bottleneck.

## References

- [`poll(2)`](https://man7.org/linux/man-pages/man2/poll.2.html): a zero timeout returns
  immediately rather than waiting for readiness.
- [`recvmmsg(2)`](https://man7.org/linux/man-pages/man2/recvmmsg.2.html): receives multiple
  messages in one syscall; a nonblocking call returns the messages currently available.
- [`socket(7)`](https://man7.org/linux/man-pages/man7/socket.7.html): documents `SO_RCVBUF`, its
  Linux accounting behavior, and `SO_RXQ_OVFL` semantics.
- [Scaling in the Linux networking stack](https://docs.kernel.org/networking/scaling.html):
  describes RSS, RPS, receive queues, and CPU selection in the kernel receive path.
