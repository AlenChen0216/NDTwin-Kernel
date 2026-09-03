# Small-change sFlow receive performance improvements

## 1. Conclusion

The current Linux socket receiver cannot drain a 3 million packet-per-second workload fast
enough. The measured limit is approximately 0.94 million accepted packets per second, while
about 2.04 million packets per second are discarded from the UDP socket receive queue. The
receiver thread consumes one complete CPU core, but the 20 packet workers are lightly loaded and
the application queues report no drops.

The highest-value small change is to make one `recvmmsg()` result the unit of allocation and
queueing. A receive batch should own one contiguous payload slab and be handed to one worker with
one queue operation. This removes most per-packet allocation, queue-lock, wakeup, round-robin,
and accounting work from the saturated receiver thread without changing either parser.

No isolated tuning change is guaranteed to close the complete gap from 0.94 Mpps to 3 Mpps.
All expected benefits in this document are hypotheses until they are confirmed by controlled
A/B benchmarks.

## 2. Evidence and bottleneck boundary

The supplied measurements establish the following approximate sustained-load baseline:

| Metric | Observed value | Interpretation |
| --- | ---: | --- |
| Interface receive rate | 2.97 Mpps | The host receives approximately the requested 3 Mpps. |
| UDP/socket drop rate | 2.04 Mpps | About two thirds of the offered traffic overflows the socket queue. |
| Inferred socket acceptance rate | 0.94 Mpps | This is the current receive/dispatch capacity. |
| Acceptance ratio | 31.5% | Approximately 68.5% is lost before application queueing. |
| Socket receive-queue occupancy | 6-7 MiB | The queue stays effectively full during pressure. |
| Receiver-thread CPU | 98.2% average | One serial receiver thread is saturated. |
| Worker CPU | Approximately 14-15% each | Parsing capacity is available downstream. |
| Application queue drops | 0 | Worker count and queue capacity are not the active limit. |
| Interface and softnet drops | 0 | The recorded loss is not at the monitored NIC or softnet backlog. |

The final NDTwin counters support the same conclusion:

```text
accepted datagrams = 58,109,907
socket drops       = 125,642,563
total observed     = 183,752,470

accepted = 31.6%
dropped  = 68.4%
```

The pressure is packet-rate pressure rather than link-bandwidth pressure: the interface records
an average of about 389 bytes per packet. Small packets make fixed work per datagram—syscalls,
allocations, atomics, locks, and wakeups—more important than byte-copy bandwidth.

The zero-rate `sflow_metrics` example is an idle interval after pressure ended. `rx_total` and
`ingress_drop_total` are cumulative, whereas `rx_pps`, `ingress_drop_delta`,
`socket_calls_delta`, and worker rates describe only the latest interval.

## 3. Ranking

The ranking is based on expected gain on the measured workload, size and locality of the change,
confidence from the available evidence, and compatibility risk.

| Rank | Improvement | Expected leverage | Change size | Confidence |
| ---: | --- | --- | --- | --- |
| 1 | Queue one contiguous receive batch | Very high | Small and localized | High |
| 2 | Remove `poll(0)` from the loaded path and drain `recvmmsg()` | Medium-high | Very small | High |
| 3 | Aggregate counters and round-robin state per batch | Medium | Small | High |
| 4 | Tune the receive batch limit | Medium when batches are full | Tiny | Medium |
| 5 | Pin the receiver to a dedicated P-core | Medium and workload-dependent | Tiny | Medium |
| 6 | Compile trace/debug logging out of production packet handlers | Low for this capture; potentially high for parsing-heavy traffic | Tiny | High but conditional |

The rankings describe expected leverage, not measured speedup percentages. Implement and measure
each item independently before combining them.

## 4. Ranked improvements in detail

### 4.1 Rank 1: queue one contiguous receive batch

#### Current cost

For every datagram accepted by `recvmmsg()`, the receiver currently:

1. allocates storage through `Packet::data.assign()`;
2. copies the payload into that allocation;
3. increments several shared atomics;
4. performs an atomic round-robin operation;
5. locks one worker queue;
6. inserts one queue element; and
7. calls `condition_variable::notify_one()`.

At roughly one million accepted packets per second, even inexpensive operations become material.
The receiver repeats these operations up to 32 times for a single receive syscall while the
workers have substantial unused capacity.

#### Small localized design

Make `ReceiveBatch`, rather than `Packet`, the internal worker-queue value:

```cpp
struct PacketSpan
{
    uint32_t offset;
    uint32_t length;
};

struct ReceiveBatch
{
    std::vector<char> payloads;
    std::array<PacketSpan, MAX_RECEIVE_BATCH> packets;
    uint16_t packetCount = 0;
};
```

After `recvmmsg()` returns:

1. Sum the aligned lengths of all non-empty datagrams.
2. Resize `payloads` once for the entire batch.
3. Copy each datagram into the slab and record its offset and original length.
4. Select one worker for the batch.
5. Enqueue and notify that worker once.
6. Let the worker call `handlePacket()` once for every recorded packet span.

Every offset must be rounded up to `alignof(uint32_t)` because the existing binary parser reads
the payload as 32-bit words. Padding is internal and must not be included in the length passed to
`handlePacket()`.

Use fixed descriptor storage so descriptor creation does not introduce a second dynamic
allocation. The payload slab then requires at most one allocation per receive batch instead of
one allocation per packet. A later benchmark-proven refinement may recycle slabs, but a buffer
pool is not required for the first change.

#### Semantics to preserve

- `receivedPacketNumFromSocket` counts individual non-empty datagrams, not batches.
- `m_receivedPayloadBytes` counts original payload bytes and excludes alignment padding.
- `m_enqueuedPackets`, worker processed counts, and application drops remain packet counts.
- A batch rejected by a full selected queue adds its complete packet count to application drops.
- A worker processes packet spans in their original order within the batch.
- Binary sFlow and aggregated JSON still receive exactly one complete UDP payload per
  `handlePacket()` call.
- DPDK-capable builds must continue to compile. The DPDK burst can use the same batch helper, or
  temporarily enqueue a one-packet batch while the socket optimization is validated.

The per-worker queue must track queued packet count separately from batch count. The
`queueCapacity` argument remains a packet limit: `start(20, 4096)` must never retain more than
4,096 packets in one worker queue merely because its internal values are batches. Batch admission
should be all-or-none so this bound is deterministic.

#### Why this is ranked first

This is the only localized change that amortizes allocation, queue locking, wakeup, worker
selection, and shared accounting at the same time. It moves work off the only saturated thread
without changing parsing, topology updates, public APIs, or the UDP wire format.

### 4.2 Rank 2: remove `poll(0)` from the loaded path

The socket is nonblocking, yet every `recvmmsg()` call is preceded by `poll(..., timeout=0)`.
When the receive queue remains full, readability is already known: `poll()` adds one syscall per
batch without providing useful waiting behavior.

Use a two-state loop:

1. After readability is established, call `recvmmsg()` repeatedly.
2. Continue draining while it returns one or more datagrams.
3. Only after `EAGAIN` call `poll()` with a small positive timeout, such as 10 ms.
4. On readability, return to the drain loop.

This removes `poll()` from the continuously loaded path and also eliminates the current 100% idle
busy-spin. The positive timeout bounds shutdown latency to approximately the selected timeout;
an event descriptor may replace it later if immediate wakeup becomes necessary.

Do not replace `poll(0)` with an unconditional tight `recvmmsg()`/`EAGAIN` loop. That would retain
the wasted idle core even though it removes one syscall from loaded batches.

### 4.3 Rank 3: aggregate accounting per batch

Shared metrics do not require a locked atomic read-modify-write for every datagram. For each
receive batch, calculate local values for:

- accepted packet count;
- accepted payload bytes;
- successfully enqueued packet count;
- application-drop count; and
- processed packet count in the worker.

Apply one relaxed atomic addition per counter per batch. Preserve all external meanings and
once-per-second rate calculations.

`m_rr` is written only by the selected receiver backend. Replace its per-packet atomic
`fetch_add()` with receiver-local batch selection state and reset that state when a receive run
starts. This also avoids false sharing with metrics sampled by the maintenance thread.

This change should be implemented together with `ReceiveBatch`, but benchmark it as a separately
reported step so its contribution remains visible.

### 4.4 Rank 4: tune the receive batch limit

The current limit is 32. Benchmark 32, 64, 128, and 256 using the same payload mix. A larger batch
can amortize receive syscalls and queue handoff, but it cannot remove per-packet work by itself.

Use these selection rules:

- Keep 32 if `full_batch_pct` is low under the target load.
- Prefer 64 or 128 if the current batch is almost always full and accepted pps improves.
- Select 128 as the initial production candidate only after measurement.
- Reject a larger value if it increases latency or memory footprint without improving accepted
  pps and socket drops.

The receive buffers are sized for maximum UDP payloads. Raising the limit from 32 to 128 raises
their reserved memory from roughly 2 MiB to 8 MiB, so 256 should be treated as an experiment, not
as an automatic default.

### 4.5 Rank 5: pin the receiver to a dedicated P-core

The benchmark machine is an Intel Core i9-14900K with heterogeneous cores. Logical CPUs 0-15
belong to the higher-frequency P-cores, while CPUs 16-31 are E-cores. With one saturated receiver
and 20 active workers, scheduler placement can affect both peak rate and run-to-run stability.

Make affinity optional and disabled by default. Do not hardcode a CPU number in the receiver.
For this host, benchmark a dedicated physical P-core while keeping its sibling free of workers.
Record the receiver's actual CPU during the benchmark and coordinate the active NIC RX-queue IRQ
affinity so it does not unexpectedly compete on the same logical CPU.

Affinity is ranked below receive-path changes because the scheduler may already place the thread
on a P-core, and affinity cannot remove the serial per-packet work.

### 4.6 Rank 6: compile trace/debug logging out

The default build defines `SPDLOG_ACTIVE_LEVEL` as `SPDLOG_LEVEL_TRACE`. Runtime filtering avoids
most output, but expressions passed to enabled macros can still be evaluated before the logger
rejects a message.

Configure production performance builds with:

```bash
cmake -S . -B build-release \
    -DCMAKE_BUILD_TYPE=Release \
    -DSPDLOG_ACTIVE_LEVEL=SPDLOG_LEVEL_INFO
```

Run benchmarks at info level without a high-volume file sink. Do not remove warnings or errors
needed to diagnose malformed input.

This ranks last for the supplied capture because the workers are not saturated and application
queues do not drop. It may become important after receive throughput increases or when the test
uses valid payloads with many samples and flow updates.

## 5. Changes that are not primary fixes

### Larger `SO_RCVBUF`

A larger socket buffer can absorb a longer burst. It cannot repair a sustained deficit of about
2 Mpps: once the larger buffer fills, drops resume at approximately the same rate. Keep an
appropriately sized buffer for burst tolerance, but do not report it as a throughput fix.

### Larger application queues

Application drops are zero and workers are underutilized. Increasing the current 4,096-packet
per-worker capacity adds memory and latency without making the receiver drain the kernel socket
faster.

### More workers

Twenty workers already have substantial idle capacity. More workers add queues, scheduling, and
memory use while leaving the single receiver unchanged. Re-evaluate worker count only after the
receiver stops being the bottleneck.

### Lower maintenance frequency

The supplied idle metrics show approximately 60 microseconds of maintenance with no active
flows. Maintenance is not evidence of the current loss boundary. Profile it again with a
production-sized flow table, but do not prioritize it for this 3 Mpps result.

## 6. Escalation paths, not small changes

If the combined ranked changes cannot sustain the target rate, the next step requires parallel
or kernel-bypass ingress. These are not part of the small-change ranking:

- the repository's optional DPDK receiver;
- AF_XDP;
- multiple receive sockets with explicit packet steering;
- multiple NIC RX queues with a design that distributes the actual exporter tuple mix;
- `io_uring` multishot receive; or
- parser/state redesign and end-to-end zero-copy ownership.

Simply enabling several `SO_REUSEPORT` sockets is not guaranteed to distribute one UDP flow; flow
hashing may continue to send a stable five-tuple to one socket. Likewise, the current optional
DPDK implementation uses one RX queue and the same downstream handoff, so it requires its own
benchmark rather than an assumed speedup.

## 7. Implementation boundaries

The small-change work should remain inside the private receive and worker-queue implementation of
`FlowLinkUsageCollector`.

The following interfaces and behaviors remain unchanged:

- UDP port 6343 and complete-datagram semantics;
- binary sFlow v5 and aggregated JSON routing;
- public HTTP responses and counter field meanings;
- `FlowLinkUsageCollector::start()` and `stop()` signatures;
- the packet-count meaning of `queueCapacity`;
- normal-socket behavior as the default backend; and
- optional DPDK build compatibility.

No public API, JSON schema, sFlow parser, flow key, topology operation, or routing behavior should
change as part of these optimizations.

## 8. Validation procedure

### 8.1 Benchmark matrix

Test every improvement independently and then cumulatively at these offered rates:

```text
0.5 Mpps
1.0 Mpps
2.0 Mpps
3.0 Mpps
```

For every comparison:

- use the same host, NIC, CPU governor, IRQ configuration, worker count, and queue capacity;
- use the same packet-size distribution, exporter tuple distribution, and duration;
- include valid binary sFlow and aggregated JSON test sets;
- run a warm-up interval followed by at least 60 seconds of measurement;
- repeat each case at least three times and compare medians; and
- retain the unmodified baseline results.

The original pressure payload apparently produced no active flows in the supplied final log.
Keep that workload for receive-path comparability, but add valid payloads before drawing
conclusions about end-to-end parsing capacity.

### 8.2 Metrics

Record at least:

- offered interface pps and bytes per second;
- `rx_pps` and `rx_mbps`;
- socket/ingress drop pps and cumulative drops;
- application drops;
- `socket_calls_delta`, `batch_avg`, and `full_batch_pct`;
- total and maximum worker-queue depth;
- receiver and per-worker CPU;
- handler average and maximum time;
- NIC, softnet, and UDP error counters; and
- RSS and context switches.

Profile the receiver thread during active pressure. The outer metrics prove which stage is
saturated, but only an on-load CPU profile can attribute exact percentages to allocation,
syscalls, atomics, and queue operations.

### 8.3 Correctness and failure scenarios

Verify all of the following after each code change:

1. Binary sFlow and JSON payloads reach their unchanged handlers.
2. Packet lengths exclude internal batch padding and all binary payload pointers are suitably
   aligned.
3. Packet ordering is preserved within each received batch.
4. Received, byte, enqueued, processed, and dropped counters remain packet-based.
5. A batch that would cross a worker's 4,096-packet bound is rejected without exceeding the
   bound, and all rejected packets are counted.
6. Empty datagrams, maximum-size UDP payloads, partial final batches, and malformed payloads do
   not corrupt the next packet view.
7. Idle shutdown and shutdown under continuous load complete promptly without deadlock or lost
   buffer ownership.
8. Default non-DPDK and optional DPDK configurations both compile.
9. AddressSanitizer reports no invalid lifetime or alignment access in batch handling.
10. ThreadSanitizer or targeted queue stress tests report no queue-count or ownership races.

### 8.4 Reporting results

For each ranked item, report:

```text
accepted_pps_before
accepted_pps_after
socket_drop_pps_before
socket_drop_pps_after
receiver_cpu_before
receiver_cpu_after
p50/p95 run result across repetitions
```

Keep a change only when it provides repeatable benefit without counter, correctness, memory, or
shutdown regressions. If the combined small changes remain materially below 3 Mpps, stop tuning
buffer sizes and move to one of the explicit ingress-scaling paths in Section 6.
